package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

const (
	DefaultOperatorClaimDuration = 60 * time.Second
	DefaultOperatorClaimRenew    = 10 * time.Second
	minOperatorClaimDuration     = 10 * time.Second
	minOperatorClaimRenew        = time.Second
)

var ErrNotClaimOwner = errors.New("pgbounceraurora is claimed by another operator")

type OwnershipManager struct {
	Client        client.Client
	LeaseReader   client.Reader
	OperatorID    string
	LeaseDuration time.Duration
	RenewInterval time.Duration
	Recorder      events.EventRecorder
	Log           logr.Logger
}

func (m *OwnershipManager) Enabled() bool {
	return m != nil && m.Client != nil && strings.TrimSpace(m.OperatorID) != ""
}

func (m *OwnershipManager) ClaimOrSkip(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) (bool, error) {
	if !m.Enabled() || resource == nil {
		return true, nil
	}
	operatorID := strings.TrimSpace(m.OperatorID)
	key := claimLeaseKey(resource)
	duration := NormalizeOperatorClaimDuration(m.LeaseDuration)
	renewInterval := NormalizeOperatorClaimRenewInterval(m.RenewInterval, duration)
	durationSeconds := int32(duration.Seconds())
	nowMicro := metav1.NewMicroTime(now.Time)

	outcome := claimOutcome{leaseName: key.Name}
	err := retry.OnError(retry.DefaultRetry, retryableClaimError, func() error {
		outcome = claimOutcome{leaseName: key.Name}
		lease := &coordinationv1.Lease{}
		err := m.leaseReader().Get(ctx, key, lease)
		if apierrors.IsNotFound(err) {
			lease = claimLease(resource, key.Name, operatorID, durationSeconds, nowMicro)
			if err := m.Client.Create(ctx, lease); err != nil {
				return err
			}
			outcome.claimed = true
			outcome.changedOwner = true
			return nil
		}
		if err != nil {
			return err
		}

		holder := stringPtrValue(lease.Spec.HolderIdentity)
		if holder != "" && holder != operatorID && !leaseExpired(lease, duration, now.Time) {
			if m.Log.GetSink() != nil {
				logging.Debug(m.Log.WithValues("namespace", resource.Namespace, "cr", resource.Name), logging.Event{
					Summary: "claim held by another operator",
					Detail:  "Another operator still holds a valid lease, so skipped renewing this CR's claim",
					Attrs: []any{
						"lease", key.Name,
						"owner", holder,
						"operatorID", operatorID,
						"leaseDuration", duration.String(),
					},
				})
			}
			return nil
		}

		takeover := holder != "" && holder != operatorID
		changedOwner := holder != operatorID
		if !changedOwner && !leaseRenewDue(lease, renewInterval, now.Time) {
			outcome.claimed = true
			return nil
		}
		if changedOwner {
			lease.Spec.AcquireTime = &nowMicro
		}
		lease.Spec.HolderIdentity = &operatorID
		lease.Spec.LeaseDurationSeconds = &durationSeconds
		lease.Spec.RenewTime = &nowMicro
		if err := m.Client.Update(ctx, lease); err != nil {
			return err
		}
		outcome.claimed = true
		outcome.changedOwner = changedOwner
		outcome.takeover = takeover
		outcome.previousHolder = holder
		return nil
	})
	if err != nil {
		return false, err
	}
	if !outcome.claimed {
		return false, nil
	}
	if outcome.changedOwner {
		if err := m.updateClaimStatus(ctx, resource, outcome.leaseName, operatorID, now); err != nil {
			return false, err
		}
		if outcome.takeover {
			m.recordClaimEvent(resource, "OperatorClaimTakenOver", "operator %q took over stale claim from %q", operatorID, outcome.previousHolder)
		} else {
			m.recordClaimEvent(resource, "OperatorClaimed", "operator %q claimed this PgBouncerAurora", operatorID)
		}
	}
	return true, nil
}

type claimOutcome struct {
	claimed        bool
	changedOwner   bool
	takeover       bool
	previousHolder string
	leaseName      string
}

func (m *OwnershipManager) leaseReader() client.Reader {
	if m.LeaseReader != nil {
		return m.LeaseReader
	}
	return m.Client
}

func (m *OwnershipManager) EnsureOwner(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) error {
	ok, err := m.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotClaimOwner
	}
	return nil
}

func IsNotClaimOwner(err error) bool {
	return errors.Is(err, ErrNotClaimOwner)
}

func NormalizeOperatorClaimDuration(value time.Duration) time.Duration {
	if value <= 0 {
		return DefaultOperatorClaimDuration
	}
	if value < minOperatorClaimDuration {
		return minOperatorClaimDuration
	}
	return value
}

func NormalizeOperatorClaimRenewInterval(value time.Duration, duration time.Duration) time.Duration {
	duration = NormalizeOperatorClaimDuration(duration)
	if value <= 0 {
		value = DefaultOperatorClaimRenew
	}
	if value < minOperatorClaimRenew {
		value = minOperatorClaimRenew
	}
	maxRenew := duration / 2
	if maxRenew < minOperatorClaimRenew {
		maxRenew = minOperatorClaimRenew
	}
	if value > maxRenew {
		return maxRenew
	}
	return value
}

func claimLeaseKey(resource *v1alpha1.PgBouncerAurora) types.NamespacedName {
	return types.NamespacedName{Namespace: resource.Namespace, Name: claimLeaseName(resource.Name)}
}

func claimLeaseName(resourceName string) string {
	return safeClaimDNSLabel("pgba-claim", resourceName)
}

func claimLease(resource *v1alpha1.PgBouncerAurora, name string, operatorID string, durationSeconds int32, now metav1.MicroTime) *coordinationv1.Lease {
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: resource.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "pgbouncer-aurora-operator",
				"pgbouncer-aurora.io/claim":    "true",
			},
		},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &operatorID,
			LeaseDurationSeconds: &durationSeconds,
			AcquireTime:          &now,
			RenewTime:            &now,
		},
	}
	if resource.UID != "" {
		lease.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(resource, v1alpha1.GroupVersion.WithKind("PgBouncerAurora"))}
	}
	return lease
}

func (m *OwnershipManager) updateClaimStatus(ctx context.Context, resource *v1alpha1.PgBouncerAurora, leaseName string, operatorID string, now metav1.Time) error {
	key := types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := m.Client.Get(ctx, key, fresh); err != nil {
			return err
		}
		if fresh.Status.OperatorClaim.OperatorID == operatorID &&
			fresh.Status.OperatorClaim.LeaseName == leaseName {
			return nil
		}
		fresh.Status.OperatorClaim = v1alpha1.OperatorClaimStatus{
			OperatorID:    operatorID,
			LeaseName:     leaseName,
			LastClaimTime: &now,
		}
		if err := m.Client.Status().Update(ctx, fresh); err != nil {
			return err
		}
		return nil
	})
}

func (m *OwnershipManager) recordClaimEvent(resource *v1alpha1.PgBouncerAurora, reason string, message string, args ...any) {
	if m.Recorder == nil || resource == nil {
		return
	}
	m.Recorder.Eventf(resource, nil, corev1.EventTypeNormal, reason, reason, message, args...)
}

func leaseExpired(lease *coordinationv1.Lease, duration time.Duration, now time.Time) bool {
	if lease == nil {
		return true
	}
	renewedAt := lease.Spec.RenewTime
	if renewedAt == nil {
		renewedAt = lease.Spec.AcquireTime
	}
	if renewedAt == nil {
		return true
	}
	return !renewedAt.After(now.Add(-duration))
}

func leaseRenewDue(lease *coordinationv1.Lease, renewInterval time.Duration, now time.Time) bool {
	if lease == nil || lease.Spec.RenewTime == nil {
		return true
	}
	return !lease.Spec.RenewTime.After(now.Add(-renewInterval))
}

func safeClaimDNSLabel(parts ...string) string {
	raw := strings.ToLower(strings.Join(parts, "-"))
	var builder strings.Builder
	previousHyphen := false
	for _, r := range raw {
		valid := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if valid {
			builder.WriteRune(r)
			previousHyphen = false
			continue
		}
		if !previousHyphen {
			builder.WriteByte('-')
			previousHyphen = true
		}
	}
	normalized := strings.Trim(builder.String(), "-")
	if normalized == "" {
		normalized = "pgba-claim"
	}
	if len(normalized) <= 63 {
		return normalized
	}
	sum := sha256.Sum256([]byte(normalized))
	suffix := hex.EncodeToString(sum[:])[:10]
	prefixLength := 63 - len(suffix) - 1
	prefix := strings.Trim(normalized[:prefixLength], "-")
	if prefix == "" {
		prefix = "pgba"
	}
	return prefix + "-" + suffix
}

func stringPtrValue(value *string) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

func retryableClaimError(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
}

// claimOrSkipWithLog is the shared claim gate for every operator work loop
// (reconcile, scheduled jobs, RDS metadata refresh): claim the resource or
// skip silently when another operator holds it, logging the skip once at V(1)
// with the caller's own message.
func claimOrSkipWithLog(ctx context.Context, ownership *OwnershipManager, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger, skipMessage string) (bool, error) {
	if ownership == nil || !ownership.Enabled() {
		return true, nil
	}
	claimed, err := ownership.ClaimOrSkip(ctx, resource, now)
	if err != nil || claimed {
		return claimed, err
	}
	logging.Debug(log, logging.Event{
		Summary: "claim skipped",
		Detail:  skipMessage,
		Attrs: []any{
			"operatorID", ownership.OperatorID,
			"claimTTL", NormalizeOperatorClaimDuration(ownership.LeaseDuration).String(),
		},
	})
	return false, nil
}
