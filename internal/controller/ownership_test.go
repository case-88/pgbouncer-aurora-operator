package controller

import (
	"context"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func TestOwnershipClaimCreatesLeaseAndStatus(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	manager := &OwnershipManager{Client: c, OperatorID: "db/central"}
	now := metav1.Now()

	claimed, err := manager.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("empty claim should be acquired")
	}

	lease := &coordinationv1.Lease{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: claimLeaseName(resource.Name)}, lease); err != nil {
		t.Fatal(err)
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "db/central" {
		t.Fatalf("holder identity mismatch: %#v", lease.Spec.HolderIdentity)
	}
	if lease.Spec.LeaseDurationSeconds == nil || *lease.Spec.LeaseDurationSeconds != 60 {
		t.Fatalf("lease duration mismatch: %#v", lease.Spec.LeaseDurationSeconds)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.OperatorClaim.OperatorID != "db/central" ||
		updated.Status.OperatorClaim.LeaseName != lease.Name ||
		updated.Status.OperatorClaim.LastClaimTime == nil {
		t.Fatalf("operator claim status mismatch: %#v", updated.Status.OperatorClaim)
	}
}

func TestOwnershipClaimSkipsFreshOtherOperator(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	other := "db/other"
	now := metav1.Now()
	nowMicro := metav1.NewMicroTime(now.Time)
	duration := int32(60)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: claimLeaseName(resource.Name), Namespace: resource.Namespace},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &other,
			LeaseDurationSeconds: &duration,
			RenewTime:            &nowMicro,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, lease).Build()
	manager := &OwnershipManager{Client: c, OperatorID: "db/central"}

	claimed, err := manager.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		t.Fatal("fresh other claim should be skipped")
	}
}

func TestOwnershipClaimTakesOverStaleLease(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	other := "db/other"
	now := metav1.Now()
	oldMicro := metav1.NewMicroTime(now.Time.Add(-2 * time.Minute))
	duration := int32(60)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: claimLeaseName(resource.Name), Namespace: resource.Namespace},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &other,
			LeaseDurationSeconds: &duration,
			RenewTime:            &oldMicro,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, lease).Build()
	manager := &OwnershipManager{Client: c, OperatorID: "db/central"}

	claimed, err := manager.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("stale claim should be acquired")
	}

	updatedLease := &coordinationv1.Lease{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: lease.Name}, updatedLease); err != nil {
		t.Fatal(err)
	}
	if updatedLease.Spec.HolderIdentity == nil || *updatedLease.Spec.HolderIdentity != "db/central" {
		t.Fatalf("lease was not taken over: %#v", updatedLease.Spec.HolderIdentity)
	}
}

func TestOwnershipClaimRenewsCurrentHolderWithoutStatusUpdate(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	operatorID := "db/central"
	now := metav1.NewTime(time.Date(2026, 7, 3, 13, 20, 0, 0, time.UTC))
	oldClaimTime := metav1.NewTime(now.Time.Add(-5 * time.Minute))
	resource.Status.OperatorClaim = v1alpha1.OperatorClaimStatus{
		OperatorID:    operatorID,
		LeaseName:     claimLeaseName(resource.Name),
		LastClaimTime: &oldClaimTime,
	}
	oldRenewMicro := metav1.NewMicroTime(now.Time.Add(-30 * time.Second))
	duration := int32(60)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: claimLeaseName(resource.Name), Namespace: resource.Namespace},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &operatorID,
			LeaseDurationSeconds: &duration,
			RenewTime:            &oldRenewMicro,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, lease).Build()
	manager := &OwnershipManager{Client: c, OperatorID: operatorID, RenewInterval: 10 * time.Second}

	claimed, err := manager.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("current holder should renew its lease")
	}

	updatedLease := &coordinationv1.Lease{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: lease.Name}, updatedLease); err != nil {
		t.Fatal(err)
	}
	if updatedLease.Spec.RenewTime == nil || !updatedLease.Spec.RenewTime.Time.After(oldRenewMicro.Time) {
		t.Fatalf("lease renew time was not updated: %#v", updatedLease.Spec.RenewTime)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.OperatorClaim.OperatorID != operatorID ||
		updated.Status.OperatorClaim.LeaseName != claimLeaseName(resource.Name) ||
		updated.Status.OperatorClaim.LastClaimTime == nil ||
		updated.Status.OperatorClaim.LastClaimTime.Time.UnixNano() != oldClaimTime.Time.UnixNano() {
		t.Fatalf("operator claim status should not change on renewal: %#v", updated.Status.OperatorClaim)
	}
}

func TestOwnershipClaimRetriesConflictWithFreshLeaseRead(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	operatorID := "db/central"
	now := metav1.NewTime(time.Date(2026, 7, 3, 13, 30, 0, 0, time.UTC))
	oldRenewMicro := metav1.NewMicroTime(now.Time.Add(-30 * time.Second))
	duration := int32(60)
	staleLease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: claimLeaseName(resource.Name), Namespace: resource.Namespace, ResourceVersion: "1"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &operatorID,
			LeaseDurationSeconds: &duration,
			RenewTime:            &oldRenewMicro,
		},
	}
	freshLease := staleLease.DeepCopy()
	freshLease.ResourceVersion = "2"
	leaseReader := &sequenceLeaseReader{leases: []*coordinationv1.Lease{staleLease, freshLease}}
	updateAttempts := 0
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, freshLease).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*coordinationv1.Lease); ok {
					updateAttempts++
					if updateAttempts == 1 {
						return apierrors.NewConflict(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, obj.GetName(), nil)
					}
				}
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	manager := &OwnershipManager{Client: c, LeaseReader: leaseReader, OperatorID: operatorID, RenewInterval: 10 * time.Second}

	claimed, err := manager.ClaimOrSkip(ctx, resource, now)
	if err != nil {
		t.Fatal(err)
	}
	if !claimed {
		t.Fatal("current holder should renew after retry")
	}
	if leaseReader.reads < 2 {
		t.Fatalf("expected retry to reread lease through LeaseReader, got %d read(s)", leaseReader.reads)
	}
	if updateAttempts != 2 {
		t.Fatalf("expected two lease update attempts, got %d", updateAttempts)
	}
	updatedLease := &coordinationv1.Lease{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: resource.Namespace, Name: freshLease.Name}, updatedLease); err != nil {
		t.Fatal(err)
	}
	if updatedLease.Spec.RenewTime == nil || !updatedLease.Spec.RenewTime.Time.After(oldRenewMicro.Time) {
		t.Fatalf("lease renew time was not updated after conflict retry: %#v", updatedLease.Spec.RenewTime)
	}
}

func TestClaimLeaseNameIsStableDNSLabel(t *testing.T) {
	longName := "cluster.with.dot.and-a-very-long-name-that-would-not-fit-in-a-single-dns-label"
	name := claimLeaseName(longName)
	if len(name) > 63 {
		t.Fatalf("claim lease name too long: %s", name)
	}
	if name != claimLeaseName(longName) {
		t.Fatalf("claim lease name should be stable")
	}
}

type sequenceLeaseReader struct {
	leases []*coordinationv1.Lease
	reads  int
}

func (r *sequenceLeaseReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if len(r.leases) == 0 {
		return apierrors.NewNotFound(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, key.Name)
	}
	index := r.reads
	if index >= len(r.leases) {
		index = len(r.leases) - 1
	}
	r.reads++
	lease, ok := obj.(*coordinationv1.Lease)
	if !ok {
		return apierrors.NewBadRequest("sequenceLeaseReader only supports Lease")
	}
	r.leases[index].DeepCopyInto(lease)
	return nil
}

func (r *sequenceLeaseReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return apierrors.NewBadRequest("sequenceLeaseReader does not support List")
}
