package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func countDiscoveredRole(instances []domain.InstanceObservation, role domain.Role) int {
	count := 0
	for _, instance := range instances {
		if instance.Role == role {
			count++
		}
	}
	return count
}

func truncateLogValue(value string) string {
	const max = 300
	if len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

func singleString(values []string) string {
	if len(values) == 1 {
		return values[0]
	}
	if len(values) == 0 {
		return ""
	}
	return strings.Join(values, ",")
}

func stringSetDiff(left []string, right []string) []string {
	rightSet := domain.StringSet(right)
	out := make([]string, 0)
	for _, value := range left {
		if _, ok := rightSet[value]; !ok {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

// instanceApplyShape is the subset of instance fields that actually drive an
// apply. Plan and status are both projected into this shape and hashed so
// desired-state comparison ignores health/counter fields that change every tick
// but do not require re-applying workloads.
type instanceApplyShape struct {
	Name             string        `json:"name,omitempty"`
	Endpoint         string        `json:"endpoint,omitempty"`
	Port             int32         `json:"port,omitempty"`
	Role             v1alpha1.Role `json:"role,omitempty"`
	AvailabilityZone string        `json:"availabilityZone,omitempty"`
	DbiResourceId    string        `json:"dbiResourceId,omitempty"`
	Disabled         bool          `json:"disabled,omitempty"`
	Replicas         int32         `json:"replicas,omitempty"`
}

func instanceApplyShapeFromPlan(instances []domain.InstancePlan) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			Disabled:         instance.Disabled,
			Replicas:         instance.Replicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func instanceApplyShapeFromStatus(instances []v1alpha1.InstanceStatus) []instanceApplyShape {
	out := make([]instanceApplyShape, 0, len(instances))
	for _, instance := range instances {
		out = append(out, instanceApplyShape{
			Name:             instance.InstanceName,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
			Disabled:         instance.Disabled,
			Replicas:         instance.DesiredReplicas,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func defaultInt32Value(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func hashObject(value any) string {
	payload, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneMissingInstances(in []v1alpha1.MissingInstanceStatus) []v1alpha1.MissingInstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]v1alpha1.MissingInstanceStatus, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].FirstMissingTime = cloneTimePtr(in[i].FirstMissingTime)
		out[i].LastMissingTime = cloneTimePtr(in[i].LastMissingTime)
	}
	return out
}

func cloneTime(value metav1.Time) *metav1.Time {
	out := value.DeepCopy()
	return out
}

func cloneTimePtr(value *metav1.Time) *metav1.Time {
	if value == nil {
		return nil
	}
	return value.DeepCopy()
}
