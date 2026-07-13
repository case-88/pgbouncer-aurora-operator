// Manual DeepCopy implementations for the CRD types. Kept by hand so the
// file list stays fixed; update together with types.go in the same batch.
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// DeepCopyObject implements runtime.Object.
func (in *PgBouncerAurora) DeepCopyObject() runtime.Object {
	out := new(PgBouncerAurora)
	in.DeepCopyInto(out)
	return out
}

// DeepCopy returns a deep copy of the resource.
func (in *PgBouncerAurora) DeepCopy() *PgBouncerAurora {
	out := new(PgBouncerAurora)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto copies the receiver into out.
func (in *PgBouncerAurora) DeepCopyInto(out *PgBouncerAurora) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

// DeepCopyObject implements runtime.Object.
func (in *PgBouncerAuroraList) DeepCopyObject() runtime.Object {
	out := new(PgBouncerAuroraList)
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]PgBouncerAurora, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
	return out
}

// DeepCopyInto copies the spec into out.
func (in *PgBouncerAuroraSpec) DeepCopyInto(out *PgBouncerAuroraSpec) {
	*out = *in
	in.PgBouncer.DeepCopyInto(&out.PgBouncer)
}

// DeepCopyInto copies the pgbouncer spec into out.
func (in *PgBouncerSpec) DeepCopyInto(out *PgBouncerSpec) {
	*out = *in
	if in.Replicas != nil {
		v := *in.Replicas
		out.Replicas = &v
	}
	if in.TerminationGracePeriodSeconds != nil {
		v := *in.TerminationGracePeriodSeconds
		out.TerminationGracePeriodSeconds = &v
	}
	in.Config.DeepCopyInto(&out.Config)
	in.Writer.DeepCopyInto(&out.Writer)
	in.Reader.DeepCopyInto(&out.Reader)
}

// DeepCopyInto copies the config into out.
func (in *PgBouncerConfigSpec) DeepCopyInto(out *PgBouncerConfigSpec) {
	out.PgBouncer = copyStringMap(in.PgBouncer)
	out.Database = copyStringMap(in.Database)
}

// DeepCopyInto copies the role override into out.
func (in *RoleOverrideSpec) DeepCopyInto(out *RoleOverrideSpec) {
	if in.Replicas != nil {
		v := *in.Replicas
		out.Replicas = &v
	}
	in.Config.DeepCopyInto(&out.Config)
}

// DeepCopyInto copies the status into out.
func (in *PgBouncerAuroraStatus) DeepCopyInto(out *PgBouncerAuroraStatus) {
	*out = *in
	out.Topology.Readers = copyStringSlice(in.Topology.Readers)
	out.Topology.Conflicts = copyStringSlice(in.Topology.Conflicts)
	out.Topology.Streaks.ReaderMissing = copyInt32Map(in.Topology.Streaks.ReaderMissing)
	out.Topology.Streaks.ReaderMissingSince = copyTimeMap(in.Topology.Streaks.ReaderMissingSince)
	out.Desired.Writer.Hosts = copyStringSlice(in.Desired.Writer.Hosts)
	out.Desired.Reader.Hosts = copyStringSlice(in.Desired.Reader.Hosts)
	if in.Transition.Since != nil {
		out.Transition.Since = in.Transition.Since.DeepCopy()
	}
	if in.Failover.SwitchedAt != nil {
		out.Failover.SwitchedAt = in.Failover.SwitchedAt.DeepCopy()
	}
	if in.BlueGreen.SwitchedAt != nil {
		out.BlueGreen.SwitchedAt = in.BlueGreen.SwitchedAt.DeepCopy()
	}
	if in.BlueGreen.Green != nil {
		out.BlueGreen.Green = make([]GreenInstanceStatus, len(in.BlueGreen.Green))
		copy(out.BlueGreen.Green, in.BlueGreen.Green)
	}
	out.ReaderSet.Added = copyStringSlice(in.ReaderSet.Added)
	out.ReaderSet.Removed = copyStringSlice(in.ReaderSet.Removed)
	if in.RDSObservation.ObservedAt != nil {
		out.RDSObservation.ObservedAt = in.RDSObservation.ObservedAt.DeepCopy()
	}
	if in.RDS.RefreshedAt != nil {
		out.RDS.RefreshedAt = in.RDS.RefreshedAt.DeepCopy()
	}
	if in.RDS.BluegreenRefreshedAt != nil {
		out.RDS.BluegreenRefreshedAt = in.RDS.BluegreenRefreshedAt.DeepCopy()
	}
	if in.RDS.Instances != nil {
		out.RDS.Instances = make(map[string]RDSInstanceStatus, len(in.RDS.Instances))
		for k, v := range in.RDS.Instances {
			out.RDS.Instances[k] = v
		}
	}
	if in.Conditions != nil {
		out.Conditions = make([]metav1.Condition, len(in.Conditions))
		for i := range in.Conditions {
			in.Conditions[i].DeepCopyInto(&out.Conditions[i])
		}
	}
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyInt32Map(in map[string]int32) map[string]int32 {
	if in == nil {
		return nil
	}
	out := make(map[string]int32, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyTimeMap(in map[string]metav1.Time) map[string]metav1.Time {
	if in == nil {
		return nil
	}
	out := make(map[string]metav1.Time, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyStringSlice(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
