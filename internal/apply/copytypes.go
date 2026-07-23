package apply

import (
	corev1 "k8s.io/api/core/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func mergeStringMap(common, override map[string]string) map[string]string {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(common)+len(override))
	for key, value := range common {
		out[key] = value
	}
	for key, value := range override {
		out[key] = value
	}
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func copySlice[T any](in []T, copyInto func(*T, *T)) []T {
	if in == nil {
		return nil
	}
	out := make([]T, len(in))
	for i := range in {
		copyInto(&in[i], &out[i])
	}
	return out
}

func copyDeep[T any](in *T, copyInto func(*T, *T)) *T {
	if in == nil {
		return nil
	}
	out := new(T)
	copyInto(in, out)
	return out
}

func copyResources(in corev1.ResourceRequirements) corev1.ResourceRequirements {
	var out corev1.ResourceRequirements
	in.DeepCopyInto(&out)
	return out
}

func clonePtr[T any](in *T) *T {
	if in == nil {
		return nil
	}
	value := *in
	return &value
}

func copyPDBSpec(in *v1alpha1.PodDisruptionBudgetSpec) *v1alpha1.PodDisruptionBudgetSpec {
	if in == nil {
		return nil
	}
	out := new(v1alpha1.PodDisruptionBudgetSpec)
	in.DeepCopyInto(out)
	return out
}

func dereferenceInt32(in *int32) int32 {
	if in == nil {
		return 0
	}
	return *in
}
