package domain

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// Small generic helpers shared across layers. Domain rules live in
// predicate.go; this file is only for the plumbing they and the layers above
// have in common.

// StringSet builds a membership set from a string slice.
func StringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

// CloneMissingInstances deep-copies a missing-instance list, including the
// time pointers, so callers can mutate their copy without corrupting status.
func CloneMissingInstances(in []v1alpha1.MissingInstanceStatus) []v1alpha1.MissingInstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]v1alpha1.MissingInstanceStatus, len(in))
	copy(out, in)
	for i := range out {
		out[i].FirstMissingTime = CloneTimePtr(in[i].FirstMissingTime)
		out[i].LastMissingTime = CloneTimePtr(in[i].LastMissingTime)
	}
	return out
}

// CloneTime copies a time value into a fresh pointer.
func CloneTime(value metav1.Time) *metav1.Time {
	out := value
	return &out
}

// CloneTimePtr copies an optional time pointer.
func CloneTimePtr(value *metav1.Time) *metav1.Time {
	if value == nil {
		return nil
	}
	out := *value
	return &out
}

// CloneStrings copies a string slice; nil stays nil.
func CloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
