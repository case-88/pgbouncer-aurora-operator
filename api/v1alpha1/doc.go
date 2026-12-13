// Package v1alpha1 은 "CR 에 무엇을 적을 수 있고, 무엇이 저장 전에 거부되는가" 에 답한다.
// §5.3 을 번역한다. 저장 전 검사는 코드가 아니라 marker 가 정하고 controller-gen 이 CRD 로 옮긴다.
//
// +groupName=pgbouncer-aurora.io
// +kubebuilder:object:generate=true
package v1alpha1
