// §5.3 · api/v1alpha1
//
// Package v1alpha1 은 PgBouncerAurora CR 의 공개 스키마다. 사용자가 보는 계약이라 버전이 붙는다.
// control 은 이 패키지를 import 하지 않는다. runtime 이 spec 에서 판단에 필요한 값만 옮겨 준다.
// 필드의 뜻과 소유권은 .docs/configuration.md 가 정하고, 여기서는 그 표를 Go 타입과 CRD 검증 marker 로 옮긴다.
//
// +kubebuilder:object:generate=true
// +groupName=pgbouncer-aurora.io
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion 은 이 패키지가 등록하는 group/version 이다.
	GroupVersion = schema.GroupVersion{Group: "pgbouncer-aurora.io", Version: "v1alpha1"}

	// SchemeBuilder 는 Go 타입을 GroupVersion 에 등록한다.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme 은 등록된 타입을 Scheme 에 더한다. cmd/manager 와 테스트가 부른다.
	AddToScheme = SchemeBuilder.AddToScheme
)
