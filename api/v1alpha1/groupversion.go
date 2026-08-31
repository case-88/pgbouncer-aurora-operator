// Package v1alpha1 은 PgBouncerAurora CR 의 공개 스키마다.
//
// 이 패키지는 사용자 대면 계약이라 버전이 붙는다. 그래서 control 은 여기를
// import 하지 않는다 — 판단이 CRD 버전에 묶이면 API 전환이 곧 판단 변경이
// 된다. 바깥 이름과 안쪽 이름을 잇는 번역은 조립(observe)과 apply 두 곳에만
// 있다. .docs/overview.md가 책임 경계와 정본 규칙을 설명한다.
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

	// AddToScheme 은 등록된 타입을 Scheme 에 더한다.
	AddToScheme = SchemeBuilder.AddToScheme
)
