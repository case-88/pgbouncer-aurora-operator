// §5.3 · group·version·scheme

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion 은 이 패키지가 정의하는 API group 과 version 이다.
	GroupVersion = schema.GroupVersion{Group: "pgbouncer-aurora.io", Version: "v1alpha1"}

	// SchemeBuilder 는 root 타입을 scheme 에 등록한다.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme 은 이 패키지의 타입을 scheme 에 더한다.
	AddToScheme = SchemeBuilder.AddToScheme
)
