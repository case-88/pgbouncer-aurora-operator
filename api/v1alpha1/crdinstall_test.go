// §5.3 · api/v1alpha1 · CRD 자체의 검증. API server 가 CRD create 때 돌리는 코드와 같다:
// structural schema, CEL 컴파일, 규칙별 예상 비용 예산, list-type·printcolumn 경로.
// hack/trimcrd 가 지운 결과(deploy/crd.yaml)를 검사한다.
package v1alpha1

import (
	"context"
	"os"
	"strings"
	"testing"

	apiextensionsinternal "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	"sigs.k8s.io/yaml"
)

func TestCRDIsAcceptedByAPIServerValidation(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v1 apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &v1); err != nil {
		t.Fatal(err)
	}
	internal := &apiextensionsinternal.CustomResourceDefinition{}
	if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(&v1, internal, nil); err != nil {
		t.Fatal(err)
	}
	// API server 의 strategy 가 create 때 채우는 값. 검증은 그 뒤에 돈다.
	internal.Status.StoredVersions = []string{GroupVersion.Version}
	errs := validation.ValidateCustomResourceDefinition(context.Background(), internal)
	if len(errs) > 0 {
		var lines []string
		for _, e := range errs {
			lines = append(lines, e.Error())
		}
		t.Fatalf("API server 가 이 CRD 를 거부한다:\n%s", strings.Join(lines, "\n"))
	}
}

func TestTrimKeepsOperatorFieldDescriptions(t *testing.T) {
	// 1차: spec.pgbouncer 하위 Kubernetes 설명만 줄이고 operator 고유 field 설명은 남긴다.
	raw, err := os.ReadFile("../../deploy/crd.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v1 apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &v1); err != nil {
		t.Fatal(err)
	}
	pgb := v1.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["pgbouncer"]
	for _, f := range []string{"image", "config", "replicas", "writer", "reader", "podDisruptionBudget", "sidecars", "volumes"} {
		if pgb.Properties[f].Description == "" {
			t.Errorf("spec.pgbouncer.%s 의 description 이 지워졌다", f)
		}
	}
	if pgb.Properties["writer"].Properties["replicas"].Description == "" {
		t.Errorf("spec.pgbouncer.writer.replicas 의 description 이 지워졌다")
	}
	// Kubernetes 하위(예: affinity 의 내부)는 지워져 있어야 한다.
	aff := pgb.Properties["affinity"]
	if aff.Properties["nodeAffinity"].Description != "" {
		t.Errorf("Kubernetes 하위 description 은 지워야 한다")
	}
}
