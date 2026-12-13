// §5.3 · api/v1alpha1 · 완료 기준: 생성된 CRD 가 1차 설계의 예시 CR 을 받아들이고, 저장 전 거부 규칙을 실제로 거부한다.
//
// API server 를 띄우지 않고 apiextensions-apiserver 의 같은 코드(structural schema 검증·defaulting·CEL)를 직접 부른다.
package v1alpha1

import (
	"context"
	"os"
	"strings"
	"testing"

	apiextensionsinternal "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	structuraldefaulting "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"sigs.k8s.io/yaml"
)

// exampleCR 은 .docs/configuration.md "CR 구조 예시" 를 그대로 옮긴 것이다.
const exampleCR = `
apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
metadata:
  name: orders
  namespace: db
spec:
  secrets:
    manager: orders-manager
    user: orders-user
  discovery:
    clusterName: orders-aurora
    endpointDomain: abc.ap-northeast-2.rds.amazonaws.com
    port: 5432
    database: postgres
    sslMode: verify-full
  agent:
    image: ghcr.io/imweb/pgbouncer-agent:v0.3.0
    logFormat: plain
    upgradePolicy: rollout
    upgradeWindow: "0 3 * * *"
    selfResumeAfter: 1m
    podReclaimTimeout: 5m
  pgbouncer:
    image: ghcr.io/imweb/pgbouncer:1.24
    replicas: 2
    config:
      pgbouncer:
        pool_mode: transaction
        listen_port: "6432"
      databases:
        "*": {}
      users: {}
    writer:
      replicas: 2
    reader:
      replicas: 4
  services:
    writer:
      type: ClusterIP
      port: 6432
    reader:
      type: ClusterIP
      port: 6432
  topologyPolicy:
    unhealthyThreshold: 3
    unhealthyAfter: 5s
    healthyThreshold: 2
    healthyAfter: 5s
    missingThreshold: 3
    missingAfter: 30s
    writerIsAlsoReader: false
    dropOldWriterConnections: false
    bluegreen:
      enabled: true
      switchTimeout: 2m
      switchResumeTimeout: 30s
      dropBlueConnections: true
      suspendBlueWriteConnections: true
`

// crdSchema 는 deploy/crd.yaml 의 v1alpha1 schema 를 internal·structural 두 형태로 읽는다.
func crdSchema(t *testing.T) (*apiextensionsinternal.JSONSchemaProps, *structuralschema.Structural) {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/crd.yaml")
	if err != nil {
		t.Fatalf("deploy/crd.yaml 읽기: %v (make generate 를 먼저 실행하라)", err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("CRD 파싱: %v", err)
	}
	var v1 *apiextensionsv1.JSONSchemaProps
	for _, ver := range crd.Spec.Versions {
		if ver.Name == GroupVersion.Version {
			v1 = ver.Schema.OpenAPIV3Schema
		}
	}
	if v1 == nil {
		t.Fatalf("CRD 에 %s 버전이 없다", GroupVersion.Version)
	}
	internal := &apiextensionsinternal.JSONSchemaProps{}
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(v1, internal, nil); err != nil {
		t.Fatalf("schema 변환: %v", err)
	}
	s, err := structuralschema.NewStructural(internal)
	if err != nil {
		t.Fatalf("structural schema: %v", err)
	}
	return internal, s
}

// admit 은 API server 가 저장 전에 하는 일을 같은 순서로 흉내 낸다: defaulting → schema 검증 → CEL.
// 거부 사유를 하나로 합쳐 돌려준다. 비어 있으면 저장된다.
func admit(t *testing.T, internal *apiextensionsinternal.JSONSchemaProps, s *structuralschema.Structural, manifest string) string {
	t.Helper()
	obj := map[string]interface{}{}
	if err := yaml.Unmarshal([]byte(manifest), &obj); err != nil {
		t.Fatalf("CR 파싱: %v", err)
	}
	structuraldefaulting.Default(obj, s)

	var reasons []string
	validator, _, err := apiservervalidation.NewSchemaValidator(internal)
	if err != nil {
		t.Fatalf("schema validator: %v", err)
	}
	for _, e := range apiservervalidation.ValidateCustomResource(nil, obj, validator) {
		reasons = append(reasons, e.Error())
	}
	celValidator := cel.NewValidator(s, true, celconfig.PerCallLimit)
	errs, _ := celValidator.Validate(context.Background(), field.NewPath(""), s, obj, nil, celconfig.RuntimeCELCostBudget)
	for _, e := range errs {
		reasons = append(reasons, e.Error())
	}
	return strings.Join(reasons, "\n")
}

func TestExampleCRIsAccepted(t *testing.T) {
	internal, s := crdSchema(t)
	if got := admit(t, internal, s, exampleCR); got != "" {
		t.Fatalf("1차 설계의 예시 CR 이 거부됐다:\n%s", got)
	}
}

func TestDefaultsAreFilledByCRD(t *testing.T) {
	// 기본값이 계약인 항목은 Manager 코드가 아니라 CRD 가 채운다. 최소 CR 을 넣고 채워진 값을 본다.
	internal, s := crdSchema(t)
	obj := map[string]interface{}{}
	minimal := `
apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
metadata: {name: min, namespace: db}
spec:
  secrets: {manager: m}
  discovery: {clusterName: c, endpointDomain: d}
  pgbouncer: {image: pgbouncer:1}
`
	if err := yaml.Unmarshal([]byte(minimal), &obj); err != nil {
		t.Fatal(err)
	}
	structuraldefaulting.Default(obj, s)
	spec := obj["spec"].(map[string]interface{})
	want := map[string]interface{}{
		"discovery.port":                                       int64(5432),
		"discovery.database":                                   "postgres",
		"discovery.sslMode":                                    "verify-full",
		"agent.logFormat":                                      "plain",
		"agent.upgradePolicy":                                  "rollout",
		"agent.selfResumeAfter":                                "1m",
		"agent.podReclaimTimeout":                              "5m",
		"pgbouncer.replicas":                                   int64(1),
		"services.writer.type":                                 "ClusterIP",
		"services.writer.port":                                 int64(6432),
		"services.reader.type":                                 "ClusterIP",
		"services.reader.port":                                 int64(6432),
		"topologyPolicy.unhealthyThreshold":                    int64(3),
		"topologyPolicy.unhealthyAfter":                        "5s",
		"topologyPolicy.healthyThreshold":                      int64(2),
		"topologyPolicy.healthyAfter":                          "5s",
		"topologyPolicy.missingThreshold":                      int64(3),
		"topologyPolicy.missingAfter":                          "30s",
		"topologyPolicy.bluegreen.enabled":                     true,
		"topologyPolicy.bluegreen.switchTimeout":               "2m",
		"topologyPolicy.bluegreen.switchResumeTimeout":         "30s",
		"topologyPolicy.bluegreen.dropBlueConnections":         true,
		"topologyPolicy.bluegreen.suspendBlueWriteConnections": true,
	}
	for path, exp := range want {
		var cur interface{} = spec
		for _, k := range strings.Split(path, ".") {
			m, ok := cur.(map[string]interface{})
			if !ok {
				t.Fatalf("%s: 경로 중간 %q 가 map 이 아니다", path, k)
			}
			cur = m[k]
		}
		if cur != exp {
			t.Errorf("%s = %v (%T), want %v (%T)", path, cur, cur, exp, exp)
		}
	}
	if got := admit(t, internal, s, minimal); got != "" {
		t.Fatalf("최소 CR 이 거부됐다:\n%s", got)
	}
}

func TestCRDRejectsBeforeStore(t *testing.T) {
	// .docs/configuration.md "CRD가 저장 전에 거부하는 규칙" 표의 각 행이 실제로 거부되는지 본다.
	internal, s := crdSchema(t)
	cases := []struct {
		name    string
		mutate  string // exampleCR 안에서 바꿀 줄 (old=>new)
		wantMsg string
	}{
		{"selfResumeAfter 가 switchResumeTimeout 보다 작다", "selfResumeAfter: 1m=>selfResumeAfter: 10s", "selfResumeAfter"},
		{"listen_port 범위 밖", `listen_port: "6432"=>listen_port: "70000"`, "listen_port"},
		{"listen_port 숫자 아님", `listen_port: "6432"=>listen_port: "abc"`, "listen_port"},
		{"unix_socket_mode 형식", `pool_mode: transaction=>unix_socket_mode: "777"`, "unix_socket_mode"},
		{"replicas 0", "replicas: 4=>replicas: 0", "replicas"},
		{"strategy Recreate", "replicas: 2\n    config:=>replicas: 2\n    strategy: {type: Recreate}\n    config:", "strategy"},
		{"logFormat 허용값 밖", "logFormat: plain=>logFormat: text", "logFormat"},
		{"terminationGracePeriodSeconds 음수", "replicas: 2\n    config:=>replicas: 2\n    terminationGracePeriodSeconds: -1\n    config:", "terminationGracePeriodSeconds"},
		{"PDB 두 값 동시", "replicas: 2\n    config:=>replicas: 2\n    podDisruptionBudget: {minAvailable: 1, maxUnavailable: 1}\n    config:", "mutually exclusive"},
		{"ExternalName Service", "type: ClusterIP\n      port: 6432\n    reader:=>type: ExternalName\n      port: 6432\n    reader:", "type"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			old, new, _ := strings.Cut(c.mutate, "=>")
			if !strings.Contains(exampleCR, old) {
				t.Fatalf("예시 CR 에 %q 가 없다. 테스트 자체를 고쳐라", old)
			}
			got := admit(t, internal, s, strings.Replace(exampleCR, old, new, 1))
			if got == "" {
				t.Fatalf("거부돼야 하는데 통과했다")
			}
			if !strings.Contains(got, c.wantMsg) {
				t.Fatalf("거부 사유에 %q 가 없다:\n%s", c.wantMsg, got)
			}
		})
	}
}
