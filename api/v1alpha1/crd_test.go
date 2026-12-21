// §5.3 · CRD 스키마 테스트. API server 바이너리 없이 같은 코드 경로를 직접 부른다

package v1alpha1

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	structuraldefaulting "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	structuralpruning "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	apiservervalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"sigs.k8s.io/yaml"
)

const (
	crdPath       = "../../deploy/crd.yaml"
	exampleCRPath = "../../deploy/example-cr.yaml"
)

const minimalCR = `apiVersion: pgbouncer-aurora.io/v1alpha1
kind: PgBouncerAurora
metadata:
  name: orders
  namespace: db
spec:
  secrets:
    manager: orders-manager
  discovery:
    clusterName: orders-aurora
    endpointDomain: abc.ap-northeast-2.rds.amazonaws.com
  pgbouncer:
    image: ghcr.io/cloudnative-pg/pgbouncer:1.25.2
`

func TestCRDDefaults(t *testing.T) {
	crd := readCRD(t)
	internal, structural := schemaOf(t, crd)

	obj := loadCR(t, minimalCR)
	structuraldefaulting.Default(obj, structural)

	for _, tc := range []struct {
		path []string
		want interface{}
	}{
		{[]string{"spec", "discovery", "port"}, int64(5432)},
		{[]string{"spec", "discovery", "database"}, "postgres"},
		{[]string{"spec", "discovery", "sslMode"}, "require"},
		{[]string{"spec", "agent", "logFormat"}, "plain"},
		{[]string{"spec", "agent", "upgradePolicy"}, "rollout"},
		{[]string{"spec", "agent", "selfResumeAfter"}, "1m"},
		{[]string{"spec", "agent", "podReclaimTimeout"}, "5m"},
		{[]string{"spec", "pgbouncer", "replicas"}, int64(1)},
		{[]string{"spec", "pgbouncer", "strategy", "type"}, "RollingUpdate"},
		{[]string{"spec", "pgbouncer", "zoneNodeLabel"}, "topology.kubernetes.io/zone"},
		{[]string{"spec", "pgbouncer", "reader", "enabled"}, true},
		{[]string{"spec", "services", "writer", "type"}, "ClusterIP"},
		{[]string{"spec", "services", "writer", "port"}, int64(6432)},
		{[]string{"spec", "services", "reader", "type"}, "ClusterIP"},
		{[]string{"spec", "services", "reader", "port"}, int64(6432)},
		{[]string{"spec", "topologyPolicy", "unhealthyThreshold"}, int64(3)},
		{[]string{"spec", "topologyPolicy", "unhealthyAfter"}, "5s"},
		{[]string{"spec", "topologyPolicy", "healthyThreshold"}, int64(2)},
		{[]string{"spec", "topologyPolicy", "healthyAfter"}, "5s"},
		{[]string{"spec", "topologyPolicy", "missingThreshold"}, int64(3)},
		{[]string{"spec", "topologyPolicy", "missingAfter"}, "30s"},
		{[]string{"spec", "topologyPolicy", "bluegreen", "enabled"}, true},
		{[]string{"spec", "topologyPolicy", "bluegreen", "switchTimeout"}, "2m"},
		{[]string{"spec", "topologyPolicy", "bluegreen", "switchResumeTimeout"}, "30s"},
		{[]string{"spec", "topologyPolicy", "bluegreen", "dropBlueConnections"}, true},
		{[]string{"spec", "topologyPolicy", "bluegreen", "suspendBlueWriteConnections"}, true},
	} {
		got, ok := lookup(obj, tc.path...)
		if !ok {
			t.Errorf("%s 가 채워지지 않았다", strings.Join(tc.path, "."))
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %#v, want %#v", strings.Join(tc.path, "."), got, tc.want)
		}
	}

	// status 는 판단 입력이 아니라 기록이므로 기본값을 두지 않는다
	status, ok := internal.Properties["status"]
	if !ok {
		t.Fatal("CRD 에 status schema 가 없다")
	}
	if paths := defaultPaths(&status, "status"); len(paths) > 0 {
		t.Errorf("status 에 기본값이 있다: %v", paths)
	}
	conditions, ok := status.Properties["conditions"]
	if !ok {
		t.Fatal("status.conditions schema 가 없다")
	}
	if conditions.XListType == nil || *conditions.XListType != "map" {
		t.Errorf("conditions.x-kubernetes-list-type = %v, want map", conditions.XListType)
	}
	if len(conditions.XListMapKeys) != 1 || conditions.XListMapKeys[0] != "type" {
		t.Errorf("conditions.x-kubernetes-list-map-keys = %v, want [type]", conditions.XListMapKeys)
	}
}

func TestCRDIsAcceptedByAPIServerValidation(t *testing.T) {
	crd := readCRD(t)
	internal, structural := schemaOf(t, crd)

	var internalCRD apiextensions.CustomResourceDefinition
	if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(crd, &internalCRD, nil); err != nil {
		t.Fatalf("CRD 변환: %v", err)
	}
	// API server 는 create 때 이 값을 채운다. 설치 가능성 검사도 그 값을 전제한다.
	internalCRD.Status.StoredVersions = []string{internalCRD.Spec.Versions[0].Name}
	if errs := apiextensionsvalidation.ValidateCustomResourceDefinition(context.Background(), &internalCRD); len(errs) > 0 {
		t.Errorf("CRD 가 API server 검증을 통과하지 못한다: %v", errs)
	}

	// trim 은 Kubernetes 하위 설명만 지우고 operator 필드 설명은 남긴다.
	spec := internal.Properties["spec"]
	pgb := spec.Properties["pgbouncer"]
	if pgb.Description == "" || pgb.Properties["additionalReaders"].Description == "" {
		t.Error("operator field descriptions were trimmed")
	}
	if d := pgb.Properties["affinity"].Properties["nodeAffinity"].Description; d != "" {
		t.Errorf("kubernetes sub-field description survived trim: %q", d)
	}
	for _, name := range []string{"podSecurityContext", "securityContext"} {
		f := pgb.Properties[name]
		if f.Description == "" {
			t.Errorf("%s 의 한 줄 설명이 지워졌다", name)
		}
		sp, ok := f.Properties["seccompProfile"]
		if !ok {
			t.Errorf("%s.seccompProfile 이 스키마에 없다", name)
		} else if d := sp.Description; d != "" {
			t.Errorf("%s.seccompProfile description survived trim: %q", name, d)
		}
	}

	// 1차 설계의 예시 CR 은 그대로 통과한다
	example := loadCRFile(t, exampleCRPath)
	structuraldefaulting.Default(example, structural)
	if errs := validateCR(t, internal, structural, example); len(errs) > 0 {
		t.Errorf("예시 CR 이 검증을 통과하지 못한다:\n%s", strings.Join(errs, "\n"))
	}

	// 저장 전 검사가 막는 입력. 각 줄이 서로 다른 안전 규칙을 지킨다.
	cases := []struct {
		name   string
		mutate func(spec map[string]interface{})
		want   string
	}{
		{"replicas 0", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["replicas"] = 0
		}, "spec.pgbouncer.replicas"},
		{"logFormat text", func(spec map[string]interface{}) {
			child(t, spec, "agent")["logFormat"] = "text"
		}, "spec.agent.logFormat"},
		{"listen_port 70000", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "config")["pgbouncer"] = map[string]interface{}{"listen_port": "70000"}
		}, "listen_port must be a decimal 1..65535"},
		{"listen_port abc", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "config")["pgbouncer"] = map[string]interface{}{"listen_port": "abc"}
		}, "listen_port must be a decimal 1..65535"},
		{"listen_port leading zero", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "config")["pgbouncer"] = map[string]interface{}{"listen_port": "06432"}
		}, "listen_port must be a decimal 1..65535"},
		{"strategy Recreate", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["strategy"] = map[string]interface{}{"type": "Recreate"}
		}, "spec.pgbouncer.strategy.type"},
		{"terminationGracePeriodSeconds -1", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["terminationGracePeriodSeconds"] = -1
		}, "spec.pgbouncer.terminationGracePeriodSeconds"},
		{"writer service ExternalName", func(spec map[string]interface{}) {
			ensure(spec, "services", "writer")["type"] = "ExternalName"
		}, "spec.services.writer.type"},
		{"reader service SameZone", func(spec map[string]interface{}) {
			ensure(spec, "services", "reader")["trafficDistribution"] = "SameZone"
		}, "spec.services.reader.trafficDistribution"},
		{"additionalReaders key Az_A", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["additionalReaders"] = map[string]interface{}{"Az_A": map[string]interface{}{}}
		}, "additionalReaders keys must be RFC 1123 labels"},
		{"unix_socket_mode 777", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "config")["pgbouncer"] = map[string]interface{}{"unix_socket_mode": "777"}
		}, "unix_socket_mode must be a four-digit octal number"},
		{"additionalReaders 5", func(spec map[string]interface{}) {
			groups := map[string]interface{}{}
			for _, k := range []string{"a", "b", "c", "d", "e"} {
				groups[k] = map[string]interface{}{}
			}
			child(t, spec, "pgbouncer")["additionalReaders"] = groups
		}, "spec.pgbouncer.additionalReaders"},
		{"additionalReaders key writer", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["additionalReaders"] = map[string]interface{}{"writer": map[string]interface{}{}}
		}, "additionalReaders keys must be RFC 1123 labels"},
		{"writer zone", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "writer")["zone"] = "ap-northeast-2a"
		}, "zone is only allowed under spec.pgbouncer.additionalReaders"},
		{"noZoneMatch without zone", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["additionalReaders"] = map[string]interface{}{"a": map[string]interface{}{"noZoneMatch": "anyZone"}}
		}, "noZoneMatch requires zone"},
		{"noZoneMatch with empty zone", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["additionalReaders"] = map[string]interface{}{"a": map[string]interface{}{"zone": "", "noZoneMatch": "anyZone"}}
		}, "noZoneMatch requires zone"},
		{"noHealthyReader none", func(spec map[string]interface{}) {
			ensure(spec, "topologyPolicy")["noHealthyReader"] = "none"
		}, "spec.topologyPolicy.noHealthyReader"},
		{"selfResumeAfter 10s", func(spec map[string]interface{}) {
			child(t, spec, "agent")["selfResumeAfter"] = "10s"
		}, "must be greater than"},
		{"pdb both", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["podDisruptionBudget"] = map[string]interface{}{
				"minAvailable":   1,
				"maxUnavailable": 1,
			}
		}, "mutually exclusive"},
		{"pdb neither", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["podDisruptionBudget"] = map[string]interface{}{}
		}, "one of minAvailable or maxUnavailable is required"},
		{"reader pdb policy only", func(spec map[string]interface{}) {
			child(t, child(t, spec, "pgbouncer"), "reader")["podDisruptionBudget"] = map[string]interface{}{"unhealthyPodEvictionPolicy": "AlwaysAllow"}
		}, "one of minAvailable or maxUnavailable is required"},
		{"imagePullPolicy Sometimes", func(spec map[string]interface{}) {
			child(t, spec, "agent")["imagePullPolicy"] = "Sometimes"
		}, "spec.agent.imagePullPolicy"},
		{"secrets.manager uppercase", func(spec map[string]interface{}) {
			child(t, spec, "secrets")["manager"] = "Orders_Manager"
		}, "spec.secrets.manager"},
		{"secrets.user trailing dot", func(spec map[string]interface{}) {
			child(t, spec, "secrets")["user"] = "orders-users."
		}, "spec.secrets.user"},
		{"clusterName uppercase", func(spec map[string]interface{}) {
			child(t, spec, "discovery")["clusterName"] = "Orders-Aurora"
		}, "spec.discovery.clusterName"},
		{"clusterName double hyphen", func(spec map[string]interface{}) {
			child(t, spec, "discovery")["clusterName"] = "orders--aurora"
		}, "spec.discovery.clusterName"},
		{"clusterName trailing hyphen", func(spec map[string]interface{}) {
			child(t, spec, "discovery")["clusterName"] = "orders-"
		}, "spec.discovery.clusterName"},
		{"clusterName digit first", func(spec map[string]interface{}) {
			child(t, spec, "discovery")["clusterName"] = "1orders"
		}, "spec.discovery.clusterName"},
		{"clusterName 64 chars", func(spec map[string]interface{}) {
			child(t, spec, "discovery")["clusterName"] = "a" + strings.Repeat("b", 63)
		}, "spec.discovery.clusterName"},
		{"additionalReaders key 64 chars", func(spec map[string]interface{}) {
			child(t, spec, "pgbouncer")["additionalReaders"] = map[string]interface{}{strings.Repeat("a", 64): map[string]interface{}{}}
		}, "additionalReaders keys must be RFC 1123 labels"},
		{"sessionAffinityConfig without ClientIP", func(spec map[string]interface{}) {
			ensure(spec, "services", "writer")["sessionAffinityConfig"] = map[string]interface{}{
				"clientIP": map[string]interface{}{"timeoutSeconds": int64(600)},
			}
		}, "sessionAffinityConfig requires sessionAffinity ClientIP"},
		{"sessionAffinityConfig timeoutSeconds 0", func(spec map[string]interface{}) {
			writer := ensure(spec, "services", "writer")
			writer["sessionAffinity"] = "ClientIP"
			writer["sessionAffinityConfig"] = map[string]interface{}{
				"clientIP": map[string]interface{}{"timeoutSeconds": int64(0)},
			}
		}, "sessionAffinityConfig.clientIP.timeoutSeconds must be 1..86400"},
		{"sessionAffinityConfig timeoutSeconds 86401", func(spec map[string]interface{}) {
			writer := ensure(spec, "services", "writer")
			writer["sessionAffinity"] = "ClientIP"
			writer["sessionAffinityConfig"] = map[string]interface{}{
				"clientIP": map[string]interface{}{"timeoutSeconds": int64(86401)},
			}
		}, "sessionAffinityConfig.clientIP.timeoutSeconds must be 1..86400"},
		{"writer service sessionAffinity Sticky", func(spec map[string]interface{}) {
			ensure(spec, "services", "writer")["sessionAffinity"] = "Sticky"
		}, "spec.services.writer.sessionAffinity: Unsupported value"},
		{"writer service externalTrafficPolicy Zone", func(spec map[string]interface{}) {
			ensure(spec, "services", "writer")["externalTrafficPolicy"] = "Zone"
		}, "spec.services.writer.externalTrafficPolicy: Unsupported value"},
		{"reader service internalTrafficPolicy Zone", func(spec map[string]interface{}) {
			ensure(spec, "services", "reader")["internalTrafficPolicy"] = "Zone"
		}, "spec.services.reader.internalTrafficPolicy: Unsupported value"},
		{"writer service healthCheckNodePort 70000", func(spec map[string]interface{}) {
			ensure(spec, "services", "writer")["healthCheckNodePort"] = int64(70000)
		}, "spec.services.writer.healthCheckNodePort"},
	}
	// Duration 일곱은 단위 없는 값·잘못된 표기·0·음수를 저장 전에 거부한다.
	// switchResumeTimeout 음수는 selfResumeAfter 관계 규칙을 통과하므로 필드 규칙이 따로 막아야 한다.
	durations := []struct {
		path []string
		key  string
	}{
		{[]string{"agent"}, "selfResumeAfter"},
		{[]string{"agent"}, "podReclaimTimeout"},
		{[]string{"topologyPolicy"}, "unhealthyAfter"},
		{[]string{"topologyPolicy"}, "healthyAfter"},
		{[]string{"topologyPolicy"}, "missingAfter"},
		{[]string{"topologyPolicy", "bluegreen"}, "switchTimeout"},
		{[]string{"topologyPolicy", "bluegreen"}, "switchResumeTimeout"},
	}
	for _, d := range durations {
		for _, bad := range []string{"5", "5 minutes", "-1m", "0s"} {
			cases = append(cases, struct {
				name   string
				mutate func(spec map[string]interface{})
				want   string
			}{d.key + " " + bad, func(spec map[string]interface{}) {
				ensure(spec, d.path...)[d.key] = bad
			}, "spec." + strings.Join(append(append([]string{}, d.path...), d.key), ".") + ": Invalid value"})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obj := loadCRFile(t, exampleCRPath)
			tc.mutate(obj["spec"].(map[string]interface{}))
			structuraldefaulting.Default(obj, structural)
			errs := validateCR(t, internal, structural, obj)
			for _, e := range errs {
				if strings.Contains(e, tc.want) {
					return
				}
			}
			t.Errorf("%q 를 기대했지만 오류가 없다: %v", tc.want, errs)
		})
	}
}

// ephemeral volume 의 volumeClaimTemplate.metadata 에 적은 label·annotation 은 저장 전 pruning 뒤에도 남는다.
func TestCRDKeepsEphemeralVolumeClaimTemplateMetadata(t *testing.T) {
	_, structural := schemaOf(t, readCRD(t))

	obj := loadCR(t, minimalCR)
	child(t, child(t, obj, "spec"), "pgbouncer")["volumes"] = []interface{}{
		map[string]interface{}{
			"name": "scratch",
			"ephemeral": map[string]interface{}{
				"volumeClaimTemplate": map[string]interface{}{
					"metadata": map[string]interface{}{
						"labels":      map[string]interface{}{"team": "db"},
						"annotations": map[string]interface{}{"note": "scratch"},
					},
					"spec": map[string]interface{}{
						"accessModes": []interface{}{"ReadWriteOnce"},
						"resources":   map[string]interface{}{"requests": map[string]interface{}{"storage": "1Gi"}},
					},
				},
			},
		},
	}
	structuralpruning.Prune(obj, structural, true)

	// pruning 이 상위 맵에서 metadata 키를 통째로 지울 수 있으니 obj 를 다시 따라가 확인한다.
	vols := child(t, child(t, obj, "spec"), "pgbouncer")["volumes"].([]interface{})
	tmpl := vols[0].(map[string]interface{})["ephemeral"].(map[string]interface{})["volumeClaimTemplate"].(map[string]interface{})
	metadata, ok := tmpl["metadata"].(map[string]interface{})
	if !ok {
		t.Fatalf("volumeClaimTemplate.metadata 가 pruning 으로 지워졌다: %v", tmpl)
	}
	for _, key := range []string{"labels", "annotations"} {
		if _, ok := metadata[key]; !ok {
			t.Errorf("volumeClaimTemplate.metadata.%s 가 pruning 으로 지워졌다: %v", key, metadata)
		}
	}
}

// Go client 가 Duration 을 비워 둔 CR 을 만들어도 양수 CEL 에 걸리지 않고 CRD 기본값을 받는다.
// metav1.Duration 은 struct 라 omitempty 만으로는 "0s" 로 나간다.
func TestTypedCRWithUnsetDurationsIsDefaulted(t *testing.T) {
	internal, structural := schemaOf(t, readCRD(t))

	cr := PgBouncerAurora{}
	cr.APIVersion, cr.Kind = GroupVersion.String(), "PgBouncerAurora"
	cr.Name, cr.Namespace = "orders", "db"
	cr.Spec.Secrets.Manager = "orders-manager"
	cr.Spec.Discovery.ClusterName = "orders-aurora"
	cr.Spec.Discovery.EndpointDomain = "abc.ap-northeast-2.rds.amazonaws.com"
	cr.Spec.PgBouncer.Image = "ghcr.io/cloudnative-pg/pgbouncer:1.25.2"

	b, err := json.Marshal(&cr)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(b, &obj); err != nil {
		t.Fatal(err)
	}
	structuraldefaulting.Default(obj, structural)
	if errs := validateCR(t, internal, structural, obj); len(errs) > 0 {
		t.Fatalf("Duration 을 비운 Go CR 이 거부됐다:\n%s\n%s", strings.Join(errs, "\n"), b)
	}
	if got, _ := lookup(obj, "spec", "agent", "podReclaimTimeout"); got != "5m" {
		t.Errorf("podReclaimTimeout = %#v, want 5m (CRD 기본값)", got)
	}
}

// 진행 중 transition 은 종류에 맞는 payload 하나만 갖는다. 끝난 기록은 보지 않는다.
func TestCRDTransitionPayloadMatchesKind(t *testing.T) {
	internal, structural := schemaOf(t, readCRD(t))
	const ts = "2026-12-14T00:00:00Z"
	writer := map[string]interface{}{"newWriter": "orders-1"}
	blueGreen := map[string]interface{}{"deploymentIdentifier": "bgd-1", "oneShot": false}
	transition := func(kind string, ended bool, payload map[string]interface{}) map[string]interface{} {
		t := map[string]interface{}{"since": ts, "openedAt": ts, "payload": payload}
		if kind != "" {
			t["transition"] = kind
		}
		if ended {
			t["endedAt"] = ts
		}
		return t
	}
	cases := []struct {
		name string
		tr   map[string]interface{}
		ok   bool
	}{
		{"active WriterChange + writer", transition("WriterChange", false, map[string]interface{}{"writer": writer}), true},
		{"active BlueGreen + blueGreen", transition("BlueGreen", false, map[string]interface{}{"blueGreen": blueGreen}), true},
		{"ended without payload", transition("WriterChange", true, map[string]interface{}{}), true},
		{"active WriterChange without payload", transition("WriterChange", false, map[string]interface{}{}), false},
		{"active WriterChange + blueGreen", transition("WriterChange", false, map[string]interface{}{"blueGreen": blueGreen}), false},
		{"active BlueGreen + writer", transition("BlueGreen", false, map[string]interface{}{"writer": writer}), false},
		{"active BlueGreen + both", transition("BlueGreen", false, map[string]interface{}{"writer": writer, "blueGreen": blueGreen}), false},
		{"active without kind", transition("", false, map[string]interface{}{"writer": writer}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obj := loadCR(t, minimalCR)
			obj["status"] = map[string]interface{}{"transition": tc.tr}
			structuraldefaulting.Default(obj, structural)
			var hit bool
			errs := validateCR(t, internal, structural, obj)
			for _, e := range errs {
				hit = hit || strings.Contains(e, "an active transition needs exactly the payload of its kind")
			}
			if tc.ok && len(errs) > 0 {
				t.Errorf("통과해야 하는데 거부됐다: %v", errs)
			}
			if !tc.ok && !hit {
				t.Errorf("종류↔payload 규칙으로 거부되지 않았다: %v", errs)
			}
		})
	}
}

func readCRD(t *testing.T) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("CRD 읽기: %v", err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("CRD 해석: %v", err)
	}
	return &crd
}

func schemaOf(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) (*apiextensions.JSONSchemaProps, *schema.Structural) {
	t.Helper()
	if len(crd.Spec.Versions) != 1 {
		t.Fatalf("버전이 %d개다. want 1", len(crd.Spec.Versions))
	}
	v := crd.Spec.Versions[0]
	if v.Schema == nil || v.Schema.OpenAPIV3Schema == nil {
		t.Fatal("CRD 에 openAPIV3Schema 가 없다")
	}
	var internal apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(v.Schema.OpenAPIV3Schema, &internal, nil); err != nil {
		t.Fatalf("schema 변환: %v", err)
	}
	structural, err := schema.NewStructural(&internal)
	if err != nil {
		t.Fatalf("structural schema: %v", err)
	}
	return &internal, structural
}

func loadCR(t *testing.T, doc string) map[string]interface{} {
	t.Helper()
	var obj map[string]interface{}
	if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
		t.Fatalf("CR 해석: %v", err)
	}
	return obj
}

func loadCRFile(t *testing.T, path string) map[string]interface{} {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("CR 읽기: %v", err)
	}
	return loadCR(t, string(raw))
}

func validateCR(t *testing.T, internal *apiextensions.JSONSchemaProps, structural *schema.Structural, obj map[string]interface{}) []string {
	t.Helper()
	var out []string
	validator, _, err := apiservervalidation.NewSchemaValidator(internal)
	if err != nil {
		t.Fatalf("schema validator: %v", err)
	}
	for _, e := range apiservervalidation.ValidateCustomResource(field.NewPath(""), obj, validator) {
		out = append(out, e.Error())
	}
	if v := cel.NewValidator(structural, true, celconfig.PerCallLimit); v != nil {
		errs, _ := v.Validate(context.Background(), field.NewPath(""), structural, obj, nil, celconfig.PerCallLimit)
		for _, e := range errs {
			out = append(out, e.Error())
		}
	}
	return out
}

func lookup(obj map[string]interface{}, path ...string) (interface{}, bool) {
	var cur interface{} = obj
	for _, key := range path {
		m, ok := cur.(map[string]interface{})
		if !ok {
			return nil, false
		}
		cur, ok = m[key]
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

// ensure 는 path 의 객체를 돌려주고, 없으면 만든다.
func ensure(obj map[string]interface{}, path ...string) map[string]interface{} {
	cur := obj
	for _, key := range path {
		next, ok := cur[key].(map[string]interface{})
		if !ok {
			next = map[string]interface{}{}
			cur[key] = next
		}
		cur = next
	}
	return cur
}

func child(t *testing.T, obj map[string]interface{}, key string) map[string]interface{} {
	t.Helper()
	v, ok := obj[key].(map[string]interface{})
	if !ok {
		t.Fatalf("%q 는 객체가 아니다: %#v", key, obj[key])
	}
	return v
}

// defaultPaths 는 schema 아래에 default 가 있는 경로를 모은다.
func defaultPaths(s *apiextensions.JSONSchemaProps, prefix string) []string {
	var out []string
	if s.Default != nil {
		out = append(out, prefix)
	}
	for name, p := range s.Properties {
		out = append(out, defaultPaths(&p, prefix+"."+name)...)
	}
	if s.Items != nil && s.Items.Schema != nil {
		out = append(out, defaultPaths(s.Items.Schema, prefix+"[]")...)
	}
	if s.AdditionalProperties != nil && s.AdditionalProperties.Schema != nil {
		out = append(out, defaultPaths(s.AdditionalProperties.Schema, prefix+"{}")...)
	}
	return out
}
