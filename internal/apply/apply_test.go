// §5.12 · internal/apply · 완료 기준: 병합·거부, 결정적 렌더, 게시 generation 표, 조건부 status 커밋, 고정 순서 효과와 첫 실패 정지
package apply

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// sampleCR 은 1차 예시에 가까운 최소 CR 이다. CRD 기본값은 API server 가 채우므로 여기서는 필요한 것만 직접 둔다.
func sampleCR() *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "abc", Namespace: "db", UID: "cr-uid-1", ResourceVersion: "1", Generation: 3},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Secrets:   v1alpha1.SecretsSpec{Manager: "abc-manager"},
			Discovery: v1alpha1.DiscoverySpec{ClusterName: "abc", EndpointDomain: "abc.cluster-xyz.ap-northeast-2.rds.amazonaws.com", Port: 5432, SSLMode: "verify-full"},
			Agent:     v1alpha1.AgentSpec{LogFormat: "json", SelfResumeAfter: metav1.Duration{Duration: time.Minute}},
			PgBouncer: v1alpha1.PgBouncerSpec{
				Image: "pgbouncer:1.23",
				Config: v1alpha1.PgBouncerConfigSpec{
					PgBouncer: map[string]string{"pool_mode": "transaction", "max_client_conn": "1000", "unix_socket_dir": "/run/pgb"},
					Databases: map[string]map[string]string{"*": {}},
				},
				Reader: v1alpha1.RoleOverrideSpec{
					Replicas: ptr.To[int32](3),
					Config:   v1alpha1.PgBouncerConfigSpec{PgBouncer: map[string]string{"max_client_conn": "4000"}},
				},
			},
		},
	}
}

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, appsv1.AddToScheme, policyv1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func mergedOK(t *testing.T, cr *v1alpha1.PgBouncerAurora) RenderInput {
	t.Helper()
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatalf("거부가 없어야 한다: %v", rejects)
	}
	return in
}

// ─── Merge ───────────────────────────────────────────────────────────────────

func TestMergeAppliesRoleOverridePerKeyAndKeepsCommonForWriter(t *testing.T) {
	in := mergedOK(t, sampleCR())
	w, r := in.Roles[control.RoleWriter], in.Roles[control.RoleReader]
	if w.Config.Settings["max_client_conn"] != "1000" || r.Config.Settings["max_client_conn"] != "4000" {
		t.Fatalf("역할 override 는 key 단위: writer=%v reader=%v", w.Config.Settings, r.Config.Settings)
	}
	if r.Config.Settings["pool_mode"] != "transaction" {
		t.Fatalf("override 에 없는 key 는 공통값을 유지한다: %v", r.Config.Settings)
	}
	if w.SocketDir != "/run/pgb" || r.SocketDir != "/run/pgb" || w.ListenPort != 6432 || w.SocketMode != "0777" {
		t.Fatalf("RuntimeSettings 는 정규화 결과에서 온다: writer=%+v reader=%+v", w, r)
	}
	if w.Workload.Replicas != nil || *r.Workload.Replicas != 3 {
		t.Fatalf("workload override 는 역할에만: writer=%v reader=%v", w.Workload.Replicas, r.Workload.Replicas)
	}
	if in.CR == nil || in.CR.UID != "cr-uid-1" || in.ContractVersion != contract.Version {
		t.Fatalf("RenderInput 은 CR 사본과 현행 Contract 를 갖는다: %+v", in)
	}
}

func TestMergeCollectsRejectsSortedByPath(t *testing.T) {
	cr := sampleCR()
	cr.Spec.PgBouncer.DeploymentMetadata = v1alpha1.TemplateMetadataSpec{Labels: map[string]string{LabelCR: "x"}}
	cr.Spec.PgBouncer.Volumes = []corev1.Volume{{Name: contract.VolumeConfig}, {Name: "data"}}
	cr.Spec.PgBouncer.VolumeMounts = []corev1.VolumeMount{{Name: "data", MountPath: contract.ConfigDir + "/sub"}, {Name: "ghost", MountPath: "/x"}}
	cr.Spec.PgBouncer.Sidecars = []corev1.Container{{Name: contract.ContainerAgent}}
	cr.Spec.PgBouncer.Writer.Config = v1alpha1.PgBouncerConfigSpec{PgBouncer: map[string]string{"listen_port": "7000"}}
	cr.Spec.PgBouncer.Config.PgBouncer["auth_file"] = "/tmp/x"
	cr.Spec.Services.Reader = v1alpha1.ServiceSpec{NodePort: ptr.To[int32](30000), Labels: map[string]string{LabelRole: "no"}}
	cr.Spec.PgBouncer.Reader.PodDisruptionBudget = &v1alpha1.PodDisruptionBudgetSpec{MinAvailable: ptr.To(intstr.FromInt32(1)), MaxUnavailable: ptr.To(intstr.FromInt32(1))}

	_, rejects := Merge(cr)
	want := []string{
		"spec.pgbouncer.config: ", // auth_file operator 소유
		"spec.pgbouncer.reader.containers.agent: reserved container name",
		"spec.pgbouncer.reader.deploymentMetadata.labels." + LabelCR + ": operator-owned label",
		"spec.pgbouncer.reader.podDisruptionBudget: minAvailable and maxUnavailable are mutually exclusive",
		"spec.pgbouncer.reader.volumeMounts.data: overlaps operator-owned path " + contract.ConfigDir,
		"spec.pgbouncer.reader.volumeMounts.ghost: mounts undefined volume",
		"spec.pgbouncer.reader.volumes." + contract.VolumeConfig + ": reserved volume name",
		"spec.pgbouncer.writer.config: ", // listen_port 는 공통 전용
		"spec.services.reader.labels." + LabelRole + ": operator-owned label",
		"spec.services.reader.nodePort: requires type NodePort or LoadBalancer",
	}
	for _, w := range want {
		found := false
		for _, r := range rejects {
			if strings.HasPrefix(r, w) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("거부 목록에 %q 가 없다:\n%s", w, strings.Join(rejects, "\n"))
		}
	}
	for i := 1; i < len(rejects); i++ {
		if rejects[i-1] > rejects[i] {
			t.Fatalf("거부 목록은 경로로 정렬돼야 한다: %q > %q", rejects[i-1], rejects[i])
		}
	}
	if !strings.Contains(Describe(rejects), "rejects") {
		t.Fatalf("Describe 는 개수를 말한다: %q", Describe(rejects))
	}
}

func TestSpecFactsCarriesOnlyDecisionInputs(t *testing.T) {
	cr := sampleCR()
	cr.Spec.PgBouncer.Config.PgBouncer["server_tls_sslmode"] = "require"
	cr.Spec.TopologyPolicy.BlueGreen = v1alpha1.BlueGreenSpec{SwitchTimeout: metav1.Duration{Duration: 2 * time.Minute}, DropBlueConnections: ptr.To(false)}
	o := SpecFacts(mergedOK(t, cr))
	if o.Port != 5432 || o.ClusterName != "abc" || o.UserServerTLSMode != "require" || !o.BlueGreenEnabled || o.DropBlueConnections || !o.SuspendBlueWriteConnections || o.SwitchTimeout != 2*time.Minute || o.PodReclaimTimeout != 5*time.Minute {
		t.Fatalf("SpecFacts: %+v", o)
	}
}

// ─── 렌더 ────────────────────────────────────────────────────────────────────

func TestDeploymentRenderIsDeterministicAndUsesRuntimeSettings(t *testing.T) {
	in := mergedOK(t, sampleCR())
	a, b := Deployment(in, control.RoleReader, "agent:v1"), Deployment(in, control.RoleReader, "agent:v1")
	if !deploymentEqual(a, b) || a.Spec.Template.Annotations[AnnotationAgentHash] != b.Spec.Template.Annotations[AnnotationAgentHash] {
		t.Fatal("같은 입력은 같은 Deployment 여야 한다")
	}
	ps := a.Spec.Template.Spec
	if ps.ServiceAccountName != contract.AgentServiceAccount || *a.Spec.Replicas != 3 || a.Name != "abc-reader" {
		t.Fatalf("기본 골격: sa=%s replicas=%d name=%s", ps.ServiceAccountName, *a.Spec.Replicas, a.Name)
	}
	if ps.InitContainers[0].Name != contract.ContainerAgentInit || ps.InitContainers[0].Args[0] != "--init" || ps.Containers[1].Name != contract.ContainerAgent || len(ps.Containers[1].Args) != 0 {
		t.Fatalf("Agent 는 init(--init)+sidecar(flag 없음): %+v", ps)
	}
	if ps.Containers[0].Ports[0].ContainerPort != 6432 || ps.Containers[0].ReadinessProbe.TCPSocket.Port.IntValue() != 6432 {
		t.Fatalf("listen_port 가 container port·probe 로: %+v", ps.Containers[0])
	}
	socket := ""
	for _, m := range ps.Containers[0].VolumeMounts {
		if m.Name == contract.VolumeSocket {
			socket = m.MountPath
		}
	}
	if socket != "/run/pgb" {
		t.Fatalf("socket mount 는 정규화된 unix_socket_dir: %q", socket)
	}
	for _, v := range ps.Volumes {
		if v.Name == contract.VolumeUserSecret && (v.Secret == nil || v.Secret.Optional == nil || !*v.Secret.Optional) {
			t.Fatalf("user Secret volume 은 optional: %+v", v)
		}
	}
	env := map[string]string{}
	for _, e := range ps.Containers[1].Env {
		env[e.Name] = e.Value
	}
	if env[contract.EnvRole] != "reader" || env[contract.EnvConfigMap] != contract.ConfigMapName("abc", contract.RoleReader) || env[contract.EnvSelfResumeAfter] != "1m0s" {
		t.Fatalf("Agent env: %v", env)
	}
	if !ownedBy([]metav1.OwnerReference{OwnerRef(in.CR)}, in.CR.UID) {
		t.Fatal("OwnerRef 는 CR UID 를 가리킨다")
	}
	// image 가 바뀌면 hash 가 바뀐다(Pod 재시작 근거).
	if c := Deployment(in, control.RoleReader, "agent:v2"); c.Spec.Template.Annotations[AnnotationAgentHash] == a.Spec.Template.Annotations[AnnotationAgentHash] {
		t.Fatal("Agent image 가 바뀌면 hash 도 바뀐다")
	}
}

func TestServiceAndPDBRender(t *testing.T) {
	cr := sampleCR()
	cr.Spec.Services.Writer = v1alpha1.ServiceSpec{Type: corev1.ServiceTypeNodePort, Port: 5432, NodePort: ptr.To[int32](31000), Labels: map[string]string{"team": "db"}}
	cr.Spec.PgBouncer.Writer.PodDisruptionBudget = &v1alpha1.PodDisruptionBudgetSpec{MinAvailable: ptr.To(intstr.FromInt32(1))}
	in := mergedOK(t, cr)
	s := Service(in, control.RoleWriter)
	if s.Spec.Type != corev1.ServiceTypeNodePort || s.Spec.Ports[0].Port != 5432 || s.Spec.Ports[0].TargetPort.IntValue() != 6432 || s.Spec.Ports[0].NodePort != 31000 {
		t.Fatalf("Service: %+v", s.Spec)
	}
	if s.Labels["team"] != "db" || s.Labels[LabelRole] != "writer" || s.Spec.Selector[LabelRole] != "writer" {
		t.Fatalf("사용자 label 은 남고 selector·역할 label 은 operator 소유: %+v", s.ObjectMeta)
	}
	if p := PDB(in, control.RoleWriter); p == nil || p.Spec.MinAvailable.IntValue() != 1 || p.Spec.Selector.MatchLabels[LabelCR] != "abc" {
		t.Fatalf("PDB: %+v", p)
	}
	if PDB(in, control.RoleReader) != nil {
		t.Fatal("설정 없는 역할은 PDB 가 없다")
	}
}

// ─── Desired / PlanPublish ───────────────────────────────────────────────────

func pub(gen int64, hosts ...string) control.Publication {
	return control.Publication{ContractVersion: contract.Version, Generation: gen, Hosts: hosts, Port: 5432, Mode: control.ModeReload}
}

func encode(t *testing.T, d contract.Desired) []byte {
	t.Helper()
	b, err := contract.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDesiredCarriesMergedSettingsAndTLSOverride(t *testing.T) {
	in := mergedOK(t, sampleCR())
	p := pub(0, "10.0.0.1")
	p.ServerTLSMode = "require"
	d, err := Desired(in, control.RoleReader, p, 7)
	if err != nil {
		t.Fatal(err)
	}
	if d.Role != contract.RoleReader || d.DesiredGeneration != 7 || d.BackendHosts[0] != "10.0.0.1" || d.BackendPort != 5432 || d.ApplyMode != contract.ApplyReload {
		t.Fatalf("Desired 골격: %+v", d)
	}
	if d.Settings["max_client_conn"] != "4000" || d.Settings["server_tls_sslmode"] != "require" || d.Settings["auth_file"] != "" {
		t.Fatalf("역할 설정 + Publication TLS, operator 고정값은 없다: %v", d.Settings)
	}
	if _, ok := d.Databases["*"]; !ok {
		t.Fatalf("[databases] 가 옮겨진다: %v", d.Databases)
	}
	if _, err := Desired(in, control.Role("other"), p, 1); err == nil {
		t.Fatal("없는 역할은 error")
	}
}

func TestPlanPublishGenerationTable(t *testing.T) {
	in := mergedOK(t, sampleCR())
	cur, _ := Desired(in, control.RoleWriter, pub(0, "10.0.0.1"), 4)
	curBytes := encode(t, cur)
	cases := []struct {
		name    string
		pub     control.Publication
		current []byte
		write   bool
		gen     int64
		err     error
	}{
		{"현재 없음, gen 0 → 1", pub(0, "10.0.0.1"), nil, true, 1, nil},
		{"현재 없음, gen 지정", pub(9, "10.0.0.1"), nil, true, 9, nil},
		{"내용 같음 → 안 쓴다", pub(0, "10.0.0.1"), curBytes, false, 4, nil},
		{"내용 같음, 같은 gen → 안 쓴다", pub(4, "10.0.0.1"), curBytes, false, 4, nil},
		{"내용 다름, gen 0 → 현재+1", pub(0, "10.0.0.2"), curBytes, true, 5, nil},
		{"내용 다름, gen > 현재 → gen", pub(6, "10.0.0.2"), curBytes, true, 6, nil},
		{"내용 다름, gen <= 현재 → 충돌", pub(4, "10.0.0.2"), curBytes, false, 0, ErrGenerationConflict},
		{"깨진 현재 → 새로 쓴다", pub(0, "10.0.0.1"), []byte("{not json"), true, 1, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			write, d, err := PlanPublish(in, control.RoleWriter, c.pub, c.current)
			if !errors.Is(err, c.err) {
				t.Fatalf("err=%v want %v", err, c.err)
			}
			if err == nil && (write != c.write || d.DesiredGeneration != c.gen) {
				t.Fatalf("write=%v gen=%d want write=%v gen=%d", write, d.DesiredGeneration, c.write, c.gen)
			}
		})
	}
}

// ─── Executor ────────────────────────────────────────────────────────────────

type recorder struct {
	calls []string
	fail  map[string]error // "verb kind/name" → error
}

func (r *recorder) key(verb string, obj client.Object) string {
	return verb + " " + obj.GetObjectKind().GroupVersionKind().Kind + "/" + obj.GetName()
}

func (r *recorder) funcs(s *runtime.Scheme) interceptor.Funcs {
	kindOf := func(obj client.Object) string {
		gvks, _, _ := s.ObjectKinds(obj)
		if len(gvks) == 0 {
			return "?"
		}
		return gvks[0].Kind
	}
	hook := func(verb string, obj client.Object) error {
		k := verb + " " + kindOf(obj) + "/" + obj.GetName()
		r.calls = append(r.calls, k)
		return r.fail[k]
	}
	return interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := hook("create", obj); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := hook("update", obj); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := hook("delete", obj); err != nil {
				return err
			}
			return c.Delete(ctx, obj, opts...)
		},
	}
}

func newExecutor(t *testing.T, rec *recorder, objs ...client.Object) (Executor, client.Client) {
	t.Helper()
	s := scheme(t)
	b := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(objs...)
	if rec != nil {
		b = b.WithInterceptorFuncs(rec.funcs(s))
	}
	c := b.Build()
	return Executor{Client: c, Clock: fixedClock{t0}}, c
}

func TestCommitStatusIsConditionalOnResourceVersionAndUID(t *testing.T) {
	cr := sampleCR()
	e, c := newExecutor(t, nil, cr)
	ctx := context.Background()
	snap := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cr), snap); err != nil {
		t.Fatal(err)
	}
	status := v1alpha1.PgBouncerAuroraStatus{Report: &v1alpha1.ReportStatus{Writer: "w-1"}}
	if err := e.CommitStatus(ctx, snap, status); err != nil {
		t.Fatalf("첫 커밋: %v", err)
	}
	got := &v1alpha1.PgBouncerAurora{}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cr), got)
	if got.Status.Report == nil || got.Status.Report.Writer != "w-1" || got.Status.ObservedGeneration != 3 {
		t.Fatalf("status 통째 쓰기 + observedGeneration: %+v", got.Status)
	}
	// 같은 스냅샷(옛 resourceVersion)으로 다시 쓰면 충돌 → ErrStale, 외부 효과 없음.
	if err := e.CommitStatus(ctx, snap, status); !errors.Is(err, ErrStale) {
		t.Fatalf("옛 resourceVersion 은 ErrStale: %v", err)
	}
	// 삭제된 CR 도 ErrStale.
	fresh := &v1alpha1.PgBouncerAurora{}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cr), fresh)
	if err := c.Delete(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	if err := e.CommitStatus(ctx, fresh, status); !errors.Is(err, ErrStale) {
		t.Fatalf("없는 CR 은 ErrStale: %v", err)
	}
}

func TestEffectsRunInFixedOrderAndStopAtFirstFailure(t *testing.T) {
	in := mergedOK(t, sampleCR())
	rec := &recorder{fail: map[string]error{"create Service/abc-writer": apierrors.NewInternalError(errors.New("boom"))}}
	e, c := newExecutor(t, rec, in.CR)
	ctx := context.Background()
	d := control.Decision{
		Workload:   true,
		AgentImage: map[control.Role]string{control.RoleWriter: "agent:v1", control.RoleReader: "agent:v1"},
		Publish:    map[control.Role]control.Publication{control.RoleWriter: pub(0, "10.0.0.1")},
	}
	cms, err := e.Precheck(ctx, in.CR)
	if err != nil || cms[control.RoleWriter] != nil {
		t.Fatalf("precheck: %v %v", err, cms)
	}
	err = e.Effects(ctx, in, d, cms, nil)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("첫 실패의 error 를 그대로 돌려준다: %v", err)
	}
	want := []string{"create Deployment/abc-writer", "create Service/abc-writer"}
	if strings.Join(rec.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("writer Deployment 뒤 Service 에서 멈춘다. 그 뒤(reader, Desired)는 실행하지 않는다:\n%v", rec.calls)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "db", Name: contract.ConfigMapName("abc", contract.RoleWriter)}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("Desired 는 쓰지 않았어야 한다: %v", err)
	}
	// 성공한 앞부분(writer Deployment)은 남는다. rollback 없음.
	dp := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "db", Name: "abc-writer"}, dp); err != nil {
		t.Fatalf("성공한 Deployment 는 남는다: %v", err)
	}

	// 다음 tick: 실패 제거 → 나머지가 실제 상태에서 수렴한다. Deployment 는 같아서 update 없음.
	rec.fail = nil
	rec.calls = nil
	cms, _ = e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, d, cms, nil); err != nil {
		t.Fatal(err)
	}
	want = []string{"create Service/abc-writer", "create Deployment/abc-reader", "create Service/abc-reader", "create ConfigMap/" + contract.ConfigMapName("abc", contract.RoleWriter)}
	if strings.Join(rec.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("순서: workload(writer→reader) → Desired. 같은 Deployment 는 다시 쓰지 않는다:\n%v", rec.calls)
	}
	cm := &corev1.ConfigMap{}
	_ = c.Get(ctx, types.NamespacedName{Namespace: "db", Name: contract.ConfigMapName("abc", contract.RoleWriter)}, cm)
	key := contract.CurrentKey
	if !ownedBy(cm.OwnerReferences, in.CR.UID) || cm.Annotations[PublishedAtAnnotation(key)] != t0.Format(time.RFC3339Nano) || cm.Annotations[SHAAnnotation(key)] != SHA([]byte(cm.Data[key])) {
		t.Fatalf("ConfigMap 은 CR 소유, 게시 시각·SHA annotation: %+v", cm.ObjectMeta)
	}
	got, err := contract.Decode([]byte(cm.Data[key]))
	if err != nil || got.DesiredGeneration != 1 || got.BackendHosts[0] != "10.0.0.1" {
		t.Fatalf("첫 게시는 generation 1: %+v %v", got, err)
	}

	// 세 번째 tick: 같은 내용 → ConfigMap 을 다시 쓰지 않는다.
	rec.calls = nil
	cms, _ = e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, control.Decision{Publish: d.Publish}, cms, nil); err != nil {
		t.Fatal(err)
	}
	if len(rec.calls) != 0 {
		t.Fatalf("같은 내용은 쓰지 않는다: %v", rec.calls)
	}
	// 내용이 바뀌면 generation+1 로 update, 다른 key 는 보존.
	cm.Data["desired.v0.json"] = "old"
	if err := c.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	cms, _ = e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, control.Decision{Publish: map[control.Role]control.Publication{control.RoleWriter: pub(0, "10.0.0.2")}}, cms, nil); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cm), cm)
	got, _ = contract.Decode([]byte(cm.Data[key]))
	if got.DesiredGeneration != 2 || got.BackendHosts[0] != "10.0.0.2" || cm.Data["desired.v0.json"] != "old" {
		t.Fatalf("다른 내용은 현재+1, 다른 key 보존: %+v data=%v", got, cm.Data)
	}
}

func TestEffectsRefusesForeignConfigMapAndNeedsAgentImage(t *testing.T) {
	in := mergedOK(t, sampleCR())
	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: contract.ConfigMapName("abc", contract.RoleWriter), Namespace: "db"}, Data: map[string]string{"x": "y"}}
	e, _ := newExecutor(t, nil, in.CR, foreign)
	ctx := context.Background()
	cms, _ := e.Precheck(ctx, in.CR)
	err := e.Effects(ctx, in, control.Decision{Publish: map[control.Role]control.Publication{control.RoleWriter: pub(0, "10.0.0.1")}}, cms, nil)
	if err == nil || !strings.Contains(err.Error(), "not owned") {
		t.Fatalf("남의 ConfigMap 은 덮지 않는다: %v", err)
	}
	// Deployment 가 없고 image 허가도 없으면 workload 를 만들 수 없다.
	err = e.Effects(ctx, in, control.Decision{Workload: true}, cms, nil)
	if err == nil || !strings.Contains(err.Error(), "no agent image") {
		t.Fatalf("image 없이 workload 없음: %v", err)
	}
}

func TestCutoverAddsKeyWithoutOverwriteThenRemovesOldKeys(t *testing.T) {
	in := mergedOK(t, sampleCR())
	oldKey := "desired.v0.json"
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: contract.ConfigMapName("abc", contract.RoleReader), Namespace: "db", OwnerReferences: []metav1.OwnerReference{OwnerRef(in.CR)},
		Annotations: map[string]string{PublishedAtAnnotation(oldKey): "x", SHAAnnotation(oldKey): "y"}}, Data: map[string]string{oldKey: "old"}}
	e, c := newExecutor(t, nil, in.CR, cm)
	ctx := context.Background()
	fixed, err := CutoverBytes(in, map[control.Role]control.Publication{control.RoleReader: pub(0, "10.0.0.5")})
	if err != nil {
		t.Fatal(err)
	}
	d := control.Decision{Cutover: map[control.Role]control.CutoverAction{control.RoleReader: {AddCurrentKey: true}}}
	cms, _ := e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, d, cms, fixed); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cm), cm)
	got, err := contract.Decode([]byte(cm.Data[contract.CurrentKey]))
	if err != nil || got.DesiredGeneration != 1 || cm.Data[oldKey] != "old" {
		t.Fatalf("cutover 는 새 key 를 desiredGeneration=1 로 더하고 옛 key 를 보존: %v %v", cm.Data, err)
	}
	// 이미 있으면 건드리지 않는다(다음 tick 의 같은 AddCurrentKey).
	cm.Data[contract.CurrentKey] = "keep"
	_ = c.Update(ctx, cm)
	cms, _ = e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, d, cms, fixed); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cm), cm)
	if cm.Data[contract.CurrentKey] != "keep" {
		t.Fatal("cutover 추가는 있는 key 를 덮지 않는다")
	}
	// RemoveOldKeys: 옛 key 와 그 annotation 만 지운다. 객체는 남는다.
	d = control.Decision{Cutover: map[control.Role]control.CutoverAction{control.RoleReader: {RemoveOldKeys: true}}}
	cms, _ = e.Precheck(ctx, in.CR)
	if err := e.Effects(ctx, in, d, cms, nil); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(ctx, client.ObjectKeyFromObject(cm), cm)
	if _, ok := cm.Data[oldKey]; ok || cm.Data[contract.CurrentKey] != "keep" || cm.Annotations[PublishedAtAnnotation(oldKey)] != "" {
		t.Fatalf("옛 key·annotation 제거, 현행 key 유지: %v %v", cm.Data, cm.Annotations)
	}
	// 고정 바이트 없이 AddCurrentKey 는 error.
	d = control.Decision{Cutover: map[control.Role]control.CutoverAction{control.RoleReader: {AddCurrentKey: true}}}
	if err := e.Effects(ctx, in, d, cms, nil); err == nil {
		t.Fatal("cutover Desired 없이 key 추가 불가")
	}
}

func TestPatchAgentImageTouchesOnlyAgentContainers(t *testing.T) {
	in := mergedOK(t, sampleCR())
	dp := Deployment(in, control.RoleWriter, "agent:v1")
	dp.OwnerReferences = []metav1.OwnerReference{OwnerRef(in.CR)}
	dp.Spec.Template.Spec.Containers = append(dp.Spec.Template.Spec.Containers, corev1.Container{Name: "metrics", Image: "exporter:1"})
	hashBefore := dp.Spec.Template.Annotations[AnnotationAgentHash]
	rec := &recorder{}
	e, c := newExecutor(t, rec, in.CR, dp)
	ctx := context.Background()
	d := control.Decision{AgentImage: map[control.Role]string{control.RoleWriter: "agent:v2"}}
	if err := e.Effects(ctx, in, d, map[control.Role]*corev1.ConfigMap{}, nil); err != nil {
		t.Fatal(err)
	}
	got := &appsv1.Deployment{}
	_ = c.Get(ctx, client.ObjectKeyFromObject(dp), got)
	ps := got.Spec.Template.Spec
	if ps.InitContainers[0].Image != "agent:v2" || ps.Containers[1].Image != "agent:v2" || ps.Containers[0].Image != "pgbouncer:1.23" || ps.Containers[2].Image != "exporter:1" {
		t.Fatalf("Agent 두 container 만 바뀐다: %+v", ps)
	}
	if got.Spec.Template.Annotations[AnnotationAgentHash] == hashBefore {
		t.Fatal("image patch 는 hash 를 갱신한다")
	}
	// 같은 image 면 update 없음.
	rec.calls = nil
	if err := e.Effects(ctx, in, d, map[control.Role]*corev1.ConfigMap{}, nil); err != nil || len(rec.calls) != 0 {
		t.Fatalf("같은 image 는 쓰지 않는다: %v %v", err, rec.calls)
	}
}

func TestWorkloadConvergencePreservesAgentImageWithoutApproval(t *testing.T) {
	in := mergedOK(t, sampleCR())
	dp := Deployment(in, control.RoleWriter, "agent:v1")
	dp.OwnerReferences = []metav1.OwnerReference{OwnerRef(in.CR)}
	dp.Spec.Replicas = ptr.To[int32](5) // 밖에서 바뀐 값 → 수렴 대상
	rd := Deployment(in, control.RoleReader, "agent:v1")
	rd.OwnerReferences = dp.OwnerReferences
	e, c := newExecutor(t, nil, in.CR, dp, rd)
	ctx := context.Background()
	if err := e.Effects(ctx, in, control.Decision{Workload: true}, map[control.Role]*corev1.ConfigMap{}, nil); err != nil {
		t.Fatal(err)
	}
	got := &appsv1.Deployment{}
	_ = c.Get(ctx, client.ObjectKeyFromObject(dp), got)
	if *got.Spec.Replicas != 1 || got.Spec.Template.Spec.Containers[1].Image != "agent:v1" {
		t.Fatalf("replicas 는 spec 으로 수렴, Agent image 는 허가 없이는 보존: replicas=%d image=%s", *got.Spec.Replicas, got.Spec.Template.Spec.Containers[1].Image)
	}
}

func TestReclaimDeletesOnlyMatchingUID(t *testing.T) {
	in := mergedOK(t, sampleCR())
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "abc-reader-1", Namespace: "db", UID: "pod-uid-1"}}
	rec := &recorder{}
	e, c := newExecutor(t, rec, in.CR, pod)
	ctx := context.Background()
	d := control.Decision{Reclaim: []control.PodRef{{Name: "abc-reader-1", UID: "stale-uid"}, {Name: "gone", UID: "x"}}}
	if err := e.Effects(ctx, in, d, map[control.Role]*corev1.ConfigMap{}, nil); err != nil {
		t.Fatal(err)
	}
	if len(rec.calls) != 0 {
		t.Fatalf("UID 가 다르거나 없는 Pod 는 지우지 않는다: %v", rec.calls)
	}
	d.Reclaim = []control.PodRef{{Name: "abc-reader-1", UID: "pod-uid-1"}}
	if err := e.Effects(ctx, in, d, map[control.Role]*corev1.ConfigMap{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("UID 가 같으면 지운다: %v", err)
	}
}
