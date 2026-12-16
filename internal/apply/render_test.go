package apply

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

func pdbSpec(v intstr.IntOrString) v1alpha1.PodDisruptionBudgetSpec {
	return v1alpha1.PodDisruptionBudgetSpec{MaxUnavailable: &v}
}

func TestDeploymentRender(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.Secrets.User = ""
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	d := Deployment(in, writerG, "agent:v1")
	ps := d.Spec.Template.Spec
	if d.Name != cr.Name+"-writer" || ps.InitContainers[0].Name != contract.ContainerAgentInit ||
		ps.Containers[0].Name != contract.ContainerPgBouncer || ps.Containers[1].Name != contract.ContainerAgent {
		t.Fatalf("names/order: %s %v", d.Name, ps)
	}
	initC, side := ps.InitContainers[0], ps.Containers[1]
	if strings.Join(initC.Args, " ") != "--init" || len(side.Args) != 0 || initC.Image != "agent:v1" || side.Image != "agent:v1" {
		t.Fatalf("agent containers: %+v / %+v", initC, side)
	}
	if len(initC.Env) != 7 || len(initC.VolumeMounts) != 4 || len(ps.Volumes) != 4 {
		t.Fatalf("env=%d mounts=%d volumes=%d (user secret empty)", len(initC.Env), len(initC.VolumeMounts), len(ps.Volumes))
	}
	if !ps.Containers[0].VolumeMounts[0].ReadOnly || initC.VolumeMounts[0].ReadOnly {
		t.Fatal("config volume: pgbouncer read-only, agent writable")
	}
	rp := ps.Containers[0].ReadinessProbe
	if rp == nil || rp.TCPSocket == nil || rp.TCPSocket.Port.IntValue() != in.Groups[writerG].ListenPort {
		t.Fatalf("default readiness = %+v", rp)
	}
	s := d.Spec.Strategy
	if s.Type != appsv1.RollingUpdateDeploymentStrategyType || s.RollingUpdate.MaxUnavailable.IntValue() != 0 || s.RollingUpdate.MaxSurge.String() != "25%" {
		t.Fatalf("strategy = %+v", s)
	}
	for k := range d.Spec.Selector.MatchLabels {
		if k == LabelTraffic || k == LabelManagedBy {
			t.Fatalf("selector must stay immutable-safe: %v", d.Spec.Selector.MatchLabels)
		}
	}

	cr.Spec.Secrets.User = "orders-user"
	in, _ = Merge(cr)
	withUser := Deployment(in, writerG, "agent:v1")
	if v := withUser.Spec.Template.Spec.Volumes; len(v) != 5 || v[3].Secret.SecretName != "orders-user" || !*v[3].Secret.Optional {
		t.Fatalf("user secret volume = %+v", v)
	}
	hash := func(x *appsv1.Deployment) string { return x.Spec.Template.Annotations[AnnotationAgentHash] }
	if hash(withUser) == hash(d) {
		t.Fatal("adding the user mount must change the agent hash")
	}
	if hash(Deployment(in, writerG, "agent:v2")) == hash(withUser) {
		t.Fatal("image is part of the agent hash")
	}
	if hash(Deployment(in, writerG, "agent:v1")) != hash(withUser) {
		t.Fatal("same input must render the same hash")
	}
}

func TestDeploymentExcludesDiscoveryCredentials(t *testing.T) {
	cr := exampleCR(t)
	// 두 참조가 같은 Secret이어도 user volume이 관측 계정을 노출하면 안 된다.
	cr.Spec.Secrets.User = cr.Spec.Secrets.Manager
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	want := map[string]map[string]string{
		contract.VolumeManagerSecret: {
			"admin_username": "admin_username", "admin_password": "admin_password",
			"stats_username": "stats_username", "stats_password": "stats_password",
		},
		contract.VolumeUserSecret: {"userlist.txt": "userlist.txt"},
	}
	for _, v := range Deployment(in, readerG, "agent:v1").Spec.Template.Spec.Volumes {
		if v.Secret == nil || v.Secret.SecretName != cr.Spec.Secrets.Manager {
			continue
		}
		got := map[string]string{}
		for _, item := range v.Secret.Items {
			got[item.Key] = item.Path
		}
		if want[v.Name] == nil || !maps.Equal(got, want[v.Name]) {
			t.Fatalf("unexpected Secret projection for %s: %v", v.Name, got)
		}
		delete(want, v.Name)
	}
	if len(want) != 0 {
		t.Fatalf("missing Secret projections: %v", want)
	}
}

// ServiceAccount token 은 Agent 두 container 에만 들어가고(A6), Agent 는 operator 가 정한 securityContext 를,
// PgBouncer container 와 Pod 는 CR 의 securityContext 를 받는다(A7).
func TestDeploymentRenderSecurity(t *testing.T) {
	cr := exampleCR(t)
	podSC := &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true), FSGroup: ptr.To[int64](70)}
	pgbSC := &corev1.SecurityContext{RunAsUser: ptr.To[int64](70), ReadOnlyRootFilesystem: ptr.To(true)}
	cr.Spec.PgBouncer.PodSecurityContext, cr.Spec.PgBouncer.SecurityContext = podSC, pgbSC
	cr.Spec.PgBouncer.Sidecars = []corev1.Container{{Name: "exporter", Image: "x"}}
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	ps := Deployment(in, readerG, "agent:v1").Spec.Template.Spec
	if ps.AutomountServiceAccountToken == nil || *ps.AutomountServiceAccountToken {
		t.Fatal("the pod must not automount the service account token")
	}
	if !equality.Semantic.DeepEqual(ps.SecurityContext, podSC) {
		t.Fatalf("pod securityContext = %+v", ps.SecurityContext)
	}
	tokenMount := func(c corev1.Container) *corev1.VolumeMount {
		for i := range c.VolumeMounts {
			if c.VolumeMounts[i].Name == volumeAPIAccess {
				return &c.VolumeMounts[i]
			}
		}
		return nil
	}
	for _, c := range []corev1.Container{ps.InitContainers[0], ps.Containers[1]} {
		m := tokenMount(c)
		if m == nil || m.MountPath != "/var/run/secrets/kubernetes.io/serviceaccount" || !m.ReadOnly {
			t.Errorf("%s token mount = %+v", c.Name, m)
		}
		sc := c.SecurityContext
		if sc == nil || !*sc.RunAsNonRoot || *sc.AllowPrivilegeEscalation || !*sc.ReadOnlyRootFilesystem ||
			len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("%s securityContext = %+v", c.Name, sc)
		}
	}
	for _, c := range []corev1.Container{ps.Containers[0], ps.Containers[2]} {
		if tokenMount(c) != nil {
			t.Errorf("%s must not get the service account token", c.Name)
		}
	}
	if !equality.Semantic.DeepEqual(ps.Containers[0].SecurityContext, pgbSC) || ps.Containers[2].SecurityContext != nil {
		t.Fatalf("pgbouncer securityContext = %+v, sidecar = %+v", ps.Containers[0].SecurityContext, ps.Containers[2].SecurityContext)
	}
	var token *corev1.Volume
	for i := range ps.Volumes {
		if ps.Volumes[i].Name == volumeAPIAccess {
			token = &ps.Volumes[i]
		}
	}
	if token == nil || token.Projected == nil || len(token.Projected.Sources) != 3 ||
		token.Projected.Sources[0].ServiceAccountToken == nil || token.Projected.Sources[1].ConfigMap.Name != "kube-root-ca.crt" ||
		token.Projected.Sources[2].DownwardAPI.Items[0].FieldRef.FieldPath != "metadata.namespace" {
		t.Fatalf("token volume = %+v", token)
	}
}

func TestAffinityFor(t *testing.T) {
	if AffinityFor(nil, "zone", "") != nil {
		t.Fatal("no zone keeps input")
	}
	user := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "a", Operator: corev1.NodeSelectorOpExists}}},
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "b", Operator: corev1.NodeSelectorOpExists}}},
		}}}}
	out := AffinityFor(user, "topology.kubernetes.io/zone", "ap-northeast-2a")
	for i, term := range out.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		last := term.MatchExpressions[len(term.MatchExpressions)-1]
		if len(term.MatchExpressions) != 2 || last.Values[0] != "ap-northeast-2a" {
			t.Fatalf("term %d = %+v", i, term)
		}
	}
	if len(user.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions) != 1 {
		t.Fatal("user affinity mutated in place")
	}
	if got := AffinityFor(nil, "z", "a"); len(got.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms) != 1 {
		t.Fatalf("nil affinity = %+v", got)
	}
}

func TestServiceAndPDBRender(t *testing.T) {
	cr := exampleCR(t)
	in, _ := Merge(cr)
	if Service(in, readerG) != nil {
		t.Fatal("the default reader group's service slot belongs to ReaderService")
	}
	w := Service(in, writerG)
	if w.Spec.Selector[LabelTraffic] != "true" || w.Spec.Ports[0].TargetPort.IntValue() != in.Groups[writerG].ListenPort {
		t.Fatalf("writer service = %+v", w.Spec)
	}
	rs := ReaderService(in)
	if rs == nil || rs.Name != cr.Name+"-reader" || rs.Spec.Selector[LabelReaderService] != "true" || rs.Spec.Selector[LabelGroup] != "" {
		t.Fatalf("reader service = %+v", rs)
	}
	if PDB(in, writerG) != nil {
		t.Fatal("no podDisruptionBudget means no PDB")
	}
	cr.Spec.PgBouncer.PodDisruptionBudget = &policyPDB
	in, _ = Merge(cr)
	p := PDB(in, writerG)
	if p == nil || p.Spec.MaxUnavailable.IntValue() != 1 || p.Spec.Selector.MatchLabels[LabelTraffic] != "" {
		t.Fatalf("pdb = %+v", p)
	}
}

var policyPDB = pdbSpec(intstr.FromInt(1))

// 고정 nodePort 는 대표 reader Service 만 갖는다. 추가 reader 그룹 Service 에 복사하면 할당이 충돌한다.
func TestFixedNodePortOnlyOnRepresentativeService(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.Services.Reader.Type = corev1.ServiceTypeNodePort
	cr.Spec.Services.Reader.NodePort = ptr.To(int32(30432))
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {}}
	in, rj := Merge(cr)
	if len(rj) != 0 {
		t.Fatal(rj)
	}
	if rs := ReaderService(in); rs.Spec.Ports[0].NodePort != 30432 {
		t.Fatalf("representative service lost its fixed nodePort: %+v", rs.Spec.Ports)
	}
	a := Service(in, control.PgBouncerGroup{Role: control.RoleReader, Name: "analytics"})
	if a.Spec.Ports[0].NodePort != 0 || a.Spec.HealthCheckNodePort != 0 {
		t.Fatalf("group service must leave nodePort to the server: %+v", a.Spec.Ports)
	}
	if a.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyCluster {
		t.Fatalf("NodePort service must render the default externalTrafficPolicy: %q", a.Spec.ExternalTrafficPolicy)
	}
}

// CR 에서 지운 Service field 는 API 기본값으로 수렴한다.
func TestServiceFieldRemovalConverges(t *testing.T) {
	cr := exampleCR(t)
	in, _ := Merge(cr)
	want := Service(in, writerG)
	cur := want.DeepCopy()
	cur.Spec.SessionAffinity = corev1.ServiceAffinityClientIP
	if serviceEqual(cur, want) {
		t.Fatal("sessionAffinity left over from a removed CR value must not compare equal")
	}
	cur = want.DeepCopy()
	cur.Spec.InternalTrafficPolicy = ptr.To(corev1.ServiceInternalTrafficPolicyLocal)
	if serviceEqual(cur, want) {
		t.Fatal("internalTrafficPolicy left over must not compare equal")
	}
	if !serviceEqual(want.DeepCopy(), want) {
		t.Fatal("identical services must compare equal")
	}
}

// --- envtest: Effects 1·2번 ---

func TestConvergeWorkloads(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	d := control.Decision{Workload: true, AgentImage: map[control.PgBouncerGroup]string{writerG: "agent:v1", readerG: "agent:v1"}}
	if err := e.Effects(ctx, in, d, nil, nil); err != nil {
		t.Fatal(err)
	}
	var dep appsv1.Deployment
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-writer"}, &dep); err != nil {
		t.Fatal(err)
	}
	var rsvc corev1.Service
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader"}, &rsvc); err != nil {
		t.Fatal(err)
	}
	// 같은 입력의 두 번째 tick: 허가 없는 그룹은 현재 image 를 잇고 아무 쓰기도 보내지 않는다.
	// resourceVersion 은 no-op Update 를 잡지 못하므로 쓰기 호출 자체를 센다.
	var writes []string
	count := interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			writes = append(writes, "create "+o.GetName())
			return c.Create(ctx, o, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			writes = append(writes, "update "+o.GetName())
			return c.Update(ctx, o, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			writes = append(writes, "patch "+o.GetName())
			return c.Patch(ctx, o, p, opts...)
		},
	}
	quiet := Executor{Client: interceptor.NewClient(k8s, count), Clock: e.Clock}
	if err := quiet.Effects(ctx, in, control.Decision{Workload: true}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(writes) != 0 {
		t.Fatalf("idempotent tick wrote: %v", writes)
	}

	// listen_port 변경은 container port·probe·targetPort 를 함께 바꾼다.
	cr2 := cr.DeepCopy()
	cr2.Spec.PgBouncer.Config.PgBouncer["listen_port"] = "6433"
	in2, _ := Merge(cr2)
	if err := e.Effects(ctx, in2, control.Decision{Workload: true}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(&dep), &dep)
	if dep.Spec.Template.Spec.Containers[0].Ports[0].ContainerPort != 6433 || currentAgentImage(&dep) != "agent:v1" {
		t.Fatalf("port not converged or image not kept: %+v", dep.Spec.Template.Spec.Containers[0].Ports)
	}

	// 새 그룹에 허가된 image 가 없거나 생성이 보류 중이면 그 그룹만 건너뛰고, 뒤에 오는 writer 는 계속 수렴한다.
	cr3 := cr.DeepCopy()
	cr3.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {}}
	cr3.Spec.PgBouncer.Config.PgBouncer["listen_port"] = "6434"
	in3, rj := Merge(cr3)
	if len(rj) != 0 {
		t.Fatal(rj)
	}
	analytics := client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader-analytics"}
	for _, d := range []control.Decision{
		{Workload: true},
		{Workload: true, HoldGroupCreate: true, AgentImage: map[control.PgBouncerGroup]string{{Role: control.RoleReader, Name: "analytics"}: "agent:v1"}},
	} {
		if err := e.Effects(ctx, in3, d, nil, nil); err != nil {
			t.Fatalf("a skipped new group must not fail the tick: %v", err)
		}
		if err := k8s.Get(ctx, analytics, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
			t.Fatalf("new group created without approval or while held: %v", err)
		}
		if err := k8s.Get(ctx, analytics, &corev1.Service{}); !apierrors.IsNotFound(err) {
			t.Fatalf("new group service created: %v", err)
		}
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(&dep), &dep)
	if dep.Spec.Template.Spec.Containers[0].Ports[0].ContainerPort != 6434 {
		t.Fatal("the writer after a skipped group must still converge")
	}
}

// 사용자 입력이 바뀐 Deployment 는 수렴 대상이다: Secret 이름, env fieldPath, sidecar securityContext.
func TestDeploymentEqualSeesUserChanges(t *testing.T) {
	cr := exampleCR(t)
	in, _ := Merge(cr)
	base := Deployment(in, writerG, "agent:v1")
	if !deploymentEqual(base.DeepCopy(), base) {
		t.Fatal("identical deployments must compare equal")
	}
	cr2 := cr.DeepCopy()
	cr2.Spec.Secrets.Manager = cr.Spec.Secrets.Manager + "-b"
	in2, _ := Merge(cr2)
	if deploymentEqual(base, Deployment(in2, writerG, "agent:v1")) {
		t.Fatal("a manager secret rename must update the deployment")
	}
	cur := base.DeepCopy()
	for i, e := range cur.Spec.Template.Spec.Containers[1].Env {
		if e.ValueFrom != nil && e.ValueFrom.FieldRef != nil {
			cur.Spec.Template.Spec.Containers[1].Env[i].ValueFrom.FieldRef.FieldPath = "spec.nodeName"
			break
		}
	}
	if deploymentEqual(cur, base) {
		t.Fatal("an env fieldPath change must update the deployment")
	}
	cur = base.DeepCopy()
	cur.Spec.Template.Spec.Containers[0].SecurityContext = nil
	want := base.DeepCopy()
	want.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{RunAsNonRoot: ptr.To(true)}
	if deploymentEqual(cur, want) {
		t.Fatal("a container field set in the CR must converge")
	}

	// Pod 수준 field 도 본다: token 자동 mount, Pod securityContext, 지운 nodeSelector key(정확 비교).
	podLevel := map[string]func(s *corev1.PodSpec){
		"automountServiceAccountToken": func(s *corev1.PodSpec) { s.AutomountServiceAccountToken = nil },
		"podSecurityContext":           func(s *corev1.PodSpec) { s.SecurityContext = &corev1.PodSecurityContext{RunAsUser: ptr.To[int64](0)} },
		"removed nodeSelector key": func(s *corev1.PodSpec) {
			s.NodeSelector = maps.Clone(s.NodeSelector)
			if s.NodeSelector == nil {
				s.NodeSelector = map[string]string{}
			}
			s.NodeSelector["pool"] = "removed-from-cr"
		},
	}
	for name, set := range podLevel {
		cur := base.DeepCopy()
		set(&cur.Spec.Template.Spec)
		if deploymentEqual(cur, base) {
			t.Errorf("%s: the deployment must converge to the render", name)
		}
	}
	// API server 는 nil Pod securityContext 를 빈 구조체로 채운다. nil 과 빈 nodeSelector 도 같다.
	want = base.DeepCopy()
	want.Spec.Template.Spec.SecurityContext, want.Spec.Template.Spec.NodeSelector = nil, nil
	cur = want.DeepCopy()
	cur.Spec.Template.Spec.SecurityContext, cur.Spec.Template.Spec.NodeSelector = &corev1.PodSecurityContext{}, map[string]string{}
	if !deploymentEqual(cur, want) {
		t.Fatal("nil and empty pod securityContext/nodeSelector must compare equal")
	}

	// 지운 경우: 실제 객체에는 남아 있고 렌더에서는 빠진 field 도 수렴해야 한다.
	removed := map[string]func(c *corev1.Container){
		"resources": func(c *corev1.Container) {
			c.Resources = corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}
		},
		"command":         func(c *corev1.Container) { c.Command = []string{"/bin/old"} },
		"securityContext": func(c *corev1.Container) { c.SecurityContext = &corev1.SecurityContext{RunAsNonRoot: ptr.To(true)} },
		"lifecycle": func(c *corev1.Container) {
			c.Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Sleep: &corev1.SleepAction{Seconds: 5}}}
		},
		"livenessProbe": func(c *corev1.Container) {
			c.LivenessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt(6432)}}}
		},
	}
	for name, set := range removed {
		cur := base.DeepCopy()
		set(&cur.Spec.Template.Spec.Containers[0])
		if deploymentEqual(cur, base) {
			t.Errorf("removing %s from the CR must update the deployment", name)
		}
	}
}

// 실제 API server(envtest)가 기본값을 채운 Deployment 를 다시 읽어도 렌더와 "같다" 여야 한다. 기본값 목록이
// 서버와 어긋나면 매 tick Update 가 돈다. 사용자 sidecar·volume 의 까다로운 입력을 함께 넣는다.
func TestDeploymentEqualAgainstAPIServerDefaults(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	// CR 의 securityContext 두 field 도 서버 기본값과 어긋나지 않아야 한다.
	cr.Spec.PgBouncer.PodSecurityContext = &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To[int64](70),
		FSGroup: ptr.To[int64](70), SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}}
	cr.Spec.PgBouncer.SecurityContext = &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false),
		Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	in, _ := Merge(cr)
	want := Deployment(in, writerG, "repo/agent:latest@sha256:0000000000000000000000000000000000000000000000000000000000000000")
	spec := &want.Spec.Template.Spec
	spec.Containers = append(spec.Containers, corev1.Container{
		Name: "user-sidecar", Image: "busybox",
		Ports:          []corev1.ContainerPort{{ContainerPort: 9000}},
		ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt(9000)}}},
		Lifecycle:      &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{HTTPGet: &corev1.HTTPGetAction{Port: intstr.FromInt(9000)}}},
		Env:            []corev1.EnvVar{{Name: "N", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}},
	})
	spec.Volumes = append(spec.Volumes,
		corev1.Volume{Name: "scratch"},
		corev1.Volume{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "x"}}}},
		corev1.Volume{Name: "host", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp"}}},
		corev1.Volume{Name: "dapi", VolumeSource: corev1.VolumeSource{DownwardAPI: &corev1.DownwardAPIVolumeSource{
			Items: []corev1.DownwardAPIVolumeFile{{Path: "n", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}}}},
		corev1.Volume{Name: "proj", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}},
			{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{{Path: "n", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}}},
		}}}},
		corev1.Volume{Name: "eph", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
			Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}}}}}},
	)
	if err := k8s.Create(ctx, want.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	var cur appsv1.Deployment
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(want), &cur); err != nil {
		t.Fatal(err)
	}
	if !deploymentEqual(&cur, want) {
		for i := range want.Spec.Template.Spec.Containers {
			if !containerEqual(&cur.Spec.Template.Spec.Containers[i], &want.Spec.Template.Spec.Containers[i]) {
				t.Errorf("container %d differs after server defaults:\ncur=%+v\nwant=%+v", i,
					containerDefaults(cur.Spec.Template.Spec.Containers[i]), containerDefaults(want.Spec.Template.Spec.Containers[i]))
			}
		}
		for i := range want.Spec.Template.Spec.Volumes {
			if !equality.Semantic.DeepEqual(volumeDefaults(cur.Spec.Template.Spec.Volumes[i]), volumeDefaults(want.Spec.Template.Spec.Volumes[i])) {
				t.Errorf("volume %s differs after server defaults:\ncur=%+v\nwant=%+v", want.Spec.Template.Spec.Volumes[i].Name,
					volumeDefaults(cur.Spec.Template.Spec.Volumes[i]).VolumeSource, volumeDefaults(want.Spec.Template.Spec.Volumes[i]).VolumeSource)
			}
		}
		t.Fatal("a deployment read back from the API server must compare equal to its render")
	}
	for img, pol := range map[string]corev1.PullPolicy{"x": corev1.PullAlways, "x:latest": corev1.PullAlways,
		"reg:5000/x": corev1.PullAlways, "reg:5000/x:v1": corev1.PullIfNotPresent, "x@sha256:abc": corev1.PullIfNotPresent,
		"x:latest@sha256:abc": corev1.PullAlways} {
		if got := defaultPullPolicy(img); got != pol {
			t.Errorf("defaultPullPolicy(%q) = %s, want %s", img, got, pol)
		}
	}
}

// admission webhook 이 생성 때 채운 loadBalancerClass 를 덮으려 하지 않는다. 덮으려 하면 매 tick 422 로 거부되고
// Effects 가 그 자리에서 멈춘다(AWS Load Balancer Controller 의 기본 mutating webhook 이 이렇게 채운다).
func TestServiceKeepsWebhookLoadBalancerClass(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	cr.Spec.Services.Writer.Type = corev1.ServiceTypeLoadBalancer
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: observation.RealClock{}}
	want := Service(in, writerG)
	created := want.DeepCopy()
	created.Spec.LoadBalancerClass = ptr.To("service.k8s.aws/nlb")
	created.OwnerReferences = []metav1.OwnerReference{OwnerRef(cr)}
	if err := k8s.Create(ctx, created); err != nil {
		t.Fatal(err)
	}
	rv := created.ResourceVersion
	for i := 0; i < 2; i++ {
		if err := e.upsertService(ctx, cr, Service(in, writerG)); err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
	}
	var got corev1.Service
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(created), &got); err != nil {
		t.Fatal(err)
	}
	if got.ResourceVersion != rv || got.Spec.LoadBalancerClass == nil || *got.Spec.LoadBalancerClass != "service.k8s.aws/nlb" {
		t.Fatalf("service rewritten: rv %s -> %s class=%v", rv, got.ResourceVersion, got.Spec.LoadBalancerClass)
	}
}
