package apply

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

var (
	writerG  = control.PgBouncerGroup{Role: control.RoleWriter}
	readerG  = control.PgBouncerGroup{Role: control.RoleReader}
	analytic = control.PgBouncerGroup{Role: control.RoleReader, Name: "analytics"}
)

// exampleCR 는 deploy/example-cr.yaml 을 읽고 API server 의 defaulting 을 대신해 reader.enabled 를 채운다.
func exampleCR(t *testing.T) *v1alpha1.PgBouncerAurora {
	t.Helper()
	b, err := os.ReadFile("../../deploy/example-cr.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var cr v1alpha1.PgBouncerAurora
	if err := yaml.Unmarshal(b, &cr); err != nil {
		t.Fatal(err)
	}
	cr.Spec.PgBouncer.Reader.Enabled = ptr.To(true)
	return &cr
}

func TestMergeExampleCR(t *testing.T) {
	in, rejects := Merge(exampleCR(t))
	t.Logf("rejects: %d %v", len(rejects), rejects)
	if len(rejects) != 0 {
		t.Fatalf("unexpected rejects: %v", rejects)
	}
	if len(in.Groups) != 2 {
		t.Fatalf("groups = %d, want 2", len(in.Groups))
	}
	for _, g := range control.SortedGroups(in.Groups) {
		gi := in.Groups[g]
		keys := make([]string, 0, len(gi.Config.Settings))
		for k := range gi.Config.Settings {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		t.Logf("%s: listenPort=%d socketDir=%s socketMode=%s settings=%v dbs=%v",
			g, gi.ListenPort, gi.SocketDir, gi.SocketMode, keys, gi.Config.Databases)
		if gi.ListenPort != 6432 || gi.SocketDir != "/var/run/pgbouncer" || gi.SocketMode != "0777" {
			t.Fatalf("%s runtime settings = %d %s %s", g, gi.ListenPort, gi.SocketDir, gi.SocketMode)
		}
	}
	if r := in.Groups[readerG].Workload.Replicas; r == nil || *r != 4 {
		t.Fatalf("reader replicas override not applied: %v", r)
	}
	o := SpecFacts(in)
	t.Logf("SpecFacts: cluster=%s domain=%s port=%d database=%s ssl=%s readerGroups=%+v",
		o.ClusterName, o.EndpointDomain, o.Port, o.Database, o.SSLMode, o.ReaderGroups)
	if len(o.ReaderGroups) != 1 || o.ReaderGroups[0].Name != "" {
		t.Fatalf("ReaderGroups = %+v, want [{Name:\"\"}]", o.ReaderGroups)
	}
	if o.ZoneNodeLabel != control.DefaultZoneNodeLabel || o.UpgradePolicy != control.UpgradeRollout {
		t.Fatalf("defaults: zoneNodeLabel=%q policy=%q", o.ZoneNodeLabel, o.UpgradePolicy)
	}
	// example CR 은 upgradePolicy 를 적어 두었다. API server 의 defaulting 을 거치지 않은 빈 값도 rollout 으로 읽는다.
	in.CR.Spec.Agent.UpgradePolicy = ""
	if p := SpecFacts(in).UpgradePolicy; p != control.UpgradeRollout {
		t.Fatalf("empty upgradePolicy = %q, want %q", p, control.UpgradeRollout)
	}
}

func TestSpecFactsReaderGroups(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{
		"zb":        {Zone: ptr.To("ap-northeast-2b"), Include: []string{"i-1"}, InReaderService: true},
		"analytics": {Exclude: []string{"i-2"}},
	}
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatalf("rejects: %v", rejects)
	}
	got := SpecFacts(in).ReaderGroups
	if len(got) != 3 || got[0].Name != "" || got[1].Name != "analytics" || got[2].Name != "zb" {
		t.Fatalf("ReaderGroups order = %+v", got)
	}
	if len(got[1].Exclude) != 1 || got[2].Zone != "ap-northeast-2b" {
		t.Fatalf("ReaderGroups values = %+v", got)
	}

	cr.Spec.PgBouncer.Reader.Enabled = ptr.To(false)
	cr.Spec.PgBouncer.AdditionalReaders = nil
	in, _ = Merge(cr)
	if rg := SpecFacts(in).ReaderGroups; len(rg) != 0 {
		t.Fatalf("reader disabled: ReaderGroups = %+v, want empty", rg)
	}
}

func TestMergeRejects(t *testing.T) {
	cr := exampleCR(t)
	cr.Name = strings.Repeat("o", 50)
	pb := &cr.Spec.PgBouncer
	pb.Writer.DeploymentMetadata.Labels = map[string]string{"app.kubernetes.io/name": "x"}
	pb.PodMetadata.Annotations = map[string]string{contract.AnnotationAck: `{"contractVersion":1,"appliedGeneration":9}`, "team": "db"}
	pb.Reader.DeploymentMetadata.Annotations = map[string]string{AnnotationAgentHash: "x"}
	pb.Volumes = []corev1.Volume{{Name: contract.VolumeSocket}, {Name: volumeAPIAccess},
		{Name: "my-token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}}}}}}
	pb.Sidecars = []corev1.Container{{Name: contract.ContainerAgent, VolumeMounts: []corev1.VolumeMount{
		{Name: "cache", MountPath: "/c"}, {Name: volumeAPIAccess, MountPath: "/t"}}}}
	pb.VolumeMounts = []corev1.VolumeMount{
		{Name: "socket", MountPath: "/etc/pgbouncer/sub"},
		{Name: "config", MountPath: "/etc/pgbouncer-extra"},
	}
	pb.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"averylongkeyname": {}}
	cr.Spec.Services.Reader.NodePort = ptr.To[int32](30000)
	cr.Spec.Services.Reader.Labels = map[string]string{"app.kubernetes.io/component": "x"}
	cr.Spec.Services.Writer.Labels = map[string]string{LabelRole: "x", "team": "db"}
	cr.Spec.Services.Writer.TrafficDistribution = ptr.To(control.TrafficPreferSameZone)

	_, rejects := Merge(cr)
	want := []string{
		"spec.pgbouncer.additionalReaders.averylongkeyname: resource name",
		"spec.pgbouncer.podMetadata.annotations.pgbouncer-aurora.io/ack: operator-owned annotation",
		"spec.pgbouncer.reader.deploymentMetadata.annotations.pgbouncer-aurora.io/agent-config-hash: operator-owned annotation",
		"spec.pgbouncer.sidecars.agent: reserved container name",
		"spec.pgbouncer.sidecars.agent.volumeMounts.cache: mounts undefined volume",
		"spec.pgbouncer.sidecars.agent.volumeMounts.kube-api-access: agent-only volume",
		"spec.pgbouncer.volumeMounts.socket: overlaps operator-owned path /etc/pgbouncer",
		"spec.pgbouncer.volumes.kube-api-access: reserved volume name",
		"spec.pgbouncer.volumes.my-token: service account token is reserved for the agent",
		"spec.pgbouncer.volumes.socket: reserved volume name",
		"spec.pgbouncer.writer.deploymentMetadata.labels.app.kubernetes.io/name: operator-owned label",
		"spec.services.reader.labels.app.kubernetes.io/component: operator-owned label",
		"spec.services.reader.nodePort: requires type NodePort or LoadBalancer",
		"spec.services.writer.labels.pgbouncer-aurora.io/role: operator-owned label",
		"spec.services.writer.trafficDistribution: only allowed on services.reader",
	}
	for _, w := range want {
		found := false
		for _, r := range rejects {
			if strings.HasPrefix(r, w) {
				found = true
			}
		}
		if !found {
			t.Errorf("missing reject %q in %v", w, rejects)
		}
	}
	for _, r := range rejects {
		if strings.Contains(r, "/etc/pgbouncer-extra") || strings.HasPrefix(r, "spec.pgbouncer.volumeMounts.config") ||
			strings.Contains(r, "annotations.team") || strings.Contains(r, "labels.team") {
			t.Errorf("unexpected reject (path prefix overlap or user annotation or label): %q", r)
		}
	}
	if !sort.StringsAreSorted(rejects) {
		t.Errorf("rejects not sorted: %v", rejects)
	}
	for i := 1; i < len(rejects); i++ {
		if rejects[i] == rejects[i-1] {
			t.Errorf("duplicate reject %q", rejects[i])
		}
	}
}

func testSecrets() agent.Secrets {
	return agent.Secrets{AdminUser: "pgba_admin", AdminPassword: "a", StatsUser: "pgba_stats", StatsPassword: "s"}
}

// control 은 contract 를 import 하지 못한다(import guard). 두 패키지에 복제된 다섯 mode·두 role 문자열을 둘 다
// import 하는 이 패키지에서 묶는다. 한쪽만 바뀌면 Desired 가 형 변환만 하므로 Encode 가 런타임에 게시를 거부한다.
func TestControlEnumsMatchContract(t *testing.T) {
	modes := []struct {
		c control.Mode
		w contract.ApplyMode
	}{
		{control.ModeReload, contract.ApplyReload},
		{control.ModeReloadKill, contract.ApplyReloadKill},
		{control.ModePauseReloadResume, contract.ApplyPauseReloadResume},
		{control.ModePauseReloadKillResume, contract.ApplyPauseReloadKillResume},
		{control.ModeResume, contract.ApplyResume},
	}
	for _, m := range modes {
		if string(m.c) != string(m.w) || !contract.ApplyMode(m.c).Valid() || m.c.Pauses() != m.w.Pauses() || m.c.Kills() != m.w.Kills() {
			t.Errorf("control mode %q and contract mode %q disagree", m.c, m.w)
		}
	}
	for c, w := range map[control.Role]contract.Role{control.RoleWriter: contract.RoleWriter, control.RoleReader: contract.RoleReader} {
		if string(c) != string(w) {
			t.Errorf("control role %q and contract role %q disagree", c, w)
		}
	}
}

func TestDesiredThroughRender(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {}}
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatalf("rejects: %v", rejects)
	}
	pub := control.Publication{Generation: 1, Hosts: []string{"10.0.1.5"}, Port: 5432, Mode: control.ModeReload}
	for _, g := range []control.PgBouncerGroup{writerG, readerG, analytic} {
		d, err := Desired(in, g, pub, 1)
		if err != nil {
			t.Fatal(err)
		}
		if d.Group != g.String() || string(d.Role) != string(g.Role) {
			t.Fatalf("%s identity = group %q role %q", g, d.Group, d.Role)
		}
		wire, err := contract.Encode(d)
		if err != nil {
			t.Fatal(err)
		}
		back, err := contract.Decode(wire)
		if err != nil {
			t.Fatal(err)
		}
		direct, err := agent.Render(d, testSecrets())
		if err != nil {
			t.Fatal(err)
		}
		viaWire, err := agent.Render(back, testSecrets())
		if err != nil {
			t.Fatal(err)
		}
		equal := bytes.Equal(direct.INI, viaWire.INI)
		t.Logf("%s: equal=%v wire=%d ini=%d", g, equal, len(wire), len(direct.INI))
		if !equal {
			t.Fatalf("INI differs:\n%s\n---\n%s", direct.INI, viaWire.INI)
		}
		if g == writerG {
			t.Logf("\n%s", direct.INI)
		}
	}
}

func TestDesiredDoesNotMutateInput(t *testing.T) {
	in, _ := Merge(exampleCR(t))
	pub := control.Publication{Generation: 1, Hosts: []string{"h"}, Port: 5432, Mode: control.ModeReload, ServerTLSMode: "require"}
	if _, err := Desired(in, writerG, pub, 1); err != nil {
		t.Fatal(err)
	}
	if _, ok := in.Groups[writerG].Config.Settings["server_tls_sslmode"]; ok {
		t.Fatal("Desired mutated RenderInput config")
	}
}

func TestPlanPublish(t *testing.T) {
	in, _ := Merge(exampleCR(t))
	pub := func(gen int64, host string) control.Publication {
		return control.Publication{Generation: gen, Hosts: []string{host}, Port: 5432, Mode: control.ModeReload}
	}
	cur, err := Desired(in, writerG, pub(1, "a"), 1)
	if err != nil {
		t.Fatal(err)
	}
	curBytes, err := contract.Encode(cur)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		p        control.Publication
		current  []byte
		write    bool
		conflict bool
	}{
		{"no current, gen 0", pub(0, "a"), nil, false, true},
		{"no current, gen 1", pub(1, "a"), nil, true, false},
		{"same content, gen 2", pub(2, "a"), curBytes, false, false},
		{"different content, gen 1 (current 1)", pub(1, "b"), curBytes, false, true},
		{"different content, gen 2 (current 1)", pub(2, "b"), curBytes, true, false},
		{"broken current, gen 1", pub(1, "b"), []byte("{"), true, false},
	}
	for _, c := range cases {
		write, _, err := PlanPublish(in, writerG, c.p, c.current)
		t.Logf("%s: write=%v err=%v", c.name, write, err)
		if write != c.write || errors.Is(err, ErrGenerationConflict) != c.conflict || (!c.conflict && err != nil) {
			t.Errorf("%s: write=%v err=%v, want write=%v conflict=%v", c.name, write, err, c.write, c.conflict)
		}
	}
}

func TestSettingsDigestIgnoresTopologyOnly(t *testing.T) {
	in, _ := Merge(exampleCR(t))
	a, _ := Desired(in, writerG, control.Publication{Hosts: []string{"a"}, Port: 5432, Mode: control.ModeReload}, 1)
	b, _ := Desired(in, writerG, control.Publication{Hosts: []string{"b", "c"}, Port: 5433, Mode: control.ModeReload}, 7)
	if SettingsDigest(a) != SettingsDigest(b) {
		t.Fatal("digest must ignore hosts, port and generation")
	}
	c, _ := Desired(in, writerG, control.Publication{Hosts: []string{"a"}, Port: 5432, Mode: control.ModeReload, ServerTLSMode: "require"}, 1)
	if SettingsDigest(a) == SettingsDigest(c) {
		t.Fatal("digest must change with the TLS override")
	}
}

// 후보 Desired 와 wire 를 한 번 돈 Desired 의 설정 요약이 같아야 SettingsChanged 가 거짓으로 남는다.
func TestSettingsDigestSurvivesWire(t *testing.T) {
	// databases·users 를 적지 않은 CR 의 Desired 는 두 map 이 nil 이고, wire 를 돌면 빈 map 이 된다.
	bare := exampleCR(t)
	bare.Spec.PgBouncer.Config.Databases, bare.Spec.PgBouncer.Config.Users = nil, nil
	pub := control.Publication{ContractVersion: contract.Version, Generation: 3, Hosts: []string{"h"}, Port: 5432, Mode: control.ModeReload}
	for name, cr := range map[string]*v1alpha1.PgBouncerAurora{"example": exampleCR(t), "no databases and users": bare} {
		in, _ := Merge(cr)
		for g := range in.Groups {
			d, err := Desired(in, g, pub, 3)
			if err != nil {
				t.Fatal(err)
			}
			if cr == bare && (d.Databases != nil || d.Users != nil) {
				t.Fatalf("%s/%s: the fixture must render nil databases and users", name, g)
			}
			b, err := contract.Encode(d)
			if err != nil {
				t.Fatal(err)
			}
			back, err := contract.Decode(b)
			if err != nil {
				t.Fatal(err)
			}
			if SettingsDigest(d) != SettingsDigest(back) {
				t.Fatalf("%s/%s: digest changed across the wire", name, g)
			}
		}
	}
}

// spec 이 거부된 tick 의 RESUME(ReuseCurrent)은 이번 RenderInput 으로 렌더하지 않는다. 현행 key 의 내용에
// desiredGeneration 과 applyMode 만 바꿔 쓰므로 거부된 설정이 writer key 로 나가지 않는다. 현행 key 가 없거나
// 해석할 수 없으면 쓰지 않는다.
func TestPlanPublishReuseCurrent(t *testing.T) {
	in, _ := Merge(exampleCR(t))
	paused := control.Publication{Generation: 4, Hosts: []string{"10.0.1.1"}, Port: 5432,
		Mode: control.ModePauseReloadKillResume, ServerTLSMode: "require"}
	cur, err := Desired(in, writerG, paused, 4)
	if err != nil {
		t.Fatal(err)
	}
	curBytes, err := contract.Encode(cur)
	if err != nil {
		t.Fatal(err)
	}
	// 거부된 spec 이 렌더 입력에 들여온 값.
	in.Groups[writerG].Config.Settings["max_client_conn"] = "rejected"
	resume := control.Publication{Generation: 5, Hosts: []string{"10.0.1.1"}, Port: 5432,
		Mode: control.ModeResume, ServerTLSMode: "require", ReuseCurrent: true}

	write, d, err := PlanPublish(in, writerG, resume, curBytes)
	if err != nil || !write || d.DesiredGeneration != 5 || d.ApplyMode != contract.ApplyMode(control.ModeResume) {
		t.Fatalf("write=%v err=%v gen=%d mode=%s", write, err, d.DesiredGeneration, d.ApplyMode)
	}
	if d.Settings["max_client_conn"] != cur.Settings["max_client_conn"] || len(d.Settings) != len(cur.Settings) {
		t.Fatalf("settings must stay as published: %v", d.Settings["max_client_conn"])
	}

	written, err := contract.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	if write, _, err := PlanPublish(in, writerG, control.Publication{Generation: 6, Mode: control.ModeResume, ReuseCurrent: true}, written); write || err != nil {
		t.Fatalf("an already resumed key must not be written again: write=%v err=%v", write, err)
	}
	for name, current := range map[string][]byte{"no current key": nil, "broken current key": []byte("{")} {
		if write, _, err := PlanPublish(in, writerG, resume, current); write || err != nil {
			t.Fatalf("%s: write=%v err=%v", name, write, err)
		}
	}
}

// 그룹 이름은 Service 이름이 된다. writer·기본 reader 그룹도 DNS-1035 label(63자 이하, 점 없음)을 벗어나면 거부한다.
func TestMergeRejectsInvalidGroupResourceNames(t *testing.T) {
	cases := []struct {
		name string
		want []string
	}{
		{strings.Repeat("o", 56), nil}, // <cr>-writer·<cr>-reader 가 정확히 63자다
		{strings.Repeat("o", 57), []string{
			`metadata.name: resource name "` + strings.Repeat("o", 57) + `-reader" is not a DNS-1035 label of at most 63 characters`,
			`metadata.name: resource name "` + strings.Repeat("o", 57) + `-writer" is not a DNS-1035 label of at most 63 characters`,
		}},
		{"orders.v2", []string{
			`metadata.name: resource name "orders.v2-reader" is not a DNS-1035 label of at most 63 characters`,
			`metadata.name: resource name "orders.v2-writer" is not a DNS-1035 label of at most 63 characters`,
		}},
	}
	for _, c := range cases {
		cr := exampleCR(t)
		cr.Name = c.name
		if _, rejects := Merge(cr); !slices.Equal(rejects, c.want) {
			t.Errorf("cr name %q: rejects = %q, want %q", c.name, rejects, c.want)
		}
	}
}

// user-secret volume 은 spec.secrets.user 가 있을 때만 렌더된다. 없는데 mount 하면 Deployment 가 없는 volume 을 가리킨다.
func TestMergeRejectsUserSecretMountWithoutUserSecret(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.PgBouncer.Sidecars = []corev1.Container{{Name: "exporter", Image: "x",
		VolumeMounts: []corev1.VolumeMount{{Name: contract.VolumeUserSecret, MountPath: "/mnt/user"}}}}
	if _, rejects := Merge(cr); len(rejects) != 0 {
		t.Fatalf("with spec.secrets.user set the volume exists: %v", rejects)
	}
	cr.Spec.Secrets.User = ""
	want := []string{"spec.pgbouncer.sidecars.exporter.volumeMounts.user-secret: mounts undefined volume"}
	if _, rejects := Merge(cr); !slices.Equal(rejects, want) {
		t.Fatalf("rejects = %q, want %q", rejects, want)
	}
}

func TestPathsOverlap(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"/", "/etc/pgbouncer", true},
		{"/etc/pgbouncer", "/", true},
		{"/", "/", true},
		{"/etc", "/etc/pgbouncer", true},
		{"/etc/pgbouncer/sub/", "/etc/pgbouncer", true},
		{"/etc/pgbouncer", "/etc/pgbouncer", true},
		{"/etc/pgbouncer-extra", "/etc/pgbouncer", false},
		{"/var/run/pgbouncer", "/etc/pgbouncer", false},
	}
	for _, c := range cases {
		if got := pathsOverlap(c.a, c.b); got != c.want {
			t.Errorf("pathsOverlap(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// API server 는 healthCheckNodePort 를 type LoadBalancer 이고 externalTrafficPolicy 가 Local 인 Service 에만 받는다.
func TestMergeRejectsHealthCheckNodePortWithoutLocalPolicy(t *testing.T) {
	reject := "spec.services.writer.healthCheckNodePort: requires type LoadBalancer and externalTrafficPolicy Local"
	cases := []struct {
		typ    corev1.ServiceType
		policy corev1.ServiceExternalTrafficPolicy
		want   []string
	}{
		{corev1.ServiceTypeLoadBalancer, "", []string{reject}},
		{corev1.ServiceTypeLoadBalancer, corev1.ServiceExternalTrafficPolicyCluster, []string{reject}},
		{corev1.ServiceTypeNodePort, corev1.ServiceExternalTrafficPolicyLocal, []string{reject}},
		{corev1.ServiceTypeLoadBalancer, corev1.ServiceExternalTrafficPolicyLocal, nil},
	}
	for _, c := range cases {
		cr := exampleCR(t)
		w := &cr.Spec.Services.Writer
		w.Type, w.ExternalTrafficPolicy, w.HealthCheckNodePort = c.typ, c.policy, ptr.To[int32](31000)
		if _, rejects := Merge(cr); !slices.Equal(rejects, c.want) {
			t.Errorf("type=%s externalTrafficPolicy=%q: rejects = %q, want %q", c.typ, c.policy, rejects, c.want)
		}
	}
}

// 허용 중단량이 없는 PDB 는 아무것도 보호하지 않는다. 공통값과 역할 override 양쪽에서 거부한다.
func TestMergeRejectsPDBWithoutBudget(t *testing.T) {
	cr := exampleCR(t)
	policy := policyv1.AlwaysAllow
	cr.Spec.PgBouncer.PodDisruptionBudget = &v1alpha1.PodDisruptionBudgetSpec{}
	cr.Spec.PgBouncer.Reader.PodDisruptionBudget = &v1alpha1.PodDisruptionBudgetSpec{UnhealthyPodEvictionPolicy: &policy}
	want := []string{
		"spec.pgbouncer.podDisruptionBudget: one of minAvailable or maxUnavailable is required",
		"spec.pgbouncer.reader.podDisruptionBudget: one of minAvailable or maxUnavailable is required",
	}
	if _, rejects := Merge(cr); !slices.Equal(rejects, want) {
		t.Fatalf("rejects = %q, want %q", rejects, want)
	}
}
