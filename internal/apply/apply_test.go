package apply

import (
	"bytes"
	"errors"
	"os"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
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
	if len(o.ReaderGroups) != 1 || o.ReaderGroups[0].Name != "" || !o.ReaderGroups[0].InReaderService {
		t.Fatalf("ReaderGroups = %+v, want [{Name:\"\" InReaderService:true}]", o.ReaderGroups)
	}
	if o.ZoneNodeLabel != control.DefaultZoneNodeLabel || o.UpgradePolicy != control.UpgradeRollout {
		t.Fatalf("defaults: zoneNodeLabel=%q policy=%q", o.ZoneNodeLabel, o.UpgradePolicy)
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
	if got[1].InReaderService || len(got[1].Exclude) != 1 || got[2].Zone != "ap-northeast-2b" || !got[2].InReaderService {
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
	pb.Volumes = []corev1.Volume{{Name: contract.VolumeSocket}}
	pb.Sidecars = []corev1.Container{{Name: contract.ContainerAgent, VolumeMounts: []corev1.VolumeMount{{Name: "cache", MountPath: "/c"}}}}
	pb.VolumeMounts = []corev1.VolumeMount{
		{Name: "socket", MountPath: "/etc/pgbouncer/sub"},
		{Name: "config", MountPath: "/etc/pgbouncer-extra"},
	}
	pb.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"averylongkeyname": {}}
	cr.Spec.Services.Reader.NodePort = ptr.To[int32](30000)
	cr.Spec.Services.Writer.TrafficDistribution = ptr.To(control.TrafficPreferSameZone)

	_, rejects := Merge(cr)
	want := []string{
		"spec.pgbouncer.additionalReaders.averylongkeyname: resource name",
		"spec.pgbouncer.sidecars.agent: reserved container name",
		"spec.pgbouncer.sidecars.agent.volumeMounts.cache: mounts undefined volume",
		"spec.pgbouncer.volumeMounts.socket: overlaps operator-owned path /etc/pgbouncer",
		"spec.pgbouncer.volumes.socket: reserved volume name",
		"spec.pgbouncer.writer.deploymentMetadata.labels.app.kubernetes.io/name: operator-owned label",
		"spec.services.reader.nodePort: requires type NodePort or LoadBalancer",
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
		if strings.Contains(r, "/etc/pgbouncer-extra") || strings.HasPrefix(r, "spec.pgbouncer.volumeMounts.config") {
			t.Errorf("path prefix must not overlap: %q", r)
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
		if write != c.write || errors.Is(err, ErrGenerationConflict) != c.conflict {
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
	in, _ := Merge(exampleCR(t))
	pub := control.Publication{ContractVersion: contract.Version, Generation: 3, Hosts: []string{"h"}, Port: 5432, Mode: control.ModeReload}
	for g := range in.Groups {
		d, err := Desired(in, g, pub, 3)
		if err != nil {
			t.Fatal(err)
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
			t.Fatalf("%s: digest changed across the wire", g)
		}
	}
}
