package runtime

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/cache"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

var k8s client.Client

// restCfg·testScheme 은 controller-runtime Manager 를 띄우는 테스트가 쓴다.
var (
	restCfg    *rest.Config
	testScheme *k8sruntime.Scheme
)

// nsSeq 는 envtest 를 -count 로 여러 번 돌려도 namespace 가 겹치지 않게 한다.
var nsSeq int

func TestMain(m *testing.M) {
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../deploy"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	scheme := k8sruntime.NewScheme()
	for _, add := range []func(*k8sruntime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, policyv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			fmt.Fprintln(os.Stderr, "scheme:", err)
			os.Exit(1)
		}
	}
	restCfg, testScheme = cfg, scheme
	k8s, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "envtest stop:", err)
	}
	os.Exit(code)
}

// --- status round trip (클러스터 불필요) ---

func TestStatusRoundTrip(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 600_000_000, time.UTC)
	sg := &control.StartGeneration{Number: 3, ObservedAt: t0.Truncate(time.Second), Writer: "a", Readers: []string{"b"},
		Endpoints: map[string]string{"a": "a.x"}, MemberIPs: map[string]string{"a.x": "10.0.0.1"}, Port: 5432}
	out := control.StatusOut{
		Transition: &control.Cursor{
			Transition: control.TransitionBlueGreen, Phase: control.Phase("Switch"), Step: control.Step("Started"),
			Since: t0, OpenedAt: t0,
			BlueGreen: &control.BlueGreenPayload{
				DeploymentIdentifier: "bgd-1", SourceStart: sg, OneShot: true,
				Published: map[control.PgBouncerGroup]control.Receipt{
					{Role: control.RoleWriter}: {ContractVersion: 1, Generation: 4, Hosts: []string{"h"}, Port: 5432, Mode: control.ModeReload},
				},
			},
		},
		Collect: control.Collect{
			LastDeployment: "bgd-0",
			BlueGreen: &control.BlueGreenCollect{DeploymentIdentifier: "bgd-1",
				Source: control.LaneCollect{WriterEndpoint: "w", Start: sg},
				Target: control.TargetLaneCollect{Port: 5432, Members: []string{"t1"}}},
			AgentApproval: &control.AgentApproval{ID: "cron:x", Source: SourceCron, OccurredAt: t0.Truncate(time.Second), Outcome: control.ApprovalOutcome("Approved")},
		},
		Conditions: []control.Condition{{Type: "Ready", Status: true, Reason: "Stable", Message: "ok"}},
	}
	st, _ := toStatus(out, nil, nil, v1alpha1.PgBouncerAuroraStatus{}, 7, t0)
	if st.ObservedGeneration != 7 || st.Conditions[0].ObservedGeneration != 7 {
		t.Fatalf("observedGeneration = %d / %d", st.ObservedGeneration, st.Conditions[0].ObservedGeneration)
	}
	if got := st.Conditions[0].LastTransitionTime.Time; !got.Equal(t0.Truncate(time.Second)) {
		t.Fatalf("lastTransitionTime = %v", got)
	}

	// 직렬화 왕복: metav1.Time 은 초 단위·지역 시간대로 돌아온다.
	raw, err := yaml.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var back v1alpha1.PgBouncerAuroraStatus
	if err := yaml.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if !statusEqual(st, back) {
		t.Fatalf("status changed through the wire:\n%s", raw)
	}
	cur, col := fromStatus(back)
	if cur == nil || cur.BlueGreen == nil || cur.Writer != nil {
		t.Fatalf("cursor payload = %+v", cur)
	}
	if !cur.Since.Equal(t0.Truncate(time.Second)) || cur.BlueGreen.SourceStart.Number != 3 ||
		cur.BlueGreen.Published[control.PgBouncerGroup{Role: control.RoleWriter}].Generation != 4 {
		t.Fatalf("cursor lost values: %+v", cur.BlueGreen)
	}
	if col.BlueGreen == nil || col.BlueGreen.Source.Start == nil || !col.BlueGreen.Source.Start.ObservedAt.Equal(sg.ObservedAt) {
		t.Fatalf("collect start lost or re-stamped: %+v", col.BlueGreen)
	}
	if col.AgentApproval == nil || col.AgentApproval.ID != "cron:x" || col.LastDeployment != "bgd-0" {
		t.Fatalf("collect = %+v", col)
	}

	// 같은 내용을 다음 tick 에 다시 만들면 status 가 같다(lastTransitionTime 을 잇는다).
	out.Transition, out.Collect = cur, col
	again, _ := toStatus(out, nil, nil, back, 7, t0.Add(time.Minute))
	if !statusEqual(back, again) {
		t.Fatal("re-rendering an unchanged decision changed the status")
	}
	// 값이 바뀌면 시각이 새로 찍힌다.
	out.Conditions[0].Status = false
	flipped, _ := toStatus(out, nil, nil, back, 7, t0.Add(time.Minute))
	if flipped.Conditions[0].LastTransitionTime.Time.Equal(back.Conditions[0].LastTransitionTime.Time) {
		t.Fatal("lastTransitionTime must move when the status flips")
	}
}

func TestReaderTrafficStatusThroughAPIServer(t *testing.T) {
	ctx := t.Context()
	cr := exampleCR(t)
	cr.Namespace = newNamespace(t, ctx, "runtime-traffic")
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	for _, enabled := range []bool{true, false, true} {
		cr.Status.Report = reportToStatus(control.Report{Groups: map[string]control.GroupReport{
			"reader-az": {Role: control.RoleReader, Name: "az", Traffic: enabled},
			"writer":    {Role: control.RoleWriter},
		}})
		if err := k8s.Status().Update(ctx, cr); err != nil {
			t.Fatal(err)
		}
		var got v1alpha1.PgBouncerAurora
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got); err != nil {
			t.Fatal(err)
		}
		groups := got.Status.Report.Groups
		if v := groups["reader-az"].Traffic; v == nil || *v != enabled {
			t.Fatalf("reader traffic missing or wrong, want %t", enabled)
		}
		if groups["writer"].Traffic != nil {
			t.Fatal("writer must not report a reader traffic gate")
		}
	}
}

func TestConditionMessageTruncated(t *testing.T) {
	long := strings.Repeat("가", maxConditionMessage) // 3바이트 문자라 바이트 수가 상한을 넘는다
	st, trimmed := toStatus(control.StatusOut{Conditions: []control.Condition{{Type: "SpecValid", Reason: "Rejected", Message: long}}},
		nil, nil, v1alpha1.PgBouncerAuroraStatus{}, 1, time.Unix(0, 0))
	msg := st.Conditions[0].Message
	// 상한 32768바이트 안의 마지막 rune 경계는 32766바이트(10922자)다. 바이트 위치로 자르면 마지막 문자가 깨진다.
	want := strings.Repeat("가", maxConditionMessage/3)
	if msg != want || len(trimmed) != 1 || trimmed[0] != "SpecValid" {
		t.Fatalf("len=%d want=%d trimmed=%v", len(msg), len(want), trimmed)
	}
}

func TestCutoverOtherContractKeepsRaw(t *testing.T) {
	raw := fmt.Sprintf(`{"contractVersion":%d}`, contract.Version+1)
	prev := v1alpha1.PgBouncerAuroraStatus{Collect: &v1alpha1.CollectStatus{AgentRollout: &v1alpha1.AgentRollout{
		ApprovalID: "a1", TargetContract: contract.Version + 1, CutoverDesired: map[string]string{"writer": raw},
	}}}
	_, col := fromStatus(prev)
	if col.AgentRollout.CutoverDesired != nil {
		t.Fatal("other-contract cutover must not be decoded")
	}
	st, _ := toStatus(control.StatusOut{Collect: col}, nil, nil, prev, 1, time.Unix(0, 0))
	if got := st.Collect.AgentRollout.CutoverDesired["writer"]; got != raw {
		t.Fatalf("raw cutover = %q", got)
	}
}

func TestCutoverRemainsFrozenAcrossManagerChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target int32
		raw    string
	}{
		{"foreign", contract.Version + 1, fmt.Sprintf(`{"contractVersion":%d,"future":true}`, contract.Version+1)},
		{"unreadable", contract.Version, `{"broken":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &v1alpha1.AgentRollout{
				ApprovalID: "a1", Policy: "rollout", Image: "agent:approved", TargetContract: tc.target,
				CutoverDesired: map[string]string{"writer": tc.raw},
			}
			st := v1alpha1.PgBouncerAuroraStatus{Collect: &v1alpha1.CollectStatus{AgentRollout: r}}
			for _, policy := range []control.UpgradePolicy{control.UpgradeRollout, control.UpgradeNone} {
				_, col := fromStatus(st)
				d := control.Decide(control.Snapshot{
					Now: time.Unix(1, 0), Collect: col, ContractVersion: contract.Version,
					Options:    control.Options{UpgradePolicy: policy, AgentImage: "agent:other"},
					Kubernetes: &control.KubernetesFacts{},
				})
				st, _ = toStatus(d.Status, d.Gate.Reasons, nil, st, 1, time.Unix(1, 0))
				if st.Collect == nil || !reflect.DeepEqual(st.Collect.AgentRollout, r) {
					t.Fatalf("policy %s lost the frozen target", policy)
				}
				if d.Workload || len(d.AgentImage)+len(d.Publish)+len(d.Cutover)+len(d.Reclaim) != 0 || d.Gate.State == control.GateOpen {
					t.Fatalf("policy %s advanced a frozen rollout: %+v", policy, d.Gate)
				}
			}
		})
	}
}

// --- readKubernetes ---

// listFailing 은 fail 이 고른 종류의 List 만 실패시키고 나머지는 그대로 읽는다.
type listFailing struct {
	client.Reader
	fail func(client.ObjectList) bool
}

func (r listFailing) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.fail(list) {
		return errors.New("cache not synced")
	}
	return r.Reader.List(ctx, list, opts...)
}

// ConfigMap·Deployment·ReplicaSet·Pod 중 어느 List 가 실패해도 nil 이다.
func TestReadKubernetesFailureIsNil(t *testing.T) {
	ctx := context.Background()
	ns := newNamespace(t, ctx, "runtime-listfail")
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	in, _ := apply.Merge(cr)
	// ReplicaSet List 는 이 CR 이 소유한 Deployment 가 있어야 불린다.
	dep := apply.Deployment(in, control.PgBouncerGroup{Role: control.RoleWriter}, "agent:v1")
	dep.OwnerReferences = []metav1.OwnerReference{apply.OwnerRef(cr)}
	if err := k8s.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}
	if f := readKubernetes(ctx, listFailing{Reader: k8s, fail: func(client.ObjectList) bool { return false }}, cr, in, nil); f == nil {
		t.Fatal("fixture must be readable when no List fails")
	}
	for _, kind := range []client.ObjectList{&corev1.ConfigMapList{}, &appsv1.DeploymentList{}, &appsv1.ReplicaSetList{}, &corev1.PodList{}} {
		want := reflect.TypeOf(kind)
		called := false
		r := listFailing{Reader: k8s, fail: func(l client.ObjectList) bool {
			if reflect.TypeOf(l) != want {
				return false
			}
			called = true
			return true
		}}
		f := readKubernetes(ctx, r, cr, in, nil)
		if !called {
			t.Errorf("%s List was not called; the fixture no longer reaches it", want.Elem().Name())
		}
		if f != nil {
			t.Errorf("a failed %s List must yield nil, got %+v", want.Elem().Name(), f)
		}
	}
}

// --- envtest: tick 한 번 ---

func exampleCR(t *testing.T) *v1alpha1.PgBouncerAurora {
	t.Helper()
	b, err := os.ReadFile("../../deploy/example-cr.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var cr v1alpha1.PgBouncerAurora
	if err := yaml.UnmarshalStrict(b, &cr); err != nil {
		t.Fatal(err)
	}
	return &cr
}

// blockingDialer 는 ctx 가 끝날 때까지 돌아오지 않는다. worker 가 손으로 넣은 cache 값을 덮지 못하게 한다.
type blockingDialer struct{}

func (blockingDialer) Dial(ctx context.Context, _ pg.DialTarget) (pg.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

type noResolver struct{}

func (noResolver) LookupHost(ctx context.Context, _ string) ([]string, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestDiscoveryCredentials(t *testing.T) {
	ctx := t.Context()
	cr := exampleCR(t)
	cr.Namespace = newNamespace(t, ctx, "runtime-credentials")
	a := &actor{m: &Manager{deps: Deps{Client: k8s}}}
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager},
		Data: map[string][]byte{
			"admin_username": []byte("console"), "admin_password": []byte("console-password"),
			"stats_username": []byte("stats"), "stats_password": []byte("stats-password"),
		},
	}
	if err := k8s.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	check := func(want observation.Credentials, wantErr error) {
		t.Helper()
		got, err := a.credentials(ctx, cr)
		if !errors.Is(err, wantErr) || got != want {
			t.Fatalf("unexpected Aurora credentials or error: %v (want error %v)", err, wantErr)
		}
	}
	check(observation.Credentials{}, errNoCredentials)
	for _, pair := range [][2]string{{"observer", ""}, {"", "db-password"}, {"observer", "db-password"}, {"observer", "rotated"}} {
		s.Data["discovery_username"], s.Data["discovery_password"] = []byte(pair[0]), []byte(pair[1])
		if err := k8s.Update(ctx, s); err != nil {
			t.Fatal(err)
		}
		if pair[0] == "" || pair[1] == "" {
			check(observation.Credentials{}, errNoCredentials)
		} else {
			check(observation.Credentials{Username: pair[0], Password: pair[1]}, nil)
		}
	}
}

func TestManagerTick(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nsSeq++
	ns := fmt.Sprintf("runtime-tick-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cr.Spec.Secrets.Manager},
		Data: map[string][]byte{"discovery_username": []byte("u"), "discovery_password": []byte("p")}}); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}

	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	c := cache.New()
	key := observation.CRKey{Namespace: ns, Name: cr.Name}
	now := clock.Now()
	writer := "orders-1"
	host := writer + "." + cr.Spec.Discovery.EndpointDomain
	c.EnsureDiscovery(key, observation.LaneSource, "", nil).Put(pg.DiscoveryRound{
		Attempt: observation.Attempt{StartedAt: now, ObservedAt: now, Checked: true},
		Success: &pg.DiscoverySuccess{Topology: observation.Topology{
			Writer: writer, WriterCount: 1, Endpoints: map[string]string{writer: host}, Port: 5432,
		}},
	})
	pk := observation.ProbeKey{Lane: observation.LaneSource, Member: writer,
		Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: host}}
	c.EnsureProbe(key, pk, writer).Put(observation.ProbeResult{StartedAt: now, ObservedAt: now, Reachable: true, Identity: writer})
	// plan 이 다루지 않는 slot 이다. Coordinator teardown 이 아니라 actor 정리의 cache.DeleteCR 만 이것을 지운다.
	c.EnsureDiscovery(key, observation.LaneTarget, "bgd-x", nil)

	opts := config.DefaultManager()
	m := New(Deps{
		Client:       k8s,
		Cache:        c,
		PG:           pg.Deps{Dialer: blockingDialer{}, Resolver: noResolver{}, Clock: clock, Rand: func() float64 { return 0 }, Timeout: time.Second, Lifetime: time.Minute},
		Clock:        clock,
		Options:      opts,
		ManagerFacts: func(context.Context) control.ManagerFacts { return control.ManagerFacts{} },
		Log:          logr.Discard(),
	})
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()

	cmName := contract.ConfigMapName(cr.Name, "writer")
	var cm corev1.ConfigMap
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: cmName}, &cm)
		if err == nil && cm.Data[contract.CurrentKey] != "" {
			break
		}
		if time.Now().After(deadline) {
			var got v1alpha1.PgBouncerAurora
			_ = k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got)
			t.Fatalf("writer config map not published (err=%v); status=%+v", err, got.Status.Conditions)
		}
		time.Sleep(20 * time.Millisecond)
	}
	d, err := contract.Decode([]byte(cm.Data[contract.CurrentKey]))
	if err != nil || d.DesiredGeneration < 1 || len(d.BackendHosts) != 1 || d.BackendHosts[0] != host {
		t.Fatalf("desired = %+v err=%v", d, err)
	}
	var got v1alpha1.PgBouncerAurora
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.ObservedGeneration != got.Generation || len(got.Status.Conditions) == 0 {
		t.Fatalf("status not committed: %+v", got.Status)
	}
	t.Logf("published generation=%d hosts=%v conditions=%d", d.DesiredGeneration, d.BackendHosts, len(got.Status.Conditions))

	// 리더 시작 때 cron 창이 이미 지났고 처리한 ID 가 없으므로 Scheduler 가 놓친 edge 하나를 복원하고,
	// actor 가 그것을 승인 status 로 커밋한 뒤 latch 를 비운다.
	for deadline := time.Now().Add(10 * time.Second); ; {
		_ = k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got)
		if c := got.Status.Collect; c != nil && c.AgentApproval != nil {
			if c.AgentApproval.ID != "cron:2026-02-28T03:00:00Z" {
				t.Fatalf("approval id = %s", c.AgentApproval.ID)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("missed cron edge was not committed: %+v", got.Status.Collect)
		}
		time.Sleep(20 * time.Millisecond)
	}
	m.mu.Lock()
	a := m.actors[key]
	m.mu.Unlock()
	for deadline := time.Now().Add(5 * time.Second); a != nil && a.latched() != nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("latch not consumed after commit: %+v", a.latched())
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not join actors after cancel")
	}
	if v := c.Load(key); len(v.Discovery) != 0 || len(v.Probes) != 0 {
		t.Fatalf("cache not cleared after actor exit: %+v", v)
	}
}

func TestReadKubernetesFacts(t *testing.T) {
	ctx := context.Background()
	nsSeq++
	ns := fmt.Sprintf("runtime-facts-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	in, _ := apply.Merge(cr)
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	reader := control.PgBouncerGroup{Role: control.RoleReader}
	gone := control.PgBouncerGroup{Role: control.RoleReader, Name: "gone"}

	pub := control.Publication{ContractVersion: contract.Version, Generation: 3, Hosts: []string{"h1"}, Port: 5432, Mode: control.ModeReload}
	d, err := apply.Desired(in, writer, pub, 3)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := contract.Encode(d)
	mk := func(name string, g control.PgBouncerGroup, owner metav1.OwnerReference, data map[string]string, ann map[string]string) {
		t.Helper()
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: apply.GroupLabels(cr.Name, g),
			OwnerReferences: []metav1.OwnerReference{owner}, Annotations: ann}, Data: data}
		if err := k8s.Create(ctx, cm); err != nil {
			t.Fatal(err)
		}
	}
	at := "2026-03-01T00:00:00.5Z"
	mine := apply.OwnerRef(cr)
	stranger := apply.OwnerRef(cr)
	stranger.UID = "other"
	mk(contract.ConfigMapName(cr.Name, "writer"), writer, mine,
		map[string]string{contract.CurrentKey: string(raw), contract.Key(contract.Version + 1): "{opaque", "unrelated": "x"},
		map[string]string{apply.PublishedAtAnnotation(contract.CurrentKey): at})
	mk(cr.Name+"-writer-copy", writer, mine, map[string]string{contract.CurrentKey: "{}"}, nil) // 이름이 다른 사본
	mk(contract.ConfigMapName(cr.Name, "reader"), reader, stranger, map[string]string{contract.CurrentKey: string(raw)}, nil)
	mk(contract.ConfigMapName(cr.Name, "reader-gone"), gone, mine, map[string]string{contract.CurrentKey: "{broken"}, nil)

	current := make(map[control.PgBouncerGroup]string)
	f := readKubernetes(ctx, k8s, cr, in, current)
	if len(current) != 1 || current[writer] != string(raw) {
		t.Fatal("only the owned, decodable current key belongs in the cutover snapshot")
	}
	if f == nil {
		t.Fatal("facts = nil")
	}
	w := f.Groups[writer].ConfigMap
	if w == nil || w.Current == nil || w.Current.Broken || w.Current.Generation != 3 || len(w.Current.Hosts) != 1 ||
		!w.Current.PublishedAt.Equal(time.Date(2026, 3, 1, 0, 0, 0, 500_000_000, time.UTC)) {
		t.Fatalf("writer facts = %+v", w)
	}
	if _, ok := w.Retained[contract.Version+1]; !ok || len(w.Retained) != 1 {
		t.Fatalf("retained = %+v", w.Retained)
	}
	if w.Current.SettingsDigest == "" || f.Groups[writer].SpecSettingsDigest != w.Current.SettingsDigest {
		t.Fatalf("digests: published %q spec %q", w.Current.SettingsDigest, f.Groups[writer].SpecSettingsDigest)
	}
	if gf, ok := f.Groups[reader]; !ok || gf.ConfigMap != nil {
		t.Fatalf("foreign-owned configmap must read as absent: %+v ok=%v", gf, ok)
	}
	g := f.Groups[gone]
	if g.ConfigMap == nil || g.ConfigMap.Current == nil || !g.ConfigMap.Current.Broken || g.SpecSettingsDigest != "" {
		t.Fatalf("group removed from spec: %+v", g)
	}
}

func TestReadWorkloadFacts(t *testing.T) {
	ctx := context.Background()
	nsSeq++
	ns := fmt.Sprintf("runtime-workload-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	in, _ := apply.Merge(cr)
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	// 정규화되지 않은 표기다. readKubernetes 는 원문을 싣고 hash 도 원문으로 다시 렌더해야 annotation 과 같다(정규화는 Snapshot 경계에서만).
	dep := apply.Deployment(in, writer, "docker.io/library/agent:v1")
	dep.OwnerReferences = []metav1.OwnerReference{apply.OwnerRef(cr)}
	if err := k8s.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}
	ctrl := true
	mkRS := func(name, rev, hash string, replicas int32, owner types.UID) *appsv1.ReplicaSet {
		t.Helper()
		labels := apply.SelectorLabels(cr.Name, writer)
		labels[appsv1.DefaultDeploymentUniqueLabelKey] = hash
		rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels,
			Annotations:     map[string]string{"deployment.kubernetes.io/revision": rev},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: dep.Name, UID: owner, Controller: &ctrl}}},
			Spec: appsv1.ReplicaSetSpec{Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: dep.Spec.Template.Spec}}}
		if err := k8s.Create(ctx, rs); err != nil {
			t.Fatal(err)
		}
		return rs
	}
	oldRS := mkRS("w-old", "1", "aaa", 1, dep.UID)
	newRS := mkRS("w-new", "2", "bbb", 2, dep.UID)
	mkRS("w-foreign", "9", "zzz", 5, "someone-else")
	mkPod := func(name string, rs *appsv1.ReplicaSet, ack string) {
		t.Helper()
		labels := apply.TemplateLabels(cr.Name, writer, false)
		labels[appsv1.DefaultDeploymentUniqueLabelKey] = rs.Labels[appsv1.DefaultDeploymentUniqueLabelKey]
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &ctrl}}},
			Spec: dep.Spec.Template.Spec}
		if ack != "" {
			p.Annotations = map[string]string{contract.AnnotationAck: ack}
		}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	mkPod("p-ok", newRS, `{"contractVersion":2,"appliedGeneration":4,"selfResumed":true}`)
	mkPod("p-version", newRS, `{"contractVersion":3,"appliedGeneration":9,"selfResumed":false,"extra":1}`)
	mkPod("p-broken", oldRS, `{not json`)
	mkPod("p-absent", oldRS, "")

	f := readKubernetes(ctx, k8s, cr, in, nil)
	if f == nil {
		t.Fatal("facts = nil")
	}
	gf := f.Groups[writer]
	df := gf.Deployment
	if df == nil || df.AgentImage != "docker.io/library/agent:v1" || df.AgentInitImage != "docker.io/library/agent:v1" || df.OldRevisionDesired != 1 {
		t.Fatalf("deployment facts = %+v", df)
	}
	if df.AgentConfigHash == "" || gf.SpecAgentConfigHash != df.AgentConfigHash {
		t.Fatalf("agent hash: deployment %q spec %q", df.AgentConfigHash, gf.SpecAgentConfigHash)
	}
	states := map[string]control.AckState{}
	for _, p := range gf.Pods {
		states[p.Name] = p.AckState
		if p.Name == "p-ok" && (p.AckGeneration != 4 || !p.SelfResumed) {
			t.Fatalf("p-ok = %+v", p)
		}
	}
	want := map[string]control.AckState{"p-ok": control.AckOK, "p-version": control.AckVersion, "p-broken": control.AckBroken, "p-absent": control.AckAbsent}
	if len(states) != 4 {
		t.Fatalf("pods = %v", states)
	}
	for n, s := range want {
		if states[n] != s {
			t.Errorf("%s: ack state %s, want %s", n, states[n], s)
		}
	}
}

// 종료 중인 Pod 에 남은 image pull 대기 상태는 그룹의 ImagePullFailing 이 아니다. 살아 있는 Pod 의 것만 센다.
func TestImagePullFailingIgnoresTerminatingPod(t *testing.T) {
	ctx := context.Background()
	ns := newNamespace(t, ctx, "runtime-pull")
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	in, _ := apply.Merge(cr)
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	dep := apply.Deployment(in, writer, "agent:v1")
	dep.OwnerReferences = []metav1.OwnerReference{apply.OwnerRef(cr)}
	if err := k8s.Create(ctx, dep); err != nil {
		t.Fatal(err)
	}
	ctrl := true
	replicas := int32(1)
	rsLabels := apply.SelectorLabels(cr.Name, writer)
	rsLabels[appsv1.DefaultDeploymentUniqueLabelKey] = "aaa"
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "w-rs", Namespace: ns, Labels: rsLabels,
		Annotations:     map[string]string{"deployment.kubernetes.io/revision": "1"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: dep.Name, UID: dep.UID, Controller: &ctrl}}},
		Spec: appsv1.ReplicaSetSpec{Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: rsLabels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: rsLabels}, Spec: dep.Spec.Template.Spec}}}
	if err := k8s.Create(ctx, rs); err != nil {
		t.Fatal(err)
	}
	mkPullFailing := func(name string, finalizers []string) *corev1.Pod {
		t.Helper()
		labels := apply.TemplateLabels(cr.Name, writer, false)
		labels[appsv1.DefaultDeploymentUniqueLabelKey] = "aaa"
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels, Finalizers: finalizers,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: &ctrl}}},
			Spec: dep.Spec.Template.Spec}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: contract.ContainerAgent,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}
		if err := k8s.Status().Update(ctx, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// finalizer 가 있어 Delete 뒤에도 deletionTimestamp 를 단 채 남는다(도달할 수 없는 노드에 남은 종료 중 Pod 와 같다).
	terminating := mkPullFailing("p-terminating", []string{"runtime.test/hold"})
	if err := k8s.Delete(ctx, terminating); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		var p corev1.Pod
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(terminating), &p); err != nil {
			return
		}
		p.Finalizers = nil
		_ = k8s.Update(ctx, &p)
	})
	f := readKubernetes(ctx, k8s, cr, in, nil)
	if f == nil || f.Groups[writer].Deployment == nil {
		t.Fatalf("facts = %+v", f)
	}
	if pods := f.Groups[writer].Pods; len(pods) != 1 || !pods[0].Deleting {
		t.Fatalf("fixture must hold one terminating pod: %+v", pods)
	}
	if f.Groups[writer].Deployment.ImagePullFailing {
		t.Fatal("the stale image pull state of a terminating pod must not mark the group as image pull failing")
	}
	// 살아 있는 Pod 의 image pull 실패는 그대로 센다.
	mkPullFailing("p-live", nil)
	f = readKubernetes(ctx, k8s, cr, in, nil)
	if f == nil || f.Groups[writer].Deployment == nil || !f.Groups[writer].Deployment.ImagePullFailing {
		t.Fatalf("a live pod waiting on its image must mark the group as image pull failing: %+v", f)
	}
}

func TestCutoverMatchesCurrent(t *testing.T) {
	g := control.PgBouncerGroup{Role: control.RoleWriter}
	pub := contract.Desired{ContractVersion: contract.Version, Group: g.String(), Role: contract.RoleWriter, DesiredGeneration: 1,
		ApplyMode: contract.ApplyReload, BackendHosts: []string{"10.0.0.1"}, BackendPort: 5432}
	fixed, err := contract.Encode(pub)
	if err != nil {
		t.Fatal(err)
	}
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Status.Collect = &v1alpha1.CollectStatus{AgentRollout: &v1alpha1.AgentRollout{
		TargetContract: contract.Version, CutoverDesired: map[string]string{g.String(): string(fixed)}}}
	other := pub
	other.BackendHosts = []string{"10.0.0.2"}
	otherRaw, _ := contract.Encode(other)
	bumped := pub
	bumped.DesiredGeneration = 2
	bumpedRaw, _ := contract.Encode(bumped)

	for _, c := range []struct {
		name string
		data map[string]string
		want bool
	}{
		{"same", map[string]string{contract.CurrentKey: string(fixed)}, true},
		{"absent", map[string]string{}, false},
		{"different hosts", map[string]string{contract.CurrentKey: string(otherRaw)}, false},
		{"different generation", map[string]string{contract.CurrentKey: string(bumpedRaw)}, false},
		{"broken", map[string]string{contract.CurrentKey: "{"}, false},
	} {
		if got := cutoverMatches(cr, g, &corev1.ConfigMap{Data: c.data}); got != c.want {
			t.Fatalf("%s: got %v", c.name, got)
		}
	}
	cr.Status.Collect.AgentRollout.TargetContract = contract.Version + 1
	if cutoverMatches(cr, g, &corev1.ConfigMap{Data: map[string]string{contract.CurrentKey: string(fixed)}}) {
		t.Fatal("a different target contract must not match")
	}
}

// 닫힌 그룹의 게시(빈 목록)는 깨진 key 가 아니다. 쓴 그대로 다시 읽혀야 다음 tick 이 같은 세대로 본다.
func TestClosedGroupPublicationReadsBack(t *testing.T) {
	cr := exampleCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"az": {}}
	in, rejects := apply.Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	g := control.PgBouncerGroup{Role: control.RoleReader, Name: "az"}
	d, err := apply.Desired(in, g, control.Publication{ContractVersion: contract.Version, Port: 5432, Mode: control.ModeReload}, 4)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := contract.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	facts, digest := configMapFacts(&corev1.ConfigMap{Data: map[string]string{contract.CurrentKey: string(raw)}}, in, g)
	cur := facts.Current
	if cur == nil || cur.Broken || len(cur.Hosts) != 0 || cur.Generation != 4 || cur.Port != 5432 || cur.SettingsDigest != digest {
		t.Fatalf("closed publication read back as %+v (spec digest %q)", cur, digest)
	}
}

func TestCutoverFreezesPublishedSettings(t *testing.T) {
	cr := exampleCR(t)
	in, rejects := apply.Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	g := control.PgBouncerGroup{Role: control.RoleWriter}
	old := contract.Desired{
		ContractVersion: contract.Version, DesiredGeneration: 7, Role: contract.RoleWriter, Group: g.String(),
		BackendHosts: []string{"db.example.org"}, BackendPort: 5432, ApplyMode: contract.ApplyReload,
		Settings:  map[string]string{"pool_mode": "session"},
		Databases: map[string]map[string]string{"orders": {"dbname": "previous"}},
		Users:     map[string]map[string]string{"app": {"pool_size": "4"}},
	}
	raw, err := contract.Encode(old)
	if err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{Data: map[string]string{contract.CurrentKey: string(raw)}}
	facts, digest := configMapFacts(cm, in, g)
	if facts.Current.SettingsDigest == digest {
		t.Fatal("expected a pending spec change")
	}
	s := control.Snapshot{
		Now: time.Unix(1, 0), ContractVersion: contract.Version,
		Options: control.Options{UpgradePolicy: control.UpgradeRollout},
		Collect: control.Collect{AgentRollout: &control.AgentRollout{
			ApprovalID: "a1", TargetContract: contract.Version, Image: "agent:next", Policy: control.UpgradeRollout,
		}},
		Kubernetes: &control.KubernetesFacts{Groups: map[control.PgBouncerGroup]control.GroupFacts{
			g: {Deployment: &control.DeploymentFacts{}, ConfigMap: facts, SpecSettingsDigest: digest,
				Pods: []control.PodFacts{{AckState: control.AckBroken}}},
		}},
	}
	d := control.Decide(s)
	current := map[control.PgBouncerGroup]string{g: cm.Data[contract.CurrentKey]}
	fixed, err := fixCutover(in, d.Status.Collect.AgentRollout, cr.Status, current)
	if err != nil {
		t.Fatal(err)
	}
	cr.Status, _ = toStatus(d.Status, d.Gate.Reasons, fixed, cr.Status, 1, s.Now)
	if !cutoverMatches(cr, g, cm) || string(fixed[g]) != string(raw) {
		t.Fatal("cutover differs from published generation 7")
	}
	_, s.Collect = fromStatus(cr.Status)
	gf := s.Kubernetes.Groups[g]
	gf.CutoverMatchesCurrent = cutoverMatches(cr, g, cm)
	s.Kubernetes.Groups[g] = gf
	if next := control.Decide(s); next.AgentImage[g] != "agent:next" {
		t.Fatalf("approved image did not advance: %v", next.Gate)
	}
	old.Users["app"]["pool_size"] = "8"
	changed, err := contract.Encode(old)
	if err != nil {
		t.Fatal(err)
	}
	cm.Data[contract.CurrentKey] = string(changed)
	current[g] = string(changed)
	replayed, err := fixCutover(in, s.Collect.AgentRollout, cr.Status, current)
	if err != nil || string(replayed[g]) != string(raw) {
		t.Fatalf("restarted manager replaced the approved payload: %v", err)
	}
	if cutoverMatches(cr, g, cm) {
		t.Fatal("a same-generation change after approval must still conflict")
	}
}

func TestRDSForRegistration(t *testing.T) {
	v := func(latest, last uint64) *observation.RDS {
		r := &observation.RDS{LatestAttempt: observation.RDSRound{Registration: latest}}
		if last != 0 {
			r.LastSuccess = &observation.RDSRound{Registration: last}
		}
		return r
	}
	if rdsFor(v(1, 1), 2) != nil {
		t.Fatal("a latest attempt of another registration must not enter the snapshot")
	}
	if got := rdsFor(v(2, 1), 2); got == nil || got.LastSuccess != nil {
		t.Fatalf("a last success of another registration must be cleared: %+v", got)
	}
	if got := rdsFor(v(2, 2), 2); got == nil || got.LastSuccess == nil {
		t.Fatalf("matching registration must pass: %+v", got)
	}
	if rdsFor(v(1, 1), 0) != nil || rdsFor(nil, 1) != nil {
		t.Fatal("no worker or no slot means no RDS")
	}
}

func TestRefresherSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nsSeq++
	ns := fmt.Sprintf("runtime-status-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orders-writer-0",
		Labels:      map[string]string{apply.LabelCR: cr.Name, apply.LabelRole: "writer"},
		Annotations: map[string]string{contract.AnnotationState: `{"raw":1}`, contract.AnnotationStats: "s"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "x"}}}}
	if err := k8s.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	r := &Refresher{Reader: k8s, Namespace: ns, Interval: time.Second, Clock: clock}
	rec := httptest.NewRecorder()
	StatusHandler(r).ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if r.Snapshot() != nil || rec.Code != 503 {
		t.Fatalf("before the first refresh: snapshot=%v code=%d", r.Snapshot(), rec.Code)
	}
	go func() { _ = r.Start(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for r.Snapshot() == nil {
		if time.Now().After(deadline) {
			t.Fatal("no snapshot")
		}
		time.Sleep(10 * time.Millisecond)
	}
	first := r.Snapshot()
	if len(first.Items) != 1 || len(first.Items[0].Pods) != 1 || first.Items[0].Pods[0].State != `{"raw":1}` || first.Items[0].Pods[0].Role != "writer" {
		t.Fatalf("snapshot = %+v", first)
	}
	rec = httptest.NewRecorder()
	StatusHandler(r).ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"TakenAt"`) {
		t.Fatalf("status handler = %d %s", rec.Code, rec.Body.String())
	}
	// 다음 주기의 새 snapshot 이 이전에 읽은 값을 바꾸지 않는다.
	pod.Annotations[contract.AnnotationStats] = "changed"
	if err := k8s.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	waitPendingTimer(t, clock)
	clock.Advance(time.Second)
	for deadline := time.Now().Add(5 * time.Second); r.Snapshot() == first; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("snapshot not replaced")
		}
	}
	if first.Items[0].Pods[0].Stats != "s" {
		t.Fatal("a replaced snapshot mutated an earlier read")
	}
}

func waitPendingTimer(t *testing.T, c *clocktest.FakeClock) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); c.Pending() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no timer armed")
		}
	}
}

// 리더 시작 때 이미 있던 CR 중 upgradeWindow 가 빈 것은 startup edge 하나를 받아 승인 status 로 커밋한다.
func TestStartupEdgeForCRWithoutWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nsSeq++
	ns := fmt.Sprintf("runtime-startup-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	cr.Spec.Agent.UpgradeWindow = ""
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	clock := clocktest.New(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	m := New(Deps{
		Client: k8s, Cache: cache.New(),
		PG:           pg.Deps{Dialer: blockingDialer{}, Resolver: noResolver{}, Clock: clock, Rand: func() float64 { return 0 }, Timeout: time.Second, Lifetime: time.Minute},
		Clock:        clock,
		Options:      config.DefaultManager(),
		ManagerFacts: func(context.Context) control.ManagerFacts { return control.ManagerFacts{} },
		Log:          logr.Discard(),
	})
	m.deps.Options.WatchNamespace = ns
	done := make(chan error, 1)
	go func() { done <- m.Start(ctx) }()
	var got v1alpha1.PgBouncerAurora
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		_ = k8s.Get(ctx, client.ObjectKeyFromObject(cr), &got)
		if c := got.Status.Collect; c != nil && c.AgentApproval != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("startup edge not committed: %+v", got.Status.Collect)
		}
	}
	if id := got.Status.Collect.AgentApproval.ID; id != "startup:2026-03-01T00:00:00Z" {
		t.Fatalf("approval id = %s", id)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// 관측 cache 의 모든 field 가 Snapshot 에 실린다. View 에 field 가 늘었는데 observed 를 고치지 않으면 실패한다.
// (Metadata 가 빠져 Blue/Green 이 운영에서 한 번도 열리지 않던 결함의 재발 방지)
func TestObservedCarriesEveryViewField(t *testing.T) {
	v := cache.View{
		Discovery: map[observation.Lane]observation.Discovery{observation.LaneSource: {}},
		Probes:    map[observation.ProbeKey]observation.Probe{{}: {}},
		Metadata:  &observation.Metadata{},
		RDS:       &observation.RDS{LatestAttempt: observation.RDSRound{Registration: 1}},
	}
	rv := reflect.ValueOf(v)
	for i := 0; i < rv.NumField(); i++ {
		if rv.Field(i).IsZero() {
			t.Fatalf("fixture must set View.%s", rv.Type().Field(i).Name)
		}
	}
	var s control.Snapshot
	observed(&s, v, 1)
	sv := reflect.ValueOf(s)
	for i := 0; i < rv.NumField(); i++ {
		name := rv.Type().Field(i).Name
		f := sv.FieldByName(name)
		if !f.IsValid() {
			t.Fatalf("Snapshot has no field %s", name)
		}
		if f.IsZero() {
			t.Fatalf("View.%s does not reach the Snapshot", name)
		}
	}
}

// tick 하나의 panic 은 그 CR 만 늦게 다시 보게 하고 프로세스를 끝내지 않는다.
func TestSafeTickRecoversPanic(t *testing.T) {
	m := &Manager{deps: Deps{Log: logr.Discard()}} // Client 가 nil 이라 tick 첫 줄에서 panic 한다
	a := &actor{m: m, key: observation.CRKey{Namespace: "db", Name: "orders"}}
	next, stop := a.safeTick(context.Background())
	if stop || next != panicBackoff {
		t.Fatalf("panic tick = (%v, %v), want (%v, false)", next, stop, panicBackoff)
	}
}

// 표시 내용이 같으면 lastObserved 를 고정해 status 가 tick 마다 달라지지 않게 한다. 내용이 바뀌거나 heartbeat 가
// 지나면 새 시각을 쓴다.
func TestLastObservedHeldWhileReportUnchanged(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	out := control.StatusOut{Report: control.Report{Writer: "w", Gate: control.GateOpen, LastObserved: t0}}
	first, _ := toStatus(out, nil, nil, v1alpha1.PgBouncerAuroraStatus{}, 1, t0)

	out.Report.LastObserved = t0.Add(time.Second)
	same, _ := toStatus(out, nil, nil, first, 1, t0.Add(time.Second))
	if !statusEqual(first, same) {
		t.Fatalf("an unchanged report must keep the status identical: %v -> %v", first.Report.LastObserved, same.Report.LastObserved)
	}

	out.Report.Writer = "w2"
	changed, _ := toStatus(out, nil, nil, first, 1, t0.Add(time.Second))
	if !changed.Report.LastObserved.Time.Equal(t0.Add(time.Second)) {
		t.Fatalf("a changed report must carry the new time: %v", changed.Report.LastObserved)
	}

	out.Report.Writer = "w"
	out.Report.LastObserved = t0.Add(reportHeartbeat)
	beat, _ := toStatus(out, nil, nil, first, 1, t0.Add(reportHeartbeat))
	if !beat.Report.LastObserved.Time.Equal(t0.Add(reportHeartbeat)) {
		t.Fatalf("the heartbeat must refresh the time: %v", beat.Report.LastObserved)
	}
}

// source lane 의 slot 이 다시 만들어지면(자격·대상 변경) generation 번호가 처음부터 다시 센다. 번호가 직전에 본 것과
// 같아도 관측 시각이 다르면 다른 generation 이므로 FirstSeen 을 갱신한다.
func TestFirstSeenFollowsRecreatedDiscoverySlot(t *testing.T) {
	a := newActor(&Manager{}, observation.CRKey{Name: "x"})
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	first := func(at time.Time, readers ...string) map[observation.Lane]observation.Discovery {
		return map[observation.Lane]observation.Discovery{observation.LaneSource: {Current: &observation.Generation{
			Number: 1, ObservedAt: at, Source: observation.GenerationLive,
			Topology: observation.Topology{Writer: "w", Readers: readers},
		}}}
	}
	a.updateFirstSeen(first(t0, "r1"))
	// 새 slot 의 첫 성공이다. 번호는 옛 slot 의 것과 같은 1 이고 r1 이 빠지고 r2 가 들어왔다.
	a.updateFirstSeen(first(t0.Add(time.Minute), "r2"))
	if _, ok := a.firstSeen["r1"]; ok {
		t.Fatalf("a member gone in the new generation stayed: %v", a.firstSeen)
	}
	if got, ok := a.firstSeen["r2"]; !ok || !got.Equal(t0.Add(time.Minute)) {
		t.Fatalf("a member new in the new generation was not recorded: %v", a.firstSeen)
	}
	if got := a.firstSeen["w"]; !got.Equal(t0) {
		t.Fatalf("a member seen in both generations lost its first time: %v", a.firstSeen)
	}
}
