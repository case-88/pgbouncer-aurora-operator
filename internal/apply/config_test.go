package apply

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	controlpkg "github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type countingClient struct {
	client.Client
	updates int
}

func (c *countingClient) Update(ctx context.Context, object client.Object, options ...client.UpdateOption) error {
	c.updates++
	return c.Client.Update(ctx, object, options...)
}

func owner() *v1alpha1.PgBouncerAurora {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Name = "pg"
	resource.Namespace = "db"
	return resource
}

func managerSecret() contract.ManagerSecret {
	return contract.ManagerSecret{
		DiscoveryUsername: "mon", DiscoveryPassword: "x",
		AdminUsername: "pgb_admin", AdminPassword: "x",
	}
}

func TestEffectiveAgentImage(t *testing.T) {
	a := &WriterApplier{AgentImage: "operator:1"}
	o := owner()
	if got := a.EffectiveAgentImage(o); got != "operator:1" {
		t.Fatalf("unset must fall back to the operator image, got %q", got)
	}
	o.Spec.Agent.Image = "pinned:2"
	if got := a.EffectiveAgentImage(o); got != "pinned:2" {
		t.Fatalf("spec.agent.image must win, got %q", got)
	}
}

func TestEnsureDeploymentIsIdempotentAcrossSmartSelection(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	base := fake.NewClientBuilder().WithScheme(scheme).Build()
	cl := &countingClient{Client: base}
	applier := &WriterApplier{Client: cl}
	resource := owner()
	ctx := context.Background()

	if err := applier.ensureDeployment(ctx, resource, "agent:new", "config:new", true); err != nil {
		t.Fatal(err)
	}
	if err := applier.ensureDeployment(ctx, resource, "agent:new", "config:new", false); err != nil {
		t.Fatal(err)
	}
	if cl.updates != 0 {
		t.Fatalf("same rendered writer must not update on the second reconcile, got %d updates", cl.updates)
	}
	var deployment appsv1.Deployment
	if err := cl.Get(ctx, client.ObjectKey{Name: render.WriterName(resource), Namespace: resource.Namespace}, &deployment); err != nil {
		t.Fatal(err)
	}
	if deployment.Annotations[writerHashAnnotation] == "" {
		t.Fatal("writer hash annotation is missing")
	}
}

func slot(host string, mode contract.ApplyMode) controlpkg.WriterTarget {
	return controlpkg.WriterTarget{
		Known: true, Host: host, Port: 5432,
		ApplyMode: mode, KillPolicy: contract.KillPolicyActive,
		PausePhaseTimeoutMillis: 15, TimeoutSeconds: 30,
	}
}

func TestBuildWriterDesiredConfigMapFirstPublishIsGenerationOne(t *testing.T) {
	cm, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	desired, err := contract.ParseDesiredConfig([]byte(cm.Data[contract.DesiredConfigMapDesiredKey]))
	if err != nil {
		t.Fatalf("published desired must parse: %v", err)
	}
	if desired.DesiredGeneration != 1 || desired.ExpectedBackendHost != "pg-0.x.rds" {
		t.Fatalf("desired = %+v", desired)
	}
	ini := cm.Data[contract.DesiredConfigMapPGBouncerINIKey]
	for _, want := range []string{"host=pg-0.x.rds", "unix_socket_dir = /var/run/pgbouncer", "admin_users = pgb_admin", "auth_file = /etc/pgbouncer/generated/userlist.txt"} {
		if !strings.Contains(ini, want) {
			t.Fatalf("ini missing %q:\n%s", want, ini)
		}
	}
	if cm.Name != "pg-writer" {
		t.Fatalf("name = %s", cm.Name)
	}
}

func TestBuildWriterDesiredConfigMapIsIdempotentOnSameBackend(t *testing.T) {
	first, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	_, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), first, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Fatalf("same backend must not republish")
	}
}

func TestBuildWriterDesiredConfigMapRepublishesOnTuningChange(t *testing.T) {
	first, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	// Same INI, host, and apply mode, but a different drain window — the agent
	// acts on this, so it must advance the generation, not be suppressed.
	tuned := slot("pg-0.x.rds", contract.ApplyModeReload)
	tuned.DrainMillis = 42
	second, changed, err := BuildWriterDesiredConfigMap(owner(), tuned, managerSecret(), first, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatalf("a drain-window change must republish")
	}
	desired, err := contract.ParseDesiredConfig([]byte(second.Data[contract.DesiredConfigMapDesiredKey]))
	if err != nil {
		t.Fatal(err)
	}
	if desired.DrainMillis != 42 || desired.DesiredGeneration != 2 {
		t.Fatalf("republished desired must carry the new tuning and next generation: %+v", desired)
	}
}

func TestBuildWriterDesiredConfigMapBumpsGenerationOnHostChange(t *testing.T) {
	first, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	second, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", contract.ApplyModePauseKillReloadResume), managerSecret(), first, contract.CurrentContractVersion)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	desired, err := contract.ParseDesiredConfig([]byte(second.Data[contract.DesiredConfigMapDesiredKey]))
	if err != nil {
		t.Fatal(err)
	}
	if desired.DesiredGeneration != 2 || desired.ApplyMode != contract.ApplyModePauseKillReloadResume {
		t.Fatalf("desired = %+v", desired)
	}
}

func TestBuildWriterDesiredConfigMapSuppressesOnlySettledPauseMode(t *testing.T) {
	first, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	switched, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", contract.ApplyModePauseKillReloadResume), managerSecret(), first, contract.CurrentContractVersion)
	if err != nil || !changed {
		t.Fatalf("failover switch changed=%v err=%v", changed, err)
	}
	settled, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", contract.ApplyModeReload), managerSecret(), switched, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	if changed || settled != switched {
		t.Fatalf("mode-only settle must retain the failover generation (changed=%v)", changed)
	}
	settledAgain, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", contract.ApplyModeReload), managerSecret(), settled, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	if changed || settledAgain != switched {
		t.Fatalf("identical settle passes must not flap into a publish (changed=%v)", changed)
	}

	tuned := slot("pg-1.x.rds", contract.ApplyModeReload)
	tuned.DrainMillis = 42
	updated, changed, err := BuildWriterDesiredConfigMap(owner(), tuned, managerSecret(), settled, contract.CurrentContractVersion)
	if err != nil || !changed {
		t.Fatalf("same-host tuning change changed=%v err=%v", changed, err)
	}
	desired, err := contract.ParseDesiredConfig([]byte(updated.Data[contract.DesiredConfigMapDesiredKey]))
	if err != nil {
		t.Fatal(err)
	}
	if desired.DesiredGeneration != 3 || desired.ApplyMode != contract.ApplyModeReload || desired.DrainMillis != 42 {
		t.Fatalf("real change must publish generation 3, got %+v", desired)
	}
}

func TestBuildWriterDesiredConfigMapNeverSuppressesControlModesOrEscalation(t *testing.T) {
	tests := []struct {
		name     string
		previous contract.ApplyMode
		desired  contract.ApplyMode
		changed  bool
	}{
		{name: "escalation", previous: contract.ApplyModeReload, desired: contract.ApplyModePauseKillReloadResume, changed: true},
		{name: "pause reload settle", previous: contract.ApplyModePauseReloadResume, desired: contract.ApplyModeReload, changed: false},
		{name: "hold", previous: contract.ApplyModePauseKillReloadResume, desired: contract.ApplyModePauseKillReloadHold, changed: true},
		{name: "resume", previous: contract.ApplyModePauseKillReloadHold, desired: contract.ApplyModeResume, changed: true},
		{name: "reload after resume", previous: contract.ApplyModeResume, desired: contract.ApplyModeReload, changed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", tt.previous), managerSecret(), nil, contract.CurrentContractVersion)
			if err != nil {
				t.Fatal(err)
			}
			_, changed, err := BuildWriterDesiredConfigMap(owner(), slot("pg-1.x.rds", tt.desired), managerSecret(), current, contract.CurrentContractVersion)
			if err != nil {
				t.Fatal(err)
			}
			if changed != tt.changed {
				t.Fatalf("changed=%v, want %v for %s -> %s", changed, tt.changed, tt.previous, tt.desired)
			}
		})
	}
}

func TestBuildWriterDesiredConfigMapDeescalationStillPublishesOtherChanges(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*v1alpha1.PgBouncerAurora, *controlpkg.WriterTarget)
	}{
		{name: "drain", mutate: func(_ *v1alpha1.PgBouncerAurora, target *controlpkg.WriterTarget) { target.DrainMillis = 42 }},
		{name: "pause phase timeout", mutate: func(_ *v1alpha1.PgBouncerAurora, target *controlpkg.WriterTarget) {
			target.PausePhaseTimeoutMillis = 16
		}},
		{name: "kill policy", mutate: func(_ *v1alpha1.PgBouncerAurora, target *controlpkg.WriterTarget) {
			target.KillPolicy = contract.KillPolicyNone
		}},
		{name: "timeout", mutate: func(_ *v1alpha1.PgBouncerAurora, target *controlpkg.WriterTarget) { target.TimeoutSeconds = 31 }},
		{name: "pool mode", mutate: func(resource *v1alpha1.PgBouncerAurora, _ *controlpkg.WriterTarget) {
			resource.Spec.PgBouncer.Config.PgBouncer = map[string]string{"pool_mode": string(contract.PoolModeSession)}
		}},
		{name: "ini", mutate: func(resource *v1alpha1.PgBouncerAurora, _ *controlpkg.WriterTarget) {
			resource.Spec.PgBouncer.Config.PgBouncer = map[string]string{"max_client_conn": "200"}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resource := owner()
			current, _, err := BuildWriterDesiredConfigMap(resource, slot("pg-1.x.rds", contract.ApplyModePauseKillReloadResume), managerSecret(), nil, contract.CurrentContractVersion)
			if err != nil {
				t.Fatal(err)
			}
			target := slot("pg-1.x.rds", contract.ApplyModeReload)
			tt.mutate(resource, &target)
			_, changed, err := BuildWriterDesiredConfigMap(resource, target, managerSecret(), current, contract.CurrentContractVersion)
			if err != nil {
				t.Fatal(err)
			}
			if !changed {
				t.Fatalf("%s change must publish", tt.name)
			}
		})
	}
}

func TestBuildReaderDesiredConfigMapSuppressesSettledPauseMode(t *testing.T) {
	first, _, err := BuildReaderDesiredConfigMap(owner(), "pg-1", slot("pg-1.x.rds", contract.ApplyModePauseKillReloadResume), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	settled, changed, err := BuildReaderDesiredConfigMap(owner(), "pg-1", slot("pg-1.x.rds", contract.ApplyModeReload), managerSecret(), first, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	if changed || settled != first {
		t.Fatalf("reader mode-only settle must retain the current generation (changed=%v)", changed)
	}
}

func TestBuildWriterDesiredConfigMapKeepsCurrentWhenUnknown(t *testing.T) {
	first, _, err := BuildWriterDesiredConfigMap(owner(), slot("pg-0.x.rds", contract.ApplyModeReload), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	got, changed, err := BuildWriterDesiredConfigMap(owner(), controlpkg.WriterTarget{}, managerSecret(), first, contract.CurrentContractVersion)
	if err != nil || changed || got != first {
		t.Fatalf("unknown slot must keep last published config (changed=%v)", changed)
	}
	if host := CurrentWriterBackendHost(first); host != "pg-0.x.rds" {
		t.Fatalf("current host = %q", host)
	}
}

// Monolithic users often declare many concrete databases instead of the "*"
// wildcard; a writer switch must move every one of them to the new backend.
func TestBuildWriterDesiredConfigMapForcesHostOnEveryDatabaseEntry(t *testing.T) {
	resource := owner()
	resource.Spec.PgBouncer.Config.Databases = map[string]map[string]string{
		"app":     {"pool_size": "50"},
		"billing": {},
		"report":  {"host": "user-supplied-host", "port": "9999"},
	}
	cm, _, err := BuildWriterDesiredConfigMap(resource, slot("pg-1.x.rds", contract.ApplyModePauseKillReloadResume), managerSecret(), nil, contract.CurrentContractVersion)
	if err != nil {
		t.Fatal(err)
	}
	ini := cm.Data[contract.DesiredConfigMapPGBouncerINIKey]
	if got := strings.Count(ini, "host=pg-1.x.rds"); got != 3 {
		t.Fatalf("every database entry must carry the writer backend host, got %d:\n%s", got, ini)
	}
	if strings.Contains(ini, "user-supplied-host") || strings.Contains(ini, "9999") {
		t.Fatalf("user-supplied host/port must be overridden:\n%s", ini)
	}
}
