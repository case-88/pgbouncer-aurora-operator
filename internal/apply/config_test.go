package apply

import (
	"strings"
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	controlpkg "github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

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
	a := &FixedWriterApplier{AgentImage: "operator:1"}
	o := owner()
	if got := a.EffectiveAgentImage(o); got != "operator:1" {
		t.Fatalf("unset must fall back to the operator image, got %q", got)
	}
	o.Spec.Agent.Image = "pinned:2"
	if got := a.EffectiveAgentImage(o); got != "pinned:2" {
		t.Fatalf("spec.agent.image must win, got %q", got)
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
