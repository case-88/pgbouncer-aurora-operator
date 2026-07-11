package agent

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func TestStartupGenerationSeedSafety(t *testing.T) {
	tests := []struct {
		name string
		mode contract.ApplyMode
		want bool
	}{
		{name: "reload", mode: contract.ApplyModeReload, want: true},
		{name: "pause reload resume", mode: contract.ApplyModePauseReloadResume, want: true},
		{name: "pause kill reload resume", mode: contract.ApplyModePauseKillReloadResume, want: true},
		{name: "resume", mode: contract.ApplyModeResume, want: true},
		{name: "hold", mode: contract.ApplyModePauseKillReloadHold, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := startupGenerationCanBeSeeded(tt.mode); got != tt.want {
				t.Fatalf("startupGenerationCanBeSeeded(%q) = %v, want %v", tt.mode, got, tt.want)
			}
		})
	}
}

func TestRunInitSeedsOnlyCompletedStartupState(t *testing.T) {
	for _, tt := range []struct {
		name       string
		mode       contract.ApplyMode
		wantMarker bool
	}{
		{name: "reload", mode: contract.ApplyModeReload, wantMarker: true},
		{name: "hold", mode: contract.ApplyModePauseKillReloadHold, wantMarker: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			desiredDir := t.TempDir()
			generatedDir := t.TempDir()
			desired, err := contract.EncodeDesiredConfig(contract.DesiredConfig{
				DesiredGeneration:   7,
				ApplyMode:           tt.mode,
				TimeoutSeconds:      30,
				PoolMode:            contract.PoolModeTransaction,
				KillPolicy:          contract.KillPolicyActive,
				ExpectedBackendHost: "pg-a.example",
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(desiredDir, contract.DesiredConfigMapPGBouncerINIKey), []byte("[pgbouncer]\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(desiredDir, contract.DesiredConfigMapDesiredKey), desired, 0o644); err != nil {
				t.Fatal(err)
			}
			opts := Options{
				DesiredDir:       desiredDir,
				PGBouncerINIPath: filepath.Join(generatedDir, "pgbouncer.ini"),
			}

			if err := runInit(context.Background(), opts, logr.Discard()); err != nil {
				t.Fatal(err)
			}
			marker, err := os.ReadFile(generationMarkerPath(opts))
			if tt.wantMarker {
				if err != nil || string(marker) != "7" {
					t.Fatalf("startup marker = %q, err=%v", marker, err)
				}
				return
			}
			if !os.IsNotExist(err) {
				t.Fatalf("hold must not seed an applied marker: marker=%q err=%v", marker, err)
			}
		})
	}
}
