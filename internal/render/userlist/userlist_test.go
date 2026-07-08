package userlist

import (
	"strings"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func internalSecret() contract.InternalControlSecret {
	return contract.InternalControlSecret{
		AdminUsers: []contract.SecretUser{{Username: "pgb_admin", Password: "adm"}},
		StatsUsers: []contract.SecretUser{{Username: "pgb_stats", Password: "st"}},
	}
}

func TestRenderAppendsInternalUsersAfterAppContent(t *testing.T) {
	out, err := Render("\"svc\" \"pw\"\n", internalSecret())
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	want := "\"svc\" \"pw\"\n\"pgb_admin\" \"adm\"\n\"pgb_stats\" \"st\"\n"
	if out != want {
		t.Fatalf("Render() = %q, want %q", out, want)
	}
}

func TestRenderRejectsConflictingDuplicate(t *testing.T) {
	_, err := Render("\"pgb_admin\" \"different\"\n", internalSecret())
	if err == nil || !strings.Contains(err.Error(), "different password") {
		t.Fatalf("expected conflict error, got %v", err)
	}
}

func TestRenderSkipsExactDuplicate(t *testing.T) {
	out, err := Render("\"pgb_admin\" \"adm\"\n", internalSecret())
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if strings.Count(out, "pgb_admin") != 1 {
		t.Fatalf("expected single pgb_admin entry, got %q", out)
	}
}

func TestRenderHandlesEmptyAppUserlistAndComments(t *testing.T) {
	out, err := Render("; comment\n\n", internalSecret())
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if !strings.HasPrefix(out, "; comment\n") {
		t.Fatalf("app content must be preserved, got %q", out)
	}
}

func TestRenderRejectsMalformedAppLine(t *testing.T) {
	_, err := Render("svc pw\n", internalSecret())
	if err == nil {
		t.Fatalf("expected malformed line error")
	}
}

func TestRenderEscapesEmbeddedQuotes(t *testing.T) {
	secret := contract.InternalControlSecret{
		AdminUsers: []contract.SecretUser{{Username: "adm", Password: `p"w`}},
	}
	out, err := Render("", secret)
	if err != nil {
		t.Fatalf("Render() error = %v", err)
	}
	if !strings.Contains(out, `"p""w"`) {
		t.Fatalf("expected doubled quote escaping, got %q", out)
	}
}
