package logging

import (
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

func TestPrettyEncoderEventLine(t *testing.T) {
	enc := newPrettyEncoder()
	// context fields, as WithValues would add them
	enc.AddString("namespace", "db-prod")
	enc.AddString("cr", "cs-agent")

	ts, err := time.Parse(time.RFC3339Nano, "2026-07-05T15:20:00.482Z")
	if err != nil {
		t.Fatal(err)
	}
	entry := zapcore.Entry{
		Level:      zapcore.InfoLevel,
		Time:       ts.Local(),
		LoggerName: "scheduler.discovery",
		Message:    "failover: writer pg-poc-0 -> pg-poc-1 (was reader); cluster 1w/0r",
	}
	buf, err := enc.EncodeEntry(entry, []zapcore.Field{
		{Key: "duration", Type: zapcore.StringType, String: "41ms"},
		{Key: "reason", Type: zapcore.StringType, String: ""}, // empty -> dropped
	})
	if err != nil {
		t.Fatal(err)
	}
	got := buf.String()

	if strings.Contains(got, "namespace") {
		t.Errorf("namespace should be suppressed on the line, got: %q", got)
	}
	if !strings.Contains(got, "[cs-agent]") {
		t.Errorf("cr should lead in brackets, got: %q", got)
	}
	if !strings.Contains(got, "scheduler.discovery") {
		t.Errorf("logger name missing, got: %q", got)
	}
	if !strings.Contains(got, "INFO") {
		t.Errorf("level label missing, got: %q", got)
	}
	if !strings.Contains(got, "duration=41ms") {
		t.Errorf("call-site field missing, got: %q", got)
	}
	if strings.Contains(got, "reason=") {
		t.Errorf("empty field should be dropped, got: %q", got)
	}
	if !strings.HasSuffix(got, "\n") {
		t.Errorf("line must end with newline, got: %q", got)
	}
	t.Logf("rendered: %s", strings.TrimRight(got, "\n"))
}

func TestNormalizeFallsBackToPretty(t *testing.T) {
	cases := map[string]string{
		"json":    FormatJSON,
		" JSON ":  FormatJSON,
		"pretty":  FormatPretty,
		"":        FormatPretty,
		"bogus":   FormatPretty,
		"Pretty ": FormatPretty,
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Fatalf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewSelectsEncoderAndLevel(t *testing.T) {
	// The logr contract we care about: devel exposes V(1), production does not,
	// and an unknown format still yields a working (pretty) logger.
	if log := New("bogus", true); !log.V(1).Enabled() {
		t.Fatalf("devel mode must enable V(1)")
	}
	if log := New("json", false); log.V(1).Enabled() {
		t.Fatalf("production mode must not enable V(1)")
	}
	if log := New("json", false); !log.Enabled() {
		t.Fatalf("info level must stay enabled")
	}
}
