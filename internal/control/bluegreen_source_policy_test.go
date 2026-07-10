package control

import "testing"

func TestSource1SuspicionPolicy(t *testing.T) {
	tests := []struct {
		name      string
		source0   bool
		source1   bool
		override  bool
		wantAllow bool
	}{
		{name: "source0 usable blocks in normal mode", source0: true, source1: true, override: false, wantAllow: false},
		{name: "POC override allows source1", source0: true, source1: true, override: true, wantAllow: true},
		{name: "source0 unavailable falls back to source1", source0: false, source1: true, override: false, wantAllow: true},
		{name: "no source1 signal stays closed", source0: false, source1: false, override: true, wantAllow: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := source1SuspicionAllowed(tt.source0, tt.source1, tt.override); got != tt.wantAllow {
				t.Fatalf("source1SuspicionAllowed(%v, %v, %v) = %v, want %v", tt.source0, tt.source1, tt.override, got, tt.wantAllow)
			}
		})
	}
}
