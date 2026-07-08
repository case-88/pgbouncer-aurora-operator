package admin

import "testing"

func TestKillClientSupported(t *testing.T) {
	cases := []struct {
		major, minor int
		want         bool
	}{
		{1, 24, true},  // exact introduction release
		{1, 25, true},  // newer minor
		{2, 0, true},   // newer major
		{1, 23, false}, // one minor short
		{1, 0, false},  // much older
		{0, 99, false}, // pre-1.x
	}
	for _, tc := range cases {
		if got := killClientSupported(tc.major, tc.minor); got != tc.want {
			t.Errorf("killClientSupported(%d,%d)=%v, want %v", tc.major, tc.minor, got, tc.want)
		}
	}
}

func TestVersionReExtractsDottedVersion(t *testing.T) {
	cases := map[string]struct {
		major, minor int
		match        bool
	}{
		"PgBouncer 1.24.0":     {1, 24, true},
		"PgBouncer 1.23.1":     {1, 23, true},
		"1.25":                 {1, 25, true},
		"PgBouncer 2.0.0-rc1":  {2, 0, true},
		"unknown build string": {0, 0, false},
	}
	for raw, want := range cases {
		m := versionRe.FindStringSubmatch(raw)
		if (m != nil) != want.match {
			t.Fatalf("versionRe on %q: match=%v, want %v", raw, m != nil, want.match)
		}
		if !want.match {
			continue
		}
		if m[1] != itoa(want.major) || m[2] != itoa(want.minor) {
			t.Errorf("versionRe on %q: got %s.%s, want %d.%d", raw, m[1], m[2], want.major, want.minor)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		digits = string(rune('0'+n%10)) + digits
		n /= 10
	}
	return digits
}
