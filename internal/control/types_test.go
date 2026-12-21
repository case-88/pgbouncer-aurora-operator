package control

import "testing"

func TestParseGroupRoundTrip(t *testing.T) {
	for _, g := range []PgBouncerGroup{
		{Role: RoleWriter},
		{Role: RoleReader},
		{Role: RoleReader, Name: "analytics"},
	} {
		s := g.String()
		t.Run(s, func(t *testing.T) {
			got, err := ParseGroup(s)
			if err != nil {
				t.Fatalf("ParseGroup(%q): %v", s, err)
			}
			if got != g {
				t.Fatalf("ParseGroup(%q) = %#v, want %#v", s, got, g)
			}
			t.Logf("%q -> %+v", s, got)
		})
	}
	for _, s := range []string{"reader-", "", "writerx", "Writer", "writer-a"} {
		got, err := ParseGroup(s)
		if err == nil {
			t.Fatalf("ParseGroup(%q) = %#v, want error", s, got)
		}
		if got != (PgBouncerGroup{}) {
			t.Fatalf("ParseGroup(%q) returned non-zero group %#v with error", s, got)
		}
		t.Logf("ParseGroup(%q) error: %v", s, err)
	}
}

func TestGroupZeroValue(t *testing.T) {
	cases := []struct {
		name string
		g    PgBouncerGroup
		want string
	}{
		{"zero", PgBouncerGroup{}, ""},
		{"writer", PgBouncerGroup{Role: RoleWriter}, "writer"},
		{"default reader", PgBouncerGroup{Role: RoleReader}, "reader"},
	}
	for _, c := range cases {
		if got := c.g.String(); got != c.want {
			t.Fatalf("%s.String() = %q, want %q", c.name, got, c.want)
		}
		t.Logf("%-15s = %q", c.name, c.g.String())
	}
	if (PgBouncerGroup{}) == (PgBouncerGroup{Role: RoleReader}) {
		t.Fatal("zero group must differ from the default reader group")
	}
}

func TestCursorNilReceiver(t *testing.T) {
	var nilCursor *Cursor
	if nilCursor.Active() {
		t.Fatal("nil cursor must not be active")
	}
	if !(&Cursor{}).Active() {
		t.Fatal("cursor with zero EndedAt must be active")
	}
	ended := &Cursor{}
	ended.EndedAt = ended.EndedAt.AddDate(2026, 0, 0)
	if ended.Active() {
		t.Fatal("cursor with EndedAt must not be active")
	}
	t.Logf("nil.Active()   = %v", nilCursor.Active())
	t.Logf("empty.Active() = %v", (&Cursor{}).Active())
	t.Logf("ended.Active() = %v", ended.Active())
}

func TestDecisionZeroValue(t *testing.T) {
	var d Decision
	if d.Gate.State != "" || d.Gate.State == GateOpen {
		t.Fatalf("zero gate = %q, want empty (not Open)", d.Gate.State)
	}
	if d.NextTick != 0 {
		t.Fatalf("zero NextTick = %v", d.NextTick)
	}
	if d.Publish != nil {
		t.Fatal("zero Publish must be nil")
	}
	t.Logf("zero gate    = %q", d.Gate.State)
	t.Logf("zero next    = %v", d.NextTick)
	t.Logf("zero publish = %v (nil=%v)", d.Publish, d.Publish == nil)
}

func TestSortedGroupsOrder(t *testing.T) {
	m := map[PgBouncerGroup]int{
		{Role: RoleWriter}:            0,
		{Role: RoleReader, Name: "b"}: 0,
		{Role: RoleReader}:            0,
		{Role: RoleReader, Name: "a"}: 0,
	}
	got := SortedGroups(m)
	want := []string{"reader", "reader-a", "reader-b", "writer"}
	if len(got) != len(want) {
		t.Fatalf("SortedGroups = %v, want %v", got, want)
	}
	for i, w := range want {
		if got[i].String() != w {
			t.Fatalf("SortedGroups = %v, want %v", got, want)
		}
	}
}
