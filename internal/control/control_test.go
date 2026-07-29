package control

import (
	"reflect"
	"testing"
	"time"
)

// tick is the steady-state interval, aliased here only to keep the
// expectations below short. The value itself lives with the decision.
const tick = DefaultStableTick

// at is the single instant of a tick. Its value is arbitrary on purpose:
// nothing in the steady state may depend on what time it happens to be.
var at = time.Date(2026, 7, 29, 12, 0, 0, 0, time.UTC)

func topology(writer string, readers ...string) *Topology {
	return &Topology{Writer: writer, Readers: readers}
}

func hosts(writer []string, reader []string) *PgbouncerHosts {
	return &PgbouncerHosts{Writer: writer, Reader: reader}
}

func TestDecideSteadyState(t *testing.T) {
	cases := []struct {
		name string
		snap Snapshot
		want Decision
	}{
		{
			// Missing evidence is not an error to bubble up; it is a fact to
			// decide on, and the decision is to do nothing. This operator is
			// a connection layer, not a driver: leaving the backends alone is
			// always safer than moving them on a guess.
			name: "no topology evidence holds",
			snap: Snapshot{Topology: nil, Published: hosts(nil, nil)},
			want: hold(tick),
		},
		{
			// Same rule from the other side. Without knowing what is already
			// published there is no way to tell "already correct" from
			// "about to be corrected".
			name: "unreadable published state holds",
			snap: Snapshot{Topology: topology("w1", "r1"), Published: nil},
			want: hold(tick),
		},
		{
			name: "first publish",
			snap: Snapshot{
				Topology:  topology("w1", "r1", "r2"),
				Published: hosts(nil, nil),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"r1", "r2"},
			}, tick),
		},
		{
			name: "already matching converges",
			snap: Snapshot{
				Topology:  topology("w1", "r1", "r2"),
				Published: hosts([]string{"w1"}, []string{"r1", "r2"}),
			},
			want: converged(tick),
		},
		{
			// Discovery hands back rows in whatever order the query produced.
			// If that order leaked into the desired state, every reshuffle
			// would look like a change and republish for no reason — and a
			// republish is a reload of a live pool. The desired host list has
			// to be stable, which means ordered.
			name: "reader order from discovery does not cause a republish",
			snap: Snapshot{
				Topology:  topology("w1", "r2", "r1"),
				Published: hosts([]string{"w1"}, []string{"r1", "r2"}),
			},
			want: converged(tick),
		},
		{
			// A single-member cluster has no reader instance. The reader role
			// still has to point somewhere, and the only host that exists is
			// the writer — which serves reads there anyway. Publishing an
			// empty reader list would leave read traffic with nowhere to go.
			name: "single member cluster points reader at the writer",
			snap: Snapshot{
				Topology:  topology("w1"),
				Published: hosts(nil, nil),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"w1"},
			}, tick),
		},
		{
			// The same cluster once a reader joins: the writer drops out of
			// the reader list, because now there is a real reader to use.
			name: "reader joining a single member cluster replaces the writer",
			snap: Snapshot{
				Topology:  topology("w1", "r1"),
				Published: hosts([]string{"w1"}, []string{"w1"}),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"r1"},
			}, tick),
		},
		{
			// The option puts the writer alongside the real readers rather
			// than instead of them.
			name: "writerIsAlsoReader adds the writer to the reader pool",
			snap: Snapshot{
				Topology:  topology("w1", "r1", "r2"),
				Published: hosts(nil, nil),
				Options:   Options{WriterIsAlsoReader: true},
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"r1", "r2", "w1"},
			}, tick),
		},
		{
			// Zero Options means the CR set no interval, so the default
			// applies. A tick of zero would stop the operator silently.
			name: "unset tick falls back to the default",
			snap: Snapshot{
				Topology:  topology("w1", "r1"),
				Published: hosts([]string{"w1"}, []string{"r1"}),
			},
			want: converged(DefaultStableTick),
		},
		{
			name: "tick can be overridden",
			snap: Snapshot{
				Topology:  topology("w1", "r1"),
				Published: hosts([]string{"w1"}, []string{"r1"}),
				Options:   Options{StableTick: 3 * time.Second},
			},
			want: converged(3 * time.Second),
		},
		{
			name: "writer change republishes",
			snap: Snapshot{
				Topology:  topology("w2", "r1"),
				Published: hosts([]string{"w1"}, []string{"r1"}),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w2"},
				Reader: []string{"r1"},
			}, tick),
		},
		{
			name: "reader added republishes",
			snap: Snapshot{
				Topology:  topology("w1", "r1", "r2"),
				Published: hosts([]string{"w1"}, []string{"r1"}),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"r1", "r2"},
			}, tick),
		},
		{
			name: "reader removed republishes",
			snap: Snapshot{
				Topology:  topology("w1", "r1"),
				Published: hosts([]string{"w1"}, []string{"r1", "r2"}),
			},
			want: publish(PgbouncerHosts{
				Writer: []string{"w1"},
				Reader: []string{"r1"},
			}, tick),
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Decide(c.snap, at)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("\ngot  %+v\nwant %+v", got, c.want)
			}
		})
	}
}

// TestDecideIsPure is the property the whole boundary rests on. If Decide
// ever reaches for the clock, a client or a cache instead of taking what it
// needs as an argument, this is where it shows up.
func TestDecideIsPure(t *testing.T) {
	snap := Snapshot{
		Topology:  topology("w1", "r2", "r1"),
		Published: hosts([]string{"w1"}, []string{"r1"}),
	}

	first := Decide(snap, at)
	second := Decide(snap, at)

	if !reflect.DeepEqual(first, second) {
		t.Errorf("Decide is not a function of its arguments\nfirst  %+v\nsecond %+v", first, second)
	}
}

// TestDecideDoesNotMutateSnapshot guards the copy rule from the other end.
// Decide sorting the reader list in place would quietly corrupt the caller's
// snapshot, and the damage would only surface a tick later.
func TestDecideDoesNotMutateSnapshot(t *testing.T) {
	snap := Snapshot{
		Topology:  topology("w1", "r2", "r1"),
		Published: hosts([]string{"w1"}, []string{"r1", "r2"}),
	}
	before := []string{"r2", "r1"}

	Decide(snap, at)

	if !reflect.DeepEqual(snap.Topology.Readers, before) {
		t.Errorf("Decide mutated the snapshot: readers are now %v, were %v",
			snap.Topology.Readers, before)
	}
}

// TestDecideAlwaysSchedules keeps the tick alive. A Decision without an
// interval stops the operator dead, and it would do so silently.
func TestDecideAlwaysSchedules(t *testing.T) {
	snaps := []Snapshot{
		{Topology: nil, Published: nil},
		{Topology: topology("w1"), Published: hosts(nil, nil)},
		{Topology: topology("w1", "r1"), Published: hosts([]string{"w1"}, []string{"r1"})},
	}

	for _, snap := range snaps {
		if d := Decide(snap, at); d.NextTick <= 0 {
			t.Errorf("no next tick scheduled for %+v", snap)
		}
	}
}

// TestReaderPoolIsNeverEmpty holds no matter what the topology or the options
// look like. A reader pool with no hosts fails every read, and there is
// always at least one host to point at — the writer. No option turns this
// off; WriterIsAlsoReader decides whether the writer joins real readers, not
// whether reads have anywhere to go.
func TestReaderPoolIsNeverEmpty(t *testing.T) {
	topologies := []*Topology{
		topology("w1"),
		topology("w1", "r1"),
		topology("w1", "r1", "r2"),
	}
	options := []Options{
		{WriterIsAlsoReader: false},
		{WriterIsAlsoReader: true},
	}

	for _, top := range topologies {
		for _, opt := range options {
			snap := Snapshot{Topology: top, Published: hosts(nil, nil), Options: opt}

			d := Decide(snap, at)
			if d.Outcome != Publish {
				t.Fatalf("expected a publish for %+v with %+v, got %v", top, opt, d.Outcome)
			}
			if len(d.PgbouncerHosts.Reader) == 0 {
				t.Errorf("empty reader pool for %+v with %+v", top, opt)
			}
			if len(d.PgbouncerHosts.Writer) == 0 {
				t.Errorf("empty writer pool for %+v with %+v", top, opt)
			}
		}
	}
}
