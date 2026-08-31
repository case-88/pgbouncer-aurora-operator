package control

import (
	"slices"
	"time"
)

// Topology is what this tick believes Aurora looks like.
//
// A nil *Topology means the evidence was not enough to name a writer:
// discovery timed out, returned no rows after the freshness filter, or turned
// up no MASTER_SESSION_ID. See .docs/observation-control-execution.md.
//
// Readers is empty on a single-member cluster. There the writer serves reads
// as well, so the reader role points back at it rather than at nothing.
type Topology struct {
	Writer  string
	Readers []string
}

// PgbouncerHosts is the backend host list each role's PgBouncer points at.
//
// The same shape describes what is published today and what should be
// published next, so comparing the two is plain equality rather than a
// bespoke diff that can disagree with itself.
type PgbouncerHosts struct {
	Writer []string
	Reader []string
}

// Snapshot is everything this tick knows, copied out of the caches and the CR
// before Decide runs. It holds no reference into a cache: the workers keep
// writing while Decide is deciding, and a decision made against a value that
// shifted underneath it cannot be reproduced by a test.
//
// Fields arrive here only when a scenario needs them. A field with no
// producer, or no consumer, is how the last rewrite shipped a safety gate
// that had never once run.
type Snapshot struct {
	// Topology is nil when the evidence was insufficient.
	Topology *Topology

	// Published is the backend host list the role ConfigMaps currently carry.
	//
	// Nil means one thing only: the Kubernetes read failed, so this tick has
	// no idea what is out there. That is missing evidence.
	//
	// Empty but non-nil means no hosts are in effect — whether the ConfigMap
	// is absent or present and carrying none. Both are the same fact and call
	// for the same answer, so they are not worth telling apart here.
	//
	// Whether the workloads themselves exist is a separate fact, and it is
	// not observed yet. It changes nothing in the steady state: a missing
	// Deployment is created by apply, and publishing either way is harmless.
	// That field arrives with the batch that acts on it.
	Published *PgbouncerHosts

	// Options is what the user asked for.
	Options Options
}

// Options is the slice of CR spec that judgement reads — only the knobs
// Decide actually consults, not the whole spec.
type Options struct {
	// WriterIsAlsoReader adds the writer to the reader pool alongside the
	// real readers.
	//
	// It has no say in the empty case. A cluster with no reader instances
	// points the reader role at its writer either way: a reader pool with no
	// hosts fails every read, and failing reads is never the safer answer
	// here. The option decides whether the writer joins readers, not whether
	// reads have somewhere to go.
	WriterIsAlsoReader bool

	// StableTick and FastTick override the defaults below. Zero means the CR
	// did not set them, and the default applies — a tick of zero would stop
	// the operator without saying so.
	StableTick time.Duration
	FastTick   time.Duration
}

// Outcome says what this tick concluded.
//
// The three cases are deliberately distinct. "I could not tell" is not the
// same as "nothing to do", and an operator staring at the status needs to see
// which of the two happened — otherwise a cluster that has gone blind looks
// exactly like a cluster that is perfectly healthy.
type Outcome int

const (
	// Hold: not enough evidence. Leave the published config untouched.
	Hold Outcome = iota

	// Converged: what is published already matches. Nothing to write.
	Converged

	// Publish: the published config should become Decision.PgbouncerHosts.
	Publish
)

const (
	// Stable ticks will be moved to the operator options at a later date.
	DefaultStableTick = time.Second * 1
	DefaultFastTick   = time.Millisecond * 100
)

// Decision is complete. runtime carries it out without deriving anything of
// its own, including how long to wait before the next tick.
type Decision struct {
	Outcome Outcome

	// PgbouncerHosts is meaningful only when Outcome is Publish.
	PgbouncerHosts PgbouncerHosts

	// NextTick is how long runtime waits before running again. It is a
	// decision, not a constant: entering a fast mode is a judgement about the
	// situation, and judgements live here.
	NextTick time.Duration
}

// hold, converged and publish are the only ways to build a Decision, so an
// Outcome can never end up disagreeing with the hosts sitting next to it.

func hold(next time.Duration) Decision {
	return Decision{Outcome: Hold, NextTick: next}
}

func converged(next time.Duration) Decision {
	return Decision{Outcome: Converged, NextTick: next}
}

func publish(b PgbouncerHosts, next time.Duration) Decision {
	return Decision{Outcome: Publish, PgbouncerHosts: b, NextTick: next}
}

// Decide is the single judgement call in the operator. Everything it needs
// arrives as an argument — including now, so that a tick has exactly one
// instant and a table test can name it rather than wait for it.
//
// B-02 covers the steady state only: no transition is in flight, so no cursor
// is read or written here yet.
func Decide(snap Snapshot, now time.Time) Decision {

	next := snap.Options.StableTick
	if next <= 0 {
		next = DefaultStableTick
	}

	// 근거가 하나라도 빠지면 아무것도 하지 않는다. 지금 무엇이 게시돼 있는지
	// 모르면 "이미 맞다"와 "곧 고친다"를 구분할 수 없다.
	if snap.Topology == nil || snap.Published == nil {
		return hold(next)
	}

	want := desiredHosts(*snap.Topology, snap.Options)

	if sameHosts(want, *snap.Published) {
		return converged(next)
	}
	return publish(want, next)
}

// desiredHosts는 topology와 옵션에서 "이래야 하는 상태"를 만든다.
func desiredHosts(top Topology, opt Options) PgbouncerHosts {
	readers := slices.Clone(top.Readers)
	if len(readers) == 0 || opt.WriterIsAlsoReader {
		readers = append(readers, top.Writer)
	}
	slices.Sort(readers)

	return PgbouncerHosts{
		Writer: []string{top.Writer},
		Reader: readers,
	}
}

func sameHosts(a, b PgbouncerHosts) bool {
	return slices.Equal(a.Writer, b.Writer) &&
		slices.Equal(a.Reader, b.Reader)
}
