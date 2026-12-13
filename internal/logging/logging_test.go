// §5.16 · internal/logging · 완료 기준: plain 과 json 이 같은 field 를 정해진 순서로 내고, data 가 공통 좌표를 덮지 못하며,
// 한 사건이 한 줄을 넘지 않고, debug 는 development 에서만 나오고, logr 호출이 같은 어휘로 옮겨진다.
package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

var kst = time.FixedZone("KST", 9*60*60)

// eventTime 은 기록 시각이다. UTC 로 바꿔 찍는지 보려고 일부러 +09:00 으로 둔다.
var eventTime = time.Date(2026, 9, 4, 1, 2, 3, 456_000_000, kst)

const wantTS = "2026-09-03T16:02:03.456Z"

func clock() func() time.Time { return func() time.Time { return eventTime } }

// line 은 출력 한 줄이다. 줄바꿈이 정확히 끝에 하나만 있는지도 확인한다.
func line(t *testing.T, buf *bytes.Buffer) string {
	t.Helper()
	s := buf.String()
	if !strings.HasSuffix(s, "\n") {
		t.Fatalf("줄바꿈으로 끝나야 한다: %q", s)
	}
	body := strings.TrimSuffix(s, "\n")
	if strings.ContainsAny(body, "\n\r") {
		t.Fatalf("사건 하나는 물리적 한 줄이어야 한다: %q", s)
	}
	return body
}

func fullContext() Context {
	return Context{
		CR:         "pgb",
		UID:        "11111111-2222",
		Role:       "writer",
		Member:     "member-1",
		Target:     true,
		Transition: "bluegreen/7",
		Phase:      "switchover",
		Step:       "pause",
		Outcome:    OutcomeOK,
		Exit:       "done",
		Contract:   1,
		Generation: 42,
	}
}

func fullData() Data {
	return Data{
		"dns":         "checked",
		"observed_at": time.Date(2026, 9, 4, 1, 2, 3, 400_000_000, kst),
		"count":       3,
		"ratio":       0.5,
		"ok":          true,
		"note":        "a b",
		"elapsed":     1500 * time.Millisecond,
	}
}

func TestPlainLine(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, FormatPlain, false, clock())
	l.Info(ComponentDiscovery, "topology 변경", fullContext(), fullData())

	want := `ts=` + wantTS + ` level=info component=discovery msg="topology 변경"` +
		` cr=pgb uid=11111111-2222 role=writer member=member-1 target=true` +
		` transition=bluegreen/7 phase=switchover step=pause outcome=ok exit=done contract=1 generation=42` +
		` data.count=3 data.dns=checked data.elapsed=1.5s data.note="a b"` +
		` data.observed_at=2026-09-03T16:02:03.400Z data.ok=true data.ratio=0.5`
	if got := line(t, &buf); got != want {
		t.Errorf("plain 출력이 다르다\n got: %s\nwant: %s", got, want)
	}
}

func TestJSONLine(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, FormatJSON, false, clock())
	l.Info(ComponentDiscovery, "topology 변경", fullContext(), fullData())

	want := `{"ts":"` + wantTS + `","level":"info","component":"discovery","msg":"topology 변경",` +
		`"cr":"pgb","uid":"11111111-2222","role":"writer","member":"member-1","target":true,` +
		`"transition":"bluegreen/7","phase":"switchover","step":"pause","outcome":"ok","exit":"done",` +
		`"contract":1,"generation":42,` +
		`"data":{"count":3,"dns":"checked","elapsed":"1.5s","note":"a b",` +
		`"observed_at":"2026-09-03T16:02:03.400Z","ok":true,"ratio":0.5}}`
	got := line(t, &buf)
	if got != want {
		t.Fatalf("json 출력이 다르다\n got: %s\nwant: %s", got, want)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("json 이어야 한다: %v", err)
	}
}

// TestPlainAndJSONCarrySameFields 는 두 출력이 같은 field 집합을 내는지 본다.
func TestPlainAndJSONCarrySameFields(t *testing.T) {
	var plain, jsonBuf bytes.Buffer
	New(&plain, FormatPlain, false, clock()).Error(ComponentRDS, "call 실패", errors.New("throttled"), fullContext(), fullData())
	New(&jsonBuf, FormatJSON, false, clock()).Error(ComponentRDS, "call 실패", errors.New("throttled"), fullContext(), fullData())

	var decoded map[string]any
	if err := json.Unmarshal([]byte(line(t, &jsonBuf)), &decoded); err != nil {
		t.Fatalf("json 이어야 한다: %v", err)
	}
	data, _ := decoded["data"].(map[string]any)
	if len(data) != len(fullData()) {
		t.Fatalf("data key 수가 다르다: %v", decoded["data"])
	}
	plainLine := line(t, &plain)
	for _, key := range []string{"ts", "level", "component", "msg", "error", "cr", "uid", "role", "member",
		"target", "transition", "phase", "step", "outcome", "exit", "contract", "generation"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("json 에 %s 가 없다", key)
		}
		if !strings.Contains(plainLine, " "+key+"=") && !strings.HasPrefix(plainLine, key+"=") {
			t.Errorf("plain 에 %s 가 없다: %s", key, plainLine)
		}
	}
	for key := range data {
		if !strings.Contains(plainLine, " data."+key+"=") {
			t.Errorf("plain 에 data.%s 가 없다: %s", key, plainLine)
		}
	}
}

func TestContextFieldOrderIsFixed(t *testing.T) {
	order := []string{"cr", "uid", "role", "member", "target", "transition", "phase", "step", "outcome", "exit", "contract", "generation"}
	for _, format := range []string{FormatPlain, FormatJSON} {
		var buf bytes.Buffer
		New(&buf, format, false, clock()).Info(ComponentWeb, "m", fullContext(), nil)
		got := line(t, &buf)
		prev := -1
		for _, key := range order {
			at := strings.Index(got, key)
			if at < 0 {
				t.Fatalf("%s: %s 가 없다: %s", format, key, got)
			}
			if at <= prev {
				t.Fatalf("%s: %s 의 위치가 순서를 벗어났다: %s", format, key, got)
			}
			prev = at
		}
	}
}

func TestZeroContextFieldsAreOmitted(t *testing.T) {
	var plain, jsonBuf bytes.Buffer
	ctx := Context{CR: "pgb", Generation: 0, Contract: 0, Target: false}
	New(&plain, FormatPlain, false, clock()).Info(ComponentReconcile, "tick", ctx, nil)
	New(&jsonBuf, FormatJSON, false, clock()).Info(ComponentReconcile, "tick", ctx, nil)

	wantPlain := `ts=` + wantTS + ` level=info component=reconcile msg="tick" cr=pgb`
	if got := line(t, &plain); got != wantPlain {
		t.Errorf("plain\n got: %s\nwant: %s", got, wantPlain)
	}
	wantJSON := `{"ts":"` + wantTS + `","level":"info","component":"reconcile","msg":"tick","cr":"pgb"}`
	if got := line(t, &jsonBuf); got != wantJSON {
		t.Errorf("json\n got: %s\nwant: %s", got, wantJSON)
	}
}

func TestEscapeKeepsOneLine(t *testing.T) {
	msg := "두 줄\n메시지 \"인용\""
	err := errors.New("첫 줄\n둘째 줄")
	data := Data{"raw": "x\ny", "tab": "a\tb", "path": `c:\tmp`}

	var plain bytes.Buffer
	New(&plain, FormatPlain, false, clock()).Error(ComponentAgent, msg, err, Context{}, data)
	wantPlain := `ts=` + wantTS + ` level=error component=agent` +
		` msg="두 줄\n메시지 \"인용\"" error="첫 줄\n둘째 줄"` +
		` data.path="c:\\tmp" data.raw="x\ny" data.tab="a\tb"`
	if got := line(t, &plain); got != wantPlain {
		t.Errorf("plain escape\n got: %s\nwant: %s", got, wantPlain)
	}

	var jsonBuf bytes.Buffer
	New(&jsonBuf, FormatJSON, false, clock()).Error(ComponentAgent, msg, err, Context{}, data)
	got := line(t, &jsonBuf)
	var decoded struct {
		Msg   string `json:"msg"`
		Error string `json:"error"`
		Data  struct {
			Raw  string `json:"raw"`
			Tab  string `json:"tab"`
			Path string `json:"path"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("json 이어야 한다: %v (%s)", err, got)
	}
	if decoded.Msg != msg || decoded.Error != "첫 줄\n둘째 줄" || decoded.Data.Raw != "x\ny" ||
		decoded.Data.Tab != "a\tb" || decoded.Data.Path != `c:\tmp` {
		t.Errorf("json escape 를 되돌리면 원문이어야 한다: %+v", decoded)
	}
}

func TestDataKeysAreSortedAndCannotShadowCommonFields(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, FormatPlain, false, clock())
	l.Info(ComponentWeb, "표시", Context{CR: "pgb", Outcome: OutcomeOK},
		Data{"outcome": "boom", "cr": "other", "level": "x", "ts": "언제", "b": 2, "a": 1})

	want := `ts=` + wantTS + ` level=info component=web msg="표시" cr=pgb outcome=ok` +
		` data.a=1 data.b=2 data.cr=other data.level=x data.outcome=boom data.ts=언제`
	if got := line(t, &buf); got != want {
		t.Errorf("data namespace\n got: %s\nwant: %s", got, want)
	}
}

func TestDebugOnlyInDevelopment(t *testing.T) {
	var quiet bytes.Buffer
	l := New(&quiet, FormatPlain, false, clock())
	l.Debug(ComponentEvidence, "근거", Context{CR: "pgb"}, nil)
	if quiet.Len() != 0 {
		t.Fatalf("development 가 아니면 debug 를 내지 않는다: %q", quiet.String())
	}
	if l.Development() {
		t.Fatal("Development 는 false 여야 한다")
	}
	l.Info(ComponentEvidence, "변경", Context{CR: "pgb"}, nil)
	if quiet.Len() == 0 {
		t.Fatal("info 는 나와야 한다")
	}

	var dev bytes.Buffer
	New(&dev, FormatPlain, true, clock()).Debug(ComponentEvidence, "근거", Context{CR: "pgb"}, nil)
	want := `ts=` + wantTS + ` level=debug component=evidence msg="근거" cr=pgb`
	if got := line(t, &dev); got != want {
		t.Errorf("debug\n got: %s\nwant: %s", got, want)
	}
}

func TestWithMergesAndKeepsOriginal(t *testing.T) {
	var buf bytes.Buffer
	base := New(&buf, FormatPlain, false, clock()).With(Context{CR: "pgb", Role: "writer", Contract: 1, Target: true})
	derived := base.With(Context{Role: "reader", Generation: 9})

	derived.Info(ComponentApply, "게시", Context{Outcome: OutcomeOK}, nil)
	want := `ts=` + wantTS + ` level=info component=apply msg="게시" cr=pgb role=reader target=true outcome=ok contract=1 generation=9`
	if got := line(t, &buf); got != want {
		t.Errorf("파생 logger\n got: %s\nwant: %s", got, want)
	}

	buf.Reset()
	base.Info(ComponentApply, "게시", Context{}, nil)
	want = `ts=` + wantTS + ` level=info component=apply msg="게시" cr=pgb role=writer target=true contract=1`
	if got := line(t, &buf); got != want {
		t.Errorf("원본은 바뀌지 않아야 한다\n got: %s\nwant: %s", got, want)
	}

	buf.Reset()
	derived.Info(ComponentApply, "게시", Context{Role: "writer", Generation: 10}, nil)
	if got := line(t, &buf); !strings.Contains(got, " role=writer ") || !strings.Contains(got, " generation=10") {
		t.Errorf("호출 context 가 logger context 를 덮어야 한다: %s", got)
	}
}

func TestErrorWithoutErrOmitsErrorField(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, FormatPlain, false, clock()).Error(ComponentKube, "충돌", nil, Context{Outcome: OutcomeConflict}, nil)
	want := `ts=` + wantTS + ` level=error component=kube msg="충돌" outcome=conflict`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}
}

func TestDataValueShapes(t *testing.T) {
	cases := []struct {
		name  string
		value any
		plain string
		json  string
	}{
		{"nil", nil, "null", "null"},
		{"empty string", "", `""`, `""`},
		{"int", -7, "-7", "-7"},
		{"uint", uint64(7), "7", "7"},
		{"float", 1.25, "1.25", "1.25"},
		{"bool", false, "false", "false"},
		{"time", eventTime, wantTS, `"` + wantTS + `"`},
		{"duration", 2 * time.Second, "2s", `"2s"`},
		{"error", errors.New("사유 있음"), `"사유 있음"`, `"사유 있음"`},
		// 복합 값은 두 출력이 같은 json 모양이고, plain 은 따옴표가 있으니 감싸고 escape 한다.
		{"slice", []string{"a", "b"}, `"[\"a\",\"b\"]"`, `["a","b"]`},
		{"map", map[string]int{"b": 2, "a": 1}, `"{\"a\":1,\"b\":2}"`, `{"a":1,"b":2}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var plain, jsonBuf bytes.Buffer
			New(&plain, FormatPlain, false, clock()).Info(ComponentMonitor, "v", Context{}, Data{"v": c.value})
			New(&jsonBuf, FormatJSON, false, clock()).Info(ComponentMonitor, "v", Context{}, Data{"v": c.value})

			wantPlain := `ts=` + wantTS + ` level=info component=monitor msg="v" data.v=` + c.plain
			if got := line(t, &plain); got != wantPlain {
				t.Errorf("plain\n got: %s\nwant: %s", got, wantPlain)
			}
			wantJSON := `{"ts":"` + wantTS + `","level":"info","component":"monitor","msg":"v","data":{"v":` + c.json + `}}`
			if got := line(t, &jsonBuf); got != wantJSON {
				t.Errorf("json\n got: %s\nwant: %s", got, wantJSON)
			}
		})
	}
}

func TestClosedVocabulary(t *testing.T) {
	for _, c := range []Component{ComponentEvidence, ComponentWriter, ComponentReader, ComponentBlueGreen,
		ComponentUpgrade, ComponentDiscovery, ComponentMonitor, ComponentBGMetadata, ComponentRDS,
		ComponentKube, ComponentReconcile, ComponentApply, ComponentAgent, ComponentWeb} {
		if !c.Valid() {
			t.Errorf("%s 는 닫힌 어휘에 있어야 한다", c)
		}
	}
	if Component("sql").Valid() || Component("dns").Valid() {
		t.Error("어휘 밖의 component 를 받으면 안 된다")
	}
	for _, o := range []Outcome{OutcomeOK, OutcomeError, OutcomeTimeout, OutcomeConflict, OutcomeRefused, OutcomeThrottled} {
		if !o.Valid() {
			t.Errorf("%s 는 닫힌 outcome 이어야 한다", o)
		}
	}
	if Outcome("connection refused by host").Valid() {
		t.Error("자유로운 오류 문장은 outcome 이 아니다")
	}
}

// --- Sink ---

var _ logr.LogSink = sink{}

func TestSinkMovesLogrCallsToEvents(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, FormatPlain, true, clock())
	log := logr.New(l.Sink(ComponentKube))

	log.Info("watch 시작", "cr", "pgb", "generation", int64(3), "outcome", "ok", "target", true, "pods", 2)
	want := `ts=` + wantTS + ` level=info component=kube msg="watch 시작" cr=pgb target=true outcome=ok generation=3 data.pods=2`
	if got := line(t, &buf); got != want {
		t.Errorf("info\n got: %s\nwant: %s", got, want)
	}

	buf.Reset()
	log.V(1).Info("근거", "cr", "pgb")
	want = `ts=` + wantTS + ` level=debug component=kube msg="근거" cr=pgb`
	if got := line(t, &buf); got != want {
		t.Errorf("V(1)\n got: %s\nwant: %s", got, want)
	}

	buf.Reset()
	log.Error(errors.New("boom"), "watch 실패", "cr", "pgb", "outcome", "timeout")
	want = `ts=` + wantTS + ` level=error component=kube msg="watch 실패" error="boom" cr=pgb outcome=timeout`
	if got := line(t, &buf); got != want {
		t.Errorf("error\n got: %s\nwant: %s", got, want)
	}
}

func TestSinkDebugGate(t *testing.T) {
	var buf bytes.Buffer
	l := New(&buf, FormatPlain, false, clock())
	s := l.Sink(ComponentKube)
	if !s.Enabled(0) {
		t.Fatal("V(0) 은 항상 켜져 있다")
	}
	if s.Enabled(1) {
		t.Fatal("development 가 아니면 V(1) 은 꺼져 있다")
	}
	log := logr.New(s)
	log.V(1).Info("근거")
	log.V(3).Info("근거")
	if buf.Len() != 0 {
		t.Fatalf("development 가 아니면 아무것도 쓰지 않는다: %q", buf.String())
	}

	var dev bytes.Buffer
	devSink := New(&dev, FormatPlain, true, clock()).Sink(ComponentKube)
	if !devSink.Enabled(1) || !devSink.Enabled(3) {
		t.Fatal("development 면 V(1) 이상도 켜져 있다")
	}
	logr.New(devSink).V(3).Info("근거")
	if got := line(t, &dev); !strings.Contains(got, "level=debug") {
		t.Fatalf("V(3) 은 debug 로 나와야 한다: %s", got)
	}
}

func TestSinkTypeMismatchGoesToData(t *testing.T) {
	var buf bytes.Buffer
	log := logr.New(New(&buf, FormatPlain, false, clock()).Sink(ComponentRDS))

	log.Info("혼합", "outcome", "connection refused", "target", "yes", "contract", "1", "generation", 4, "cr", 7)
	want := `ts=` + wantTS + ` level=info component=rds msg="혼합" generation=4` +
		` data.contract=1 data.cr=7 data.outcome="connection refused" data.target=yes`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}
}

func TestSinkWithValuesAndWithName(t *testing.T) {
	var buf bytes.Buffer
	log := logr.New(New(&buf, FormatPlain, false, clock()).Sink(ComponentReconcile))

	scoped := log.WithName("controller").WithName("pgbouncer").WithValues("cr", "pgb", "role", "writer", "step", "publish").WithValues("attempt", 1)
	scoped.Info("적용", "outcome", "ok", "attempt", 2)
	want := `ts=` + wantTS + ` level=info component=reconcile msg="적용" cr=pgb role=writer step=publish outcome=ok` +
		` data.attempt=2 data.name=controller.pgbouncer`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}

	// WithValues 뒤에 붙인 이름도 기록 시점의 이름을 남긴다.
	buf.Reset()
	scoped.WithName("agent").Info("적용")
	want = `ts=` + wantTS + ` level=info component=reconcile msg="적용" cr=pgb role=writer step=publish` +
		` data.attempt=1 data.name=controller.pgbouncer.agent`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}

	// 파생 logger 가 쌓은 값이 원본으로 새지 않는다.
	buf.Reset()
	log.Info("원본")
	want = `ts=` + wantTS + ` level=info component=reconcile msg="원본"`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}
}

func TestSinkOddKeysAndNonStringKey(t *testing.T) {
	var buf bytes.Buffer
	log := logr.New(New(&buf, FormatPlain, false, clock()).Sink(ComponentUpgrade))
	log.Info("짝 없음", 7, "seven", "dangling")
	want := `ts=` + wantTS + ` level=info component=upgrade msg="짝 없음" data.7=seven data.dangling=null`
	if got := line(t, &buf); got != want {
		t.Errorf("\n got: %s\nwant: %s", got, want)
	}
}

// TestConcurrentWritesDoNotInterleave 는 -race 로 돌린다. 여러 goroutine 이 같은 출력기와 파생 logger 로 기록해도
// 사건 한 줄이 다른 줄과 섞이지 않아야 한다.
func TestConcurrentWritesDoNotInterleave(t *testing.T) {
	const writers, perWriter = 8, 200
	var buf bytes.Buffer
	base := New(&buf, FormatPlain, true, clock())

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			l := base.With(Context{CR: "pgb", Generation: int64(w + 1)})
			for i := range perWriter {
				l.Info(ComponentMonitor, "관측 결과", Context{Member: "member"}, Data{"i": i, "note": "여러 낱말 있는 값"})
				l.Debug(ComponentMonitor, "근거", Context{}, nil)
			}
		}(w)
	}
	wg.Wait()

	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) != writers*perWriter*2 {
		t.Fatalf("줄 수가 다르다: %d", len(lines))
	}
	infos := 0
	for _, got := range lines {
		if !strings.HasPrefix(got, "ts="+wantTS+" level=") {
			t.Fatalf("줄이 섞였다: %q", got)
		}
		if strings.Count(got, " component=") != 1 || strings.Count(got, " msg=") != 1 {
			t.Fatalf("줄이 섞였다: %q", got)
		}
		if strings.Contains(got, "level=info") {
			infos++
			if !strings.Contains(got, ` data.note="여러 낱말 있는 값"`) || strings.Count(got, " data.i=") != 1 {
				t.Fatalf("data 가 잘렸다: %q", got)
			}
		}
	}
	if infos != writers*perWriter {
		t.Fatalf("info 줄 수가 다르다: %d", infos)
	}
}
