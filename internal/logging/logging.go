// §5.16 · internal/logging · 사건 로그의 공통 어휘와 출력기
//
// operations.md "로그는 사건을 남긴다" 를 그대로 구현한다. 한 사건은 기록층(ts·level·component·msg·error),
// 공통 검색 좌표인 context, 사건별 값인 data 로 나뉜다. plain 과 json 은 같은 field 와 같은 의미를 다른 모양으로 낸다.
// context field 는 정해진 순서로, data key 는 이름순으로 나오고, data 는 별도 namespace 이므로 공통 field 를 덮을 수 없다.
// 메시지·오류·data 문자열의 줄바꿈은 escape 해 한 사건이 물리적 한 줄을 넘지 않는다.
package logging

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"
)

// FormatPlain·FormatJSON 은 --log-format 의 두 값이다. 그 밖의 값은 plain 으로 낸다(기동 검증이 이미 거른다).
const (
	FormatPlain = "plain"
	FormatJSON  = "json"
)

// tsLayout 은 기록 시각의 표기다: UTC RFC3339 millisecond.
const tsLayout = "2006-01-02T15:04:05.000Z07:00"

// Level 은 즉시 조치가 필요한 error, 상태가 바뀐 info, --log-development 에서만 내는 판단 근거 debug 로 닫힌다.
type Level string

const (
	LevelError Level = "error"
	LevelInfo  Level = "info"
	LevelDebug Level = "debug"
)

// Component 는 사건을 만든 subsystem 이다. 닫힌 어휘이며 내부 함수나 파일 이름이 바뀌어도 함께 바뀌지 않는다.
type Component string

const (
	// 판단
	ComponentEvidence  Component = "evidence"
	ComponentWriter    Component = "writer"
	ComponentReader    Component = "reader"
	ComponentBlueGreen Component = "bluegreen"
	ComponentUpgrade   Component = "upgrade"
	// 관측
	ComponentDiscovery  Component = "discovery"
	ComponentMonitor    Component = "monitor"
	ComponentBGMetadata Component = "bg_metadata"
	ComponentRDS        Component = "rds"
	ComponentKube       Component = "kube"
	// 실행
	ComponentReconcile Component = "reconcile"
	ComponentApply     Component = "apply"
	ComponentAgent     Component = "agent"
	// 표시
	ComponentWeb Component = "web"
)

// Valid 는 닫힌 component 어휘 안에 있는지다.
func (c Component) Valid() bool {
	switch c {
	case ComponentEvidence, ComponentWriter, ComponentReader, ComponentBlueGreen, ComponentUpgrade,
		ComponentDiscovery, ComponentMonitor, ComponentBGMetadata, ComponentRDS, ComponentKube,
		ComponentReconcile, ComponentApply, ComponentAgent, ComponentWeb:
		return true
	}
	return false
}

// Outcome 은 사건 결과 좌표다. 닫힌 값이며 자유로운 오류 문장을 여기에 넣지 않는다.
type Outcome string

const (
	OutcomeOK        Outcome = "ok"
	OutcomeError     Outcome = "error"
	OutcomeTimeout   Outcome = "timeout"
	OutcomeConflict  Outcome = "conflict"
	OutcomeRefused   Outcome = "refused"
	OutcomeThrottled Outcome = "throttled"
)

// Valid 는 닫힌 outcome 값 안에 있는지다.
func (o Outcome) Valid() bool {
	switch o {
	case OutcomeOK, OutcomeError, OutcomeTimeout, OutcomeConflict, OutcomeRefused, OutcomeThrottled:
		return true
	}
	return false
}

// Context 는 공통 검색 좌표다. zero 값은 출력하지 않고, 출력 순서는 이 field 순서로 고정된다.
// Generation 은 새 공통 세대를 정의하지 않는다. 어떤 세대 축인지는 사건의 Component 와 msg 가 정한다.
type Context struct {
	// 대상 CR 과 역할·구성원 좌표.
	CR     string
	UID    string
	Role   string
	Member string
	// Target 은 Blue/Green target 을 실제로 관측한 사건에만 붙는다. source lane 은 반복 노출하지 않는다.
	Target bool
	// 전환 위치와 사건 결과 좌표.
	Transition string
	Phase      string
	Step       string
	Outcome    Outcome
	Exit       string
	// Contract 는 Desired 게시와 Ack 의 Contract 좌표다.
	Contract int32
	// Generation 은 사건 원본의 세대 값이다.
	Generation int64
}

// merge 는 o 의 비어 있지 않은 field 로 c 를 덮은 값을 낸다. c 와 o 는 바뀌지 않는다.
func (c Context) merge(o Context) Context {
	if o.CR != "" {
		c.CR = o.CR
	}
	if o.UID != "" {
		c.UID = o.UID
	}
	if o.Role != "" {
		c.Role = o.Role
	}
	if o.Member != "" {
		c.Member = o.Member
	}
	if o.Target {
		c.Target = true
	}
	if o.Transition != "" {
		c.Transition = o.Transition
	}
	if o.Phase != "" {
		c.Phase = o.Phase
	}
	if o.Step != "" {
		c.Step = o.Step
	}
	if o.Outcome != "" {
		c.Outcome = o.Outcome
	}
	if o.Exit != "" {
		c.Exit = o.Exit
	}
	if o.Contract != 0 {
		c.Contract = o.Contract
	}
	if o.Generation != 0 {
		c.Generation = o.Generation
	}
	return c
}

// Data 는 사건별 추가 값이다. 공통 검색 좌표가 아니고 별도 namespace 로 나온다.
// time.Time 값은 UTC RFC3339 millisecond 로, time.Duration 값은 사람이 읽는 기간 문자열로 낸다.
// 관측 시각은 기록 시각과 구분해 data 의 observed_at 에 호출자가 넣는다.
type Data map[string]any

// Logger 는 한 프로세스의 출력기다. With 로 파생한 Logger 는 같은 writer 와 같은 mutex 를 공유하므로
// 동시에 기록해도 사건 한 줄이 서로 섞이지 않는다.
type Logger struct {
	w           io.Writer
	mu          *sync.Mutex
	json        bool
	development bool
	now         func() time.Time
	ctx         Context
}

// New 는 출력기를 만든다. format 이 json 이면 json, 그 밖은 plain 이다.
// development 가 false 면 Debug 는 아무것도 쓰지 않는다. now 는 기록 시각의 시계이며 nil 이면 time.Now 다.
func New(w io.Writer, format string, development bool, now func() time.Time) *Logger {
	if w == nil {
		w = io.Discard
	}
	if now == nil {
		now = time.Now
	}
	return &Logger{
		w:           w,
		mu:          &sync.Mutex{},
		json:        format == FormatJSON,
		development: development,
		now:         now,
	}
}

// Development 는 판단 근거 로그를 내는지다.
func (l *Logger) Development() bool { return l.development }

// With 는 context 를 병합한 새 Logger 를 낸다. 원본은 바뀌지 않고 비어 있지 않은 field 만 덮는다.
func (l *Logger) With(c Context) *Logger {
	n := *l
	n.ctx = l.ctx.merge(c)
	return &n
}

// Info 는 상태가 바뀐 사건을 남긴다.
func (l *Logger) Info(c Component, msg string, ctx Context, data Data) {
	l.emit(LevelInfo, c, msg, nil, ctx, data)
}

// Error 는 즉시 조치가 필요한 사건을 남긴다. err 가 nil 이면 error field 를 내지 않는다.
func (l *Logger) Error(c Component, msg string, err error, ctx Context, data Data) {
	l.emit(LevelError, c, msg, err, ctx, data)
}

// Debug 는 판단 근거를 남긴다. development 가 아니면 아무것도 쓰지 않는다.
func (l *Logger) Debug(c Component, msg string, ctx Context, data Data) {
	if !l.development {
		return
	}
	l.emit(LevelDebug, c, msg, nil, ctx, data)
}

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, 0, 512)
	return &b
}}

// emit 은 한 사건을 한 줄로 인코딩해 한 번의 Write 로 내보낸다. ts 는 실제 기록 시각이다.
func (l *Logger) emit(level Level, c Component, msg string, err error, ctx Context, data Data) {
	ts := l.now().UTC().Format(tsLayout)
	merged := l.ctx.merge(ctx)

	p := bufPool.Get().(*[]byte)
	b := (*p)[:0]
	if l.json {
		b = appendJSON(b, ts, level, c, msg, err, merged, data)
	} else {
		b = appendPlain(b, ts, level, c, msg, err, merged, data)
	}
	b = append(b, '\n')

	l.mu.Lock()
	_, _ = l.w.Write(b)
	l.mu.Unlock()

	*p = b
	bufPool.Put(p)
}

// sortedKeys 는 data key 를 이름순으로 낸다.
func sortedKeys(d Data) []string {
	if len(d) == 0 {
		return nil
	}
	keys := make([]string, 0, len(d))
	for k := range d {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// normalize 는 값을 plain 과 json 이 같은 의미로 쓰는 기본 형태로 바꾼다.
func normalize(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case time.Time:
		return x.UTC().Format(tsLayout)
	case time.Duration:
		// 기간은 사람이 읽는 문자열로 둔다. 시간 표본의 분포는 metric 이 답한다.
		return x.String()
	case error:
		return x.Error()
	case string:
		return x
	case bool:
		return x
	case float64:
		return x
	case float32:
		return float64(x)
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint:
		return uint64(x)
	case uint8:
		return uint64(x)
	case uint16:
		return uint64(x)
	case uint32:
		return uint64(x)
	case uint64:
		return x
	default:
		return v
	}
}

// --- plain 인코더 ---

func appendPlain(b []byte, ts string, level Level, c Component, msg string, err error, ctx Context, data Data) []byte {
	b = append(b, "ts="...)
	b = append(b, ts...)
	b = append(b, " level="...)
	b = append(b, string(level)...)
	b = append(b, " component="...)
	b = append(b, string(c)...)
	b = append(b, " msg="...)
	b = appendPlainQuoted(b, msg)
	if err != nil {
		b = append(b, " error="...)
		b = appendPlainQuoted(b, err.Error())
	}

	b = plainString(b, "cr", ctx.CR)
	b = plainString(b, "uid", ctx.UID)
	b = plainString(b, "role", ctx.Role)
	b = plainString(b, "member", ctx.Member)
	if ctx.Target {
		b = append(b, " target=true"...)
	}
	b = plainString(b, "transition", ctx.Transition)
	b = plainString(b, "phase", ctx.Phase)
	b = plainString(b, "step", ctx.Step)
	b = plainString(b, "outcome", string(ctx.Outcome))
	b = plainString(b, "exit", ctx.Exit)
	if ctx.Contract != 0 {
		b = append(b, " contract="...)
		b = strconv.AppendInt(b, int64(ctx.Contract), 10)
	}
	if ctx.Generation != 0 {
		b = append(b, " generation="...)
		b = strconv.AppendInt(b, ctx.Generation, 10)
	}

	for _, k := range sortedKeys(data) {
		b = append(b, " data."...)
		b = append(b, k...)
		b = append(b, '=')
		b = appendPlainValue(b, data[k])
	}
	return b
}

// plainString 은 비어 있지 않은 문자열 field 하나를 낸다.
func plainString(b []byte, key, val string) []byte {
	if val == "" {
		return b
	}
	b = append(b, ' ')
	b = append(b, key...)
	b = append(b, '=')
	return appendPlainMaybeQuoted(b, val)
}

func appendPlainValue(b []byte, v any) []byte {
	switch x := normalize(v).(type) {
	case nil:
		return append(b, "null"...)
	case string:
		return appendPlainMaybeQuoted(b, x)
	case bool:
		return strconv.AppendBool(b, x)
	case int64:
		return strconv.AppendInt(b, x, 10)
	case uint64:
		return strconv.AppendUint(b, x, 10)
	case float64:
		return strconv.AppendFloat(b, x, 'g', -1, 64)
	default:
		// 그 밖의 값은 json 과 같은 모양으로 낸다. 두 출력이 같은 의미를 갖게 한다.
		enc, err := json.Marshal(x)
		if err != nil {
			return appendPlainMaybeQuoted(b, fmt.Sprint(x))
		}
		return appendPlainMaybeQuoted(b, string(enc))
	}
}

// appendPlainMaybeQuoted 는 공백·따옴표 같은 구분 문자가 있거나 비어 있을 때만 따옴표로 감싼다.
func appendPlainMaybeQuoted(b []byte, s string) []byte {
	if !plainNeedsQuote(s) {
		return append(b, s...)
	}
	return appendPlainQuoted(b, s)
}

func appendPlainQuoted(b []byte, s string) []byte {
	b = append(b, '"')
	b = appendPlainEscaped(b, s)
	return append(b, '"')
}

func plainNeedsQuote(s string) bool {
	if s == "" {
		return true
	}
	for i := range len(s) {
		switch ch := s[i]; ch {
		case ' ', '"', '=', '\\':
			return true
		default:
			if ch < 0x20 || ch == 0x7f {
				return true
			}
		}
	}
	return false
}

// appendPlainEscaped 는 줄바꿈과 따옴표를 escape 해 사건 하나가 한 줄을 넘지 않게 한다.
func appendPlainEscaped(b []byte, s string) []byte {
	for i := range len(s) {
		switch ch := s[i]; ch {
		case '\\':
			b = append(b, '\\', '\\')
		case '"':
			b = append(b, '\\', '"')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			if ch < 0x20 || ch == 0x7f {
				b = append(b, '\\', 'x', hexDigits[ch>>4], hexDigits[ch&0xf])
				continue
			}
			b = append(b, ch)
		}
	}
	return b
}

const hexDigits = "0123456789abcdef"

// --- json 인코더 ---

// appendJSON 은 field 순서를 지키려고 map 없이 직접 조립한다.
func appendJSON(b []byte, ts string, level Level, c Component, msg string, err error, ctx Context, data Data) []byte {
	b = append(b, `{"ts":`...)
	b = appendJSONString(b, ts)
	b = append(b, `,"level":`...)
	b = appendJSONString(b, string(level))
	b = append(b, `,"component":`...)
	b = appendJSONString(b, string(c))
	b = append(b, `,"msg":`...)
	b = appendJSONString(b, msg)
	if err != nil {
		b = append(b, `,"error":`...)
		b = appendJSONString(b, err.Error())
	}

	b = jsonString(b, "cr", ctx.CR)
	b = jsonString(b, "uid", ctx.UID)
	b = jsonString(b, "role", ctx.Role)
	b = jsonString(b, "member", ctx.Member)
	if ctx.Target {
		b = append(b, `,"target":true`...)
	}
	b = jsonString(b, "transition", ctx.Transition)
	b = jsonString(b, "phase", ctx.Phase)
	b = jsonString(b, "step", ctx.Step)
	b = jsonString(b, "outcome", string(ctx.Outcome))
	b = jsonString(b, "exit", ctx.Exit)
	if ctx.Contract != 0 {
		b = append(b, `,"contract":`...)
		b = strconv.AppendInt(b, int64(ctx.Contract), 10)
	}
	if ctx.Generation != 0 {
		b = append(b, `,"generation":`...)
		b = strconv.AppendInt(b, ctx.Generation, 10)
	}

	if keys := sortedKeys(data); len(keys) > 0 {
		b = append(b, `,"data":{`...)
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendJSONString(b, k)
			b = append(b, ':')
			b = appendJSONValue(b, data[k])
		}
		b = append(b, '}')
	}
	return append(b, '}')
}

func jsonString(b []byte, key, val string) []byte {
	if val == "" {
		return b
	}
	b = append(b, ',')
	b = appendJSONString(b, key)
	b = append(b, ':')
	return appendJSONString(b, val)
}

func appendJSONValue(b []byte, v any) []byte {
	switch x := normalize(v).(type) {
	case nil:
		return append(b, "null"...)
	case string:
		return appendJSONString(b, x)
	case bool:
		return strconv.AppendBool(b, x)
	case int64:
		return strconv.AppendInt(b, x, 10)
	case uint64:
		return strconv.AppendUint(b, x, 10)
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			// json 에 없는 값은 문자열로 남긴다.
			return appendJSONString(b, strconv.FormatFloat(x, 'g', -1, 64))
		}
		return strconv.AppendFloat(b, x, 'g', -1, 64)
	default:
		enc, err := json.Marshal(x)
		if err != nil {
			return appendJSONString(b, fmt.Sprint(x))
		}
		return append(b, enc...)
	}
}

// appendJSONString 은 JSON 문자열을 낸다. 제어 문자를 escape 하므로 한 사건이 한 줄을 넘지 않는다.
// HTML escape 는 하지 않는다. 로그는 HTML 문서에 끼워 넣는 값이 아니다.
func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := 0; i < len(s); {
		if ch := s[i]; ch < utf8.RuneSelf {
			i++
			switch ch {
			case '"':
				b = append(b, '\\', '"')
			case '\\':
				b = append(b, '\\', '\\')
			case '\n':
				b = append(b, '\\', 'n')
			case '\r':
				b = append(b, '\\', 'r')
			case '\t':
				b = append(b, '\\', 't')
			case '\b':
				b = append(b, '\\', 'b')
			case '\f':
				b = append(b, '\\', 'f')
			default:
				if ch < 0x20 {
					b = append(b, '\\', 'u', '0', '0', hexDigits[ch>>4], hexDigits[ch&0xf])
					continue
				}
				b = append(b, ch)
			}
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			// 잘못된 UTF-8 은 replacement 문자로 바꾼다. 깨진 바이트를 그대로 흘리면 줄이 JSON 이 아니게 된다.
			b = append(b, '\\', 'u', 'f', 'f', 'f', 'd')
			i++
			continue
		}
		b = append(b, s[i:i+size]...)
		i += size
	}
	return append(b, '"')
}
