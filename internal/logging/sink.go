// §5.16 · internal/logging · controller-runtime 어댑터
//
// controller-runtime 은 logr 로 기록하므로 그 호출을 같은 사건 어휘로 옮긴다.
// V(0) 은 info, V(1) 이상은 판단 근거이므로 debug 다. keysAndValues 의 key 가 공통 context field 이름과
// 같고 값의 타입도 맞으면 context 로, 아니면 data 로 간다. 타입이 맞지 않는 값을 공통 좌표에 넣으면
// dashboard·query 가 의존하는 좌표의 의미가 깨지므로 그때도 data 로 보낸다.
package logging

import (
	"fmt"

	"github.com/go-logr/logr"
)

// Sink 는 이 출력기에 사건을 넣는 logr.LogSink 다. 모든 사건은 c 가 소유한다.
func (l *Logger) Sink(c Component) logr.LogSink {
	return sink{logger: l, component: c}
}

type sink struct {
	logger    *Logger
	component Component
	ctx       Context
	data      Data
	// name 은 logr 의 WithName 이 쌓은 이름이다. context 어휘는 닫혀 있어 새 공통 field 를 만들지 않고,
	// 사건별 값인 data.name 으로 남긴다(controller-runtime 의 어떤 logger 가 낸 사건인지 가릴 수 있게).
	name string
}

// Init 은 쓰지 않는다. 기록 시각은 이 패키지의 시계가 찍고 caller frame 은 남기지 않는다.
func (s sink) Init(logr.RuntimeInfo) {}

// Enabled 는 V(0) 은 항상, V(1) 이상은 development 에서만 낸다.
func (s sink) Enabled(level int) bool {
	if level <= 0 {
		return true
	}
	return s.logger.development
}

func (s sink) Info(level int, msg string, keysAndValues ...any) {
	ctx, data := s.event(keysAndValues)
	if level <= 0 {
		s.logger.Info(s.component, msg, ctx, data)
		return
	}
	s.logger.Debug(s.component, msg, ctx, data)
}

func (s sink) Error(err error, msg string, keysAndValues ...any) {
	ctx, data := s.event(keysAndValues)
	s.logger.Error(s.component, msg, err, ctx, data)
}

func (s sink) WithValues(keysAndValues ...any) logr.LogSink {
	ctx, data := s.split(keysAndValues)
	return sink{logger: s.logger, component: s.component, ctx: ctx, data: data, name: s.name}
}

func (s sink) WithName(name string) logr.LogSink {
	next := s
	if next.name == "" {
		next.name = name
	} else {
		next.name = next.name + "." + name
	}
	return next
}

// event 는 사건 하나의 context 와 data 다. WithName 이 쌓은 이름은 기록할 때만 data.name 으로 붙는다.
// 호출자가 직접 넣은 name 이 있으면 그 값을 남긴다.
func (s sink) event(keysAndValues []any) (Context, Data) {
	ctx, data := s.split(keysAndValues)
	if s.name == "" {
		return ctx, data
	}
	if data == nil {
		data = make(Data, 1)
	}
	if _, ok := data["name"]; !ok {
		data["name"] = s.name
	}
	return ctx, data
}

// split 은 쌓인 값과 이번 호출의 keysAndValues 를 context 와 data 로 나눈다.
// 이번 호출의 값이 쌓인 값을 덮고, 원본 sink 의 map 은 공유하지 않는다.
func (s sink) split(keysAndValues []any) (Context, Data) {
	ctx := s.ctx
	var data Data
	if len(s.data) > 0 || len(keysAndValues) > 0 {
		data = make(Data, len(s.data)+len(keysAndValues)/2)
		for k, v := range s.data {
			data[k] = v
		}
	}

	for i := 0; i < len(keysAndValues); i += 2 {
		key, ok := keysAndValues[i].(string)
		if !ok {
			key = fmt.Sprint(keysAndValues[i])
		}
		var val any
		if i+1 < len(keysAndValues) {
			val = keysAndValues[i+1]
		}
		// 짝이 없는 마지막 key 는 값 없이 남긴다(logr 규약을 어긴 호출이라도 key 를 잃지 않게).
		if applyContextValue(&ctx, key, val) {
			continue
		}
		data[key] = val
	}

	if len(data) == 0 {
		return ctx, nil
	}
	return ctx, data
}

// applyContextValue 는 key 가 공통 context field 이고 값의 타입이 맞을 때만 좌표에 넣는다.
func applyContextValue(c *Context, key string, val any) bool {
	switch key {
	case "cr":
		return setContextString(&c.CR, val)
	case "uid":
		return setContextString(&c.UID, val)
	case "role":
		return setContextString(&c.Role, val)
	case "member":
		return setContextString(&c.Member, val)
	case "target":
		b, ok := val.(bool)
		if !ok {
			return false
		}
		// target=false 는 남기지 않는다. 실제 target 을 관측한 사건에만 붙는 좌표다.
		if b {
			c.Target = true
		}
		return true
	case "transition":
		return setContextString(&c.Transition, val)
	case "phase":
		return setContextString(&c.Phase, val)
	case "step":
		return setContextString(&c.Step, val)
	case "outcome":
		// 닫힌 값만 받는다. 자유로운 오류 문장은 outcome 이 아니라 data 로 간다.
		var o Outcome
		switch v := val.(type) {
		case Outcome:
			o = v
		case string:
			o = Outcome(v)
		default:
			return false
		}
		if !o.Valid() {
			return false
		}
		c.Outcome = o
		return true
	case "exit":
		return setContextString(&c.Exit, val)
	case "contract":
		n, ok := contextInt(val)
		if !ok {
			return false
		}
		c.Contract = int32(n)
		return true
	case "generation":
		n, ok := contextInt(val)
		if !ok {
			return false
		}
		c.Generation = n
		return true
	}
	return false
}

func setContextString(dst *string, val any) bool {
	s, ok := val.(string)
	if !ok {
		return false
	}
	if s != "" {
		*dst = s
	}
	return true
}

func contextInt(val any) (int64, bool) {
	switch n := val.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	}
	return 0, false
}
