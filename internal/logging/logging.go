// Package logging builds the operator's root logger. It offers two encoders:
// a human-facing "pretty" single-line format that leads with the event, and a
// structured "json" format for log pipelines (Datadog/CloudWatch). The operator
// is namespace-scoped, so the namespace is emitted once at startup rather than
// repeated on every line.
package logging

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

// Encoder format identifiers accepted by New.
const (
	FormatPretty = "pretty"
	FormatJSON   = "json"
)

// Truncate caps a string at 300 characters with an ellipsis, so a long reason
// string does not blow out a single log field.
func Truncate(value string) string {
	const max = 300
	if len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

// FormatSeconds renders a duration for logs as seconds with millisecond
// precision, e.g. "1.105s", so every duration field reads the same.
func FormatSeconds(d time.Duration) string {
	return fmt.Sprintf("%.3fs", d.Seconds())
}

var bufferPool = buffer.NewPool()

// New returns the root logr.Logger for the operator. format selects the encoder
// ("pretty" default, or "json"); devel lowers the level so V(1) trace lines are
// visible and is kept for --zap-devel compatibility.
func New(format string, devel bool) logr.Logger {
	level := zapcore.InfoLevel
	if devel {
		// zapr maps logr V(n) to zap level -n, so V(1) is DebugLevel(-1).
		level = zapcore.DebugLevel
	}

	var encoder zapcore.Encoder
	switch Normalize(format) {
	case FormatJSON:
		encoder = zapcore.NewJSONEncoder(jsonEncoderConfig())
	default:
		encoder = newPrettyEncoder()
	}

	sink := zapcore.Lock(zapcore.AddSync(os.Stderr))
	core := zapcore.NewCore(encoder, sink, level)
	opts := []zap.Option{zap.ErrorOutput(sink)}
	if devel {
		opts = append(opts, zap.Development())
	}
	return zapr.NewLogger(zap.New(core, opts...))
}

// Normalize maps an arbitrary --log-format value to a supported encoder,
// falling back to pretty for empty/unknown input.
func Normalize(format string) string {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case FormatJSON:
		return FormatJSON
	default:
		return FormatPretty
	}
}

func jsonEncoderConfig() zapcore.EncoderConfig {
	cfg := zap.NewProductionEncoderConfig()
	cfg.TimeKey = "ts"
	cfg.LevelKey = "level"
	cfg.NameKey = "source"
	cfg.MessageKey = "summary"
	cfg.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.EncodeDuration = zapcore.StringDurationEncoder
	cfg.EncodeLevel = zapcore.LowercaseLevelEncoder
	return cfg
}

// prettyEncoder renders an event-centric single line:
//
//	15:04:05.000  INFO   reconcile  [cr]  <message>  key=val key=val
//
// It embeds a MapObjectEncoder to satisfy the ObjectEncoder half of
// zapcore.Encoder (accumulating WithValues context fields), and implements
// Clone and EncodeEntry itself.
type prettyEncoder struct {
	*zapcore.MapObjectEncoder
}

func newPrettyEncoder() *prettyEncoder {
	return &prettyEncoder{MapObjectEncoder: zapcore.NewMapObjectEncoder()}
}

func (e *prettyEncoder) Clone() zapcore.Encoder {
	clone := zapcore.NewMapObjectEncoder()
	for k, v := range e.Fields {
		clone.Fields[k] = v
	}
	return &prettyEncoder{MapObjectEncoder: clone}
}

func (e *prettyEncoder) EncodeEntry(ent zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
	line := bufferPool.Get()

	line.AppendString(ent.Time.Format("15:04:05.000"))
	line.AppendString("  ")
	line.AppendString(padRight(levelLabel(ent.Level), 5))
	line.AppendString("  ")
	if ent.LoggerName != "" {
		line.AppendString(ent.LoggerName)
		line.AppendString("  ")
	}

	merged := make(map[string]interface{}, len(e.Fields)+len(fields))
	for k, v := range e.Fields {
		merged[k] = v
	}
	if len(fields) > 0 {
		entry := zapcore.NewMapObjectEncoder()
		for i := range fields {
			fields[i].AddTo(entry)
		}
		for k, v := range entry.Fields {
			merged[k] = v
		}
	}

	// The operator is namespace-scoped; the namespace is logged once at
	// startup, so drop it from every line. cr identifies which resource and
	// leads the message in brackets.
	delete(merged, "namespace")
	// The subject leads the message in brackets: the cr when present, else the
	// cluster for cluster-scoped logs (the rds/discovery paths dedup across CRs
	// and carry no single cr). Whichever is bracketed is removed from the
	// trailing fields so the subject is never printed twice.
	subjectKey := ""
	if _, ok := merged["cr"]; ok {
		subjectKey = "cr"
	} else if _, ok := merged["cluster"]; ok {
		subjectKey = "cluster"
	}
	if subjectKey != "" {
		subject := merged[subjectKey]
		delete(merged, subjectKey)
		line.AppendString("[")
		line.AppendString(toString(subject))
		line.AppendString("]  ")
	}

	line.AppendString(ent.Message)
	// Detail rides after the summary as "— <detail>", set apart from the trailing
	// attrs. It is removed from the field map so it is not also printed as an attr.
	if detail, ok := merged["detail"]; ok {
		delete(merged, "detail")
		if s := toString(detail); s != "" {
			line.AppendString(" — ")
			line.AppendString(s)
		}
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := merged[k]
		if isEmptyValue(v) {
			continue
		}
		line.AppendString("  ")
		line.AppendString(k)
		line.AppendByte('=')
		line.AppendString(toString(v))
	}

	if ent.Stack != "" {
		line.AppendByte('\n')
		line.AppendString(ent.Stack)
	}
	line.AppendByte('\n')
	return line, nil
}

func levelLabel(l zapcore.Level) string {
	switch {
	case l >= zapcore.FatalLevel:
		return "FATAL"
	case l >= zapcore.PanicLevel:
		return "PANIC"
	case l >= zapcore.DPanicLevel:
		return "DPANIC"
	case l >= zapcore.ErrorLevel:
		return "ERROR"
	case l == zapcore.WarnLevel:
		return "WARN"
	case l == zapcore.InfoLevel:
		return "INFO"
	default:
		return "DEBUG"
	}
}

func padRight(s string, width int) string {
	if len(s) >= width {
		return s
	}
	return s + strings.Repeat(" ", width-len(s))
}

func toString(v interface{}) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	case []string:
		return strings.Join(t, ",")
	case []interface{}:
		parts := make([]string, 0, len(t))
		for _, item := range t {
			parts = append(parts, toString(item))
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(v)
	}
}

func isEmptyValue(v interface{}) bool {
	switch t := v.(type) {
	case nil:
		return true
	case string:
		return t == ""
	case []interface{}:
		return len(t) == 0
	case []string:
		return len(t) == 0
	default:
		return false
	}
}
