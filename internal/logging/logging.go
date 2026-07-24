// Package logging owns the structured event contract and the two supported
// output formats shared by the manager and in-pod agent.
package logging

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

// Format is a supported process log format.
type Format string

const (
	// FormatPlain is the human-facing single-line format.
	FormatPlain Format = "plain"
	// FormatJSON emits one complete JSON object per event.
	FormatJSON Format = "json"
)

// Event sources are the meaning-level origin vocabulary: the scenario or
// subsystem that produced an event, not the pump that emitted it. Plain output
// prints the source as a fixed-width column; JSON carries it as "source".
// Every name must fit SourceColumnWidth — the runtime test locks the list.
const (
	SourceFailover      = "failover"
	SourceBlueGreen     = "bluegreen"
	SourceReaders       = "readers"
	SourceFallback      = "fallback"
	SourceHealth        = "health"
	SourceTopology      = "topology"
	SourceUpgrade       = "upgrade"
	SourceContract      = "contract"
	SourceRDSPeriodic   = "rds.periodic"
	SourceRDSImmediate  = "rds.immediate"
	SourceApplyWorkload = "apply.workload"
	SourceApplyRouting  = "apply.routing"
	SourceReconcile     = "runtime.reconcile"
	SourceSchedule      = "runtime.schedule"
	SourceOwnership     = "runtime.ownership"
	SourceAgentInit     = "agent.init"
	SourceAgentApply    = "agent.apply"
	SourceAgentAdmin    = "agent.admin"

	// SourceColumnWidth is the plain encoder's fixed source column width.
	SourceColumnWidth = 19

	// sourceFieldKey carries Event.Source to the core. It is deliberately not
	// "source": events legitimately use that key as a data attribute (e.g. the
	// blue/green source cluster), and the reserved dotted key cannot collide.
	sourceFieldKey = "logging.source"
)

// Sources lists the canonical vocabulary for the width lock test.
var Sources = []string{
	SourceFailover, SourceBlueGreen, SourceReaders, SourceFallback,
	SourceHealth, SourceTopology, SourceUpgrade, SourceContract,
	SourceRDSPeriodic, SourceRDSImmediate,
	SourceApplyWorkload, SourceApplyRouting,
	SourceReconcile, SourceSchedule, SourceOwnership,
	SourceAgentInit, SourceAgentApply, SourceAgentAdmin,
}

// ParseFormat accepts only the public log formats. Zap's hybrid console
// encoder is deliberately not exposed: plain is for people, JSON is for log
// pipelines, and a third in-between representation has no stable use here.
func ParseFormat(value string) (Format, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", string(FormatPlain):
		return FormatPlain, nil
	case string(FormatJSON):
		return FormatJSON, nil
	default:
		return "", fmt.Errorf("unsupported log format %q (want plain or json)", value)
	}
}

// New builds a logr logger with the same format contract for manager and
// agent. Development mode enables V(1) diagnostics; production keeps INFO as
// the lowest visible level.
func New(format Format, development bool) logr.Logger {
	level := zapcore.InfoLevel
	if development {
		level = zapcore.DebugLevel
	}

	var encoder zapcore.Encoder
	if format == FormatJSON {
		encoder = zapcore.NewJSONEncoder(jsonEncoderConfig())
	} else {
		encoder = newPlainEncoder()
	}

	sink := zapcore.Lock(zapcore.AddSync(os.Stderr))
	var core zapcore.Core = sourceCore{zapcore.NewCore(encoder, sink, level)}
	options := []zap.Option{zap.ErrorOutput(sink)}
	if development {
		options = append(options, zap.Development())
	}
	return zapr.NewLogger(zap.New(core, options...))
}

func jsonEncoderConfig() zapcore.EncoderConfig {
	cfg := zap.NewProductionEncoderConfig()
	cfg.TimeKey = "ts"
	cfg.LevelKey = "level"
	cfg.NameKey = "source"
	cfg.MessageKey = "summary"
	cfg.EncodeTime = zapcore.ISO8601TimeEncoder
	cfg.EncodeDuration = zapcore.StringDurationEncoder
	cfg.EncodeLevel = cappedJSONLevelEncoder
	return cfg
}

func cappedJSONLevelEncoder(level zapcore.Level, encoder zapcore.PrimitiveArrayEncoder) {
	zapcore.LowercaseLevelEncoder(cappedLevel(level), encoder)
}

func cappedLevel(level zapcore.Level) zapcore.Level {
	if level >= zapcore.ErrorLevel {
		return zapcore.ErrorLevel
	}
	return level
}

// sourceCore promotes an event's reserved source field into the entry's
// logger name, so both encoders render the meaning-level source through the
// one name channel (plain's fixed column, JSON's "source") and the reserved
// field never leaks as a data attribute.
type sourceCore struct{ zapcore.Core }

func (c sourceCore) With(fields []zapcore.Field) zapcore.Core {
	return sourceCore{c.Core.With(fields)}
}

func (c sourceCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(entry.Level) {
		return checked.AddCore(entry, c)
	}
	return checked
}

func (c sourceCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	kept := fields
	for i := range fields {
		if fields[i].Key == sourceFieldKey {
			if fields[i].Type == zapcore.StringType && fields[i].String != "" {
				entry.LoggerName = fields[i].String
			}
			kept = append(append([]zapcore.Field(nil), fields[:i]...), fields[i+1:]...)
			break
		}
	}
	return c.Core.Write(entry, kept)
}

var bufferPool = buffer.NewPool()

// plainEncoder renders an event-centric single line:
//
//	15:04:05.000  INFO   reconcile  [cr]  message  key=value
type plainEncoder struct {
	*zapcore.MapObjectEncoder
}

func newPlainEncoder() *plainEncoder {
	return &plainEncoder{MapObjectEncoder: zapcore.NewMapObjectEncoder()}
}

func (e *plainEncoder) Clone() zapcore.Encoder {
	clone := zapcore.NewMapObjectEncoder()
	for key, value := range e.Fields {
		clone.Fields[key] = value
	}
	return &plainEncoder{MapObjectEncoder: clone}
}

func (e *plainEncoder) EncodeEntry(entry zapcore.Entry, fields []zapcore.Field) (*buffer.Buffer, error) {
	line := bufferPool.Get()
	line.AppendString(entry.Time.Format("15:04:05.000"))
	line.AppendString("  ")
	line.AppendString(padRight(levelLabel(entry.Level), 5))
	line.AppendString("  ")
	// The source column is fixed-width so scanning many lines stays columnar;
	// an overlong name shifts only its own line rather than being truncated.
	line.AppendString(padRight(entry.LoggerName, SourceColumnWidth))
	line.AppendString("  ")

	merged := make(map[string]any, len(e.Fields)+len(fields))
	for key, value := range e.Fields {
		merged[key] = value
	}
	if len(fields) > 0 {
		encoded := zapcore.NewMapObjectEncoder()
		for i := range fields {
			fields[i].AddTo(encoded)
		}
		for key, value := range encoded.Fields {
			merged[key] = value
		}
	}

	resourceContext := valueString(merged["controllerKind"]) == "PgBouncerAurora"
	if _, ok := merged["PgBouncerAurora"]; ok {
		resourceContext = true
	}
	subjectKey := ""
	if _, ok := merged["cr"]; ok {
		subjectKey = "cr"
	} else if _, ok := merged["cluster"]; ok {
		subjectKey = "cluster"
	} else if resourceContext {
		if _, ok := merged["name"]; ok {
			subjectKey = "name"
		}
	}
	subject := ""
	if subjectKey != "" {
		subject = valueString(merged[subjectKey])
	}
	for _, key := range []string{
		"namespace",
		"controller",
		"controllerGroup",
		"controllerKind",
		"PgBouncerAurora",
		"reconcileID",
	} {
		delete(merged, key)
	}
	if resourceContext {
		delete(merged, "name")
	}
	if subject != "" {
		line.AppendString("[")
		line.AppendString(subject)
		line.AppendString("]  ")
	}
	delete(merged, subjectKey)

	line.AppendString(entry.Message)
	if detail, ok := merged["detail"]; ok {
		delete(merged, "detail")
		if value := valueString(detail); value != "" {
			line.AppendString(" - ")
			line.AppendString(value)
		}
	}

	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := merged[key]
		if emptyValue(value) {
			continue
		}
		line.AppendString("  ")
		line.AppendString(key)
		line.AppendByte('=')
		line.AppendString(valueString(value))
	}

	if entry.Stack != "" {
		line.AppendByte('\n')
		line.AppendString(entry.Stack)
	}
	line.AppendByte('\n')
	return line, nil
}

func levelLabel(level zapcore.Level) string {
	switch level = cappedLevel(level); {
	case level == zapcore.ErrorLevel:
		return "ERROR"
	case level == zapcore.WarnLevel:
		return "WARN"
	case level == zapcore.InfoLevel:
		return "INFO"
	default:
		return "DEBUG"
	}
}

func padRight(value string, width int) string {
	if len(value) >= width {
		return value
	}
	return value + strings.Repeat(" ", width-len(value))
}

func valueString(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case error:
		return typed.Error()
	case []string:
		return strings.Join(typed, ",")
	case []any:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			parts = append(parts, valueString(item))
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(value)
	}
}

func emptyValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return true
	case string:
		return typed == ""
	case []any:
		return len(typed) == 0
	case []string:
		return len(typed) == 0
	default:
		return false
	}
}

// Event is a log-on-change record. Summary is a stable short action. Detail
// adds a cause, action, or effect only when Attrs do not already say it.
// Attrs carries structured values, and Err marks an error-level event. Debug
// routes the event to verbosity 1. Source names
// the meaning-level origin (a Source* constant); when set it replaces the
// emitting pump's logger name in the output, so the line says which scenario
// or subsystem the fact belongs to. Empty keeps the emitter's name.
type Event struct {
	Source  string
	Summary string
	Detail  string
	Attrs   []any
	Err     error
	Debug   bool
}

// Emit writes events through the caller's configured logger.
func Emit(logger logr.Logger, events []Event) {
	for _, event := range events {
		attrs := make([]any, 0, len(event.Attrs)+4)
		if event.Source != "" {
			attrs = append(attrs, sourceFieldKey, event.Source)
		}
		if event.Detail != "" {
			attrs = append(attrs, "detail", event.Detail)
		}
		attrs = append(attrs, event.Attrs...)
		if event.Err != nil {
			logger.Error(event.Err, event.Summary, attrs...)
			continue
		}
		if event.Debug {
			logger.V(1).Info(event.Summary, attrs...)
			continue
		}
		logger.Info(event.Summary, attrs...)
	}
}
