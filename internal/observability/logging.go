package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"regexp"
)

// tokenPattern matches the wire form of every credential Foreman handles
// (daemon credential, server mdt_/mul_). Log lines must never carry
// a token in clear (§9.1); the redacting handler below makes that
// structural instead of relying on call-site discipline.
var tokenPattern = regexp.MustCompile(`(fmj|mdt|mul|mat)_[A-Za-z0-9_-]{8,}` +
	// Vendor shapes that appear in agent environments rather than on
	// Foreman's own wire: the ops payload preview must scrub them too.
	`|gh[pousr]_[A-Za-z0-9]{20,}` +
	`|github_pat_[A-Za-z0-9_]{20,}` +
	`|sk-[A-Za-z0-9_-]{16,}` +
	`|xox[abprs]-[A-Za-z0-9-]{10,}` +
	`|AKIA[0-9A-Z]{16}` +
	`|eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`)

const redactedValue = "[redacted]"

// NewLogger builds the process logger: single-line JSON via
// slog.JSONHandler with the contract's fixed fields — ts (renamed from
// slog's "time"), level, msg, component. The returned logger redacts token
// values and any attr keyed "auth_token" before they reach w.
//
// An empty component leaves the logger untagged: the composition root uses
// that as the shared base, so components that tag their own component
// (slog.Default().With("component", …)) emit exactly one component field.
func NewLogger(w io.Writer, level slog.Level, component string) *slog.Logger {
	jsonHandler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		// The fixed field is called ts (§9.1), not
		// slog's default "time".
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				a.Key = "ts"
			}
			return a
		},
	})
	log := slog.New(&redactHandler{next: jsonHandler})
	if component == "" {
		return log
	}
	return log.With("component", component)
}

// redactHandler scrubs credentials from every record. Callers must still
// never log a full task payload; this is the last line of defense, not the
// primary mechanism.
type redactHandler struct {
	next slog.Handler
}

func (h *redactHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *redactHandler) Handle(ctx context.Context, r slog.Record) error {
	scrubbed := slog.NewRecord(r.Time, r.Level, redactString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		scrubbed.AddAttrs(redactAttr(a))
		return true
	})
	return h.next.Handle(ctx, scrubbed)
}

func (h *redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	// Pre-bound attrs ride every record without passing through Handle, so
	// they must be scrubbed here or With("auth_token", tok) would leak.
	scrubbed := make([]slog.Attr, 0, len(attrs))
	for _, a := range attrs {
		scrubbed = append(scrubbed, redactAttr(a))
	}
	return &redactHandler{next: h.next.WithAttrs(scrubbed)}
}

func (h *redactHandler) WithGroup(name string) slog.Handler {
	return &redactHandler{next: h.next.WithGroup(name)}
}

// redactAttr rewrites one attribute; groups recurse so a token nested in a
// grouped value cannot leak either.
func redactAttr(a slog.Attr) slog.Attr {
	if a.Key == "auth_token" {
		return slog.String(a.Key, redactedValue)
	}
	a.Value = a.Value.Resolve()
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, redactString(a.Value.String()))
	case slog.KindGroup:
		attrs := a.Value.Group()
		scrubbed := make([]slog.Attr, 0, len(attrs))
		for _, ga := range attrs {
			scrubbed = append(scrubbed, redactAttr(ga))
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(scrubbed...)}
	case slog.KindAny:
		// Errors and other non-native values arrive here as-is; their
		// rendered text is what reaches the line, so scrub it too.
		v := a.Value.Any()
		if v == nil {
			return a
		}
		if err, ok := v.(error); ok {
			// Mirror slog.JSONHandler's KindAny dispatch: Marshaler errors
			// render via MarshalJSON, only plain errors via Error(). Dropping
			// this exception would silently flatten the former to text.
			if _, jm := v.(json.Marshaler); !jm {
				return slog.String(a.Key, redactString(err.Error()))
			}
		}
		// Non-error values, and errors implementing json.Marshaler, keep
		// their JSON shape: encode, scrub the encoded text, emit raw bytes.
		encoded, err := json.Marshal(v)
		if err != nil {
			return slog.String(a.Key, redactString(fmt.Sprint(v)))
		}
		return slog.Attr{Key: a.Key, Value: slog.AnyValue(json.RawMessage(redactString(string(encoded))))}
	}
	return a
}

func redactString(s string) string {
	return tokenPattern.ReplaceAllString(s, redactedValue)
}
