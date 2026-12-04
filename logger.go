// SPDX-License-Identifier: MIT

package profinet

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
)

// Logger is the logging interface accepted by controllers, devices and the protocol engines.
// Implement it to integrate any logging library.
//
// Logging is silent by default. A controller and a device call the Logger
// on a goroutine of their own, through a bounded queue: an entry that
// does not fit is dropped and the count is logged before the next entry
// (OBSERVABILITY.md). Components used on their own call it on the
// protocol path, so there its methods must not block.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// NopLogger returns a Logger that discards everything.
func NopLogger() Logger { return nopLogger{} }

type nopLogger struct{}

func (nopLogger) Debugf(string, ...any) {}
func (nopLogger) Infof(string, ...any)  {}
func (nopLogger) Warnf(string, ...any)  {}
func (nopLogger) Errorf(string, ...any) {}

// NewStdLogger wraps a standard library logger. Each message is prefixed
// with its level. A nil l logs to os.Stderr with the standard flags.
func NewStdLogger(l *log.Logger) Logger {
	if l == nil {
		l = log.New(os.Stderr, "", log.LstdFlags)
	}
	return stdLogger{l}
}

type stdLogger struct{ l *log.Logger }

func (s stdLogger) Debugf(f string, a ...any) { s.l.Printf("DEBUG "+f, a...) }
func (s stdLogger) Infof(f string, a ...any)  { s.l.Printf("INFO  "+f, a...) }
func (s stdLogger) Warnf(f string, a ...any)  { s.l.Printf("WARN  "+f, a...) }
func (s stdLogger) Errorf(f string, a ...any) { s.l.Printf("ERROR "+f, a...) }

// FieldLogger extends [Logger] with structured key-value logging.
// [NewSlogLogger] returns such a logger. The library finds it by a type
// assertion on the configured Logger and logs through it, as a constant
// message with fields: the DCP responder's audit event (dcp.Policy.Audit,
// message "dcp audit", fields "source", "service", "outcome", "block",
// "qualifier" and "error"), and the entries that belong to a request (see
// [ContextLogger]) when the Logger is not a ContextLogger. Every other
// entry is logged through the printf methods. A wrapper around a
// FieldLogger must implement FieldLogger itself to keep the fields.
//
// keysAndValues alternate string keys and values, as in log/slog.
type FieldLogger interface {
	Logger

	// With returns a logger that adds the given fields to every entry.
	With(keysAndValues ...any) FieldLogger

	DebugKV(msg string, keysAndValues ...any)
	InfoKV(msg string, keysAndValues ...any)
	WarnKV(msg string, keysAndValues ...any)
	ErrorKV(msg string, keysAndValues ...any)
}

// ContextLogger extends [Logger] with context-aware structured logging, so
// that a handler can pick trace and span identifiers out of the context.
// NewSlogLogger's result implements it. When the configured Logger
// implements it, the entries that belong to a request are logged through
// it, as a constant message with fields, with the context the request was
// called with: an application's call (a refusal of an allow-list, a DCP
// Identify, a re-parameterization) with the caller's context, a peer's
// request (an RPC call a device or rpc.Server serves, a decision on a
// Connect, a record or a DCP Set) with the context its handler or
// decision gets. OBSERVABILITY.md lists them. Without it such an entry
// goes to FieldLogger, else to the printf method of its level as
// "message key=value ...". Entries that belong to no request (the
// lifecycles, the background goroutines) use the printf methods.
type ContextLogger interface {
	Logger

	DebugContext(ctx context.Context, msg string, keysAndValues ...any)
	InfoContext(ctx context.Context, msg string, keysAndValues ...any)
	WarnContext(ctx context.Context, msg string, keysAndValues ...any)
	ErrorContext(ctx context.Context, msg string, keysAndValues ...any)
}

// NewSlogLogger wraps a slog.Handler. The result implements [FieldLogger] and
// [ContextLogger], so the library logs structured fields through it; messages
// are only built when the handler is enabled for their level. A nil handler
// returns a no-op logger.
func NewSlogLogger(h slog.Handler) Logger {
	if h == nil {
		return nopLogger{}
	}
	return &slogLogger{h: h, l: slog.New(h)}
}

// NewSlogFieldLogger is [NewSlogLogger] with the result typed as a
// [FieldLogger], for callers that want to add fields with With before handing
// the logger to a controller or device. A nil handler returns a no-op logger.
func NewSlogFieldLogger(h slog.Handler) FieldLogger {
	if h == nil {
		return nopFieldLogger{}
	}
	return &slogLogger{h: h, l: slog.New(h)}
}

type nopFieldLogger struct{ nopLogger }

func (n nopFieldLogger) With(...any) FieldLogger { return n }
func (nopFieldLogger) DebugKV(string, ...any)    {}
func (nopFieldLogger) InfoKV(string, ...any)     {}
func (nopFieldLogger) WarnKV(string, ...any)     {}
func (nopFieldLogger) ErrorKV(string, ...any)    {}

type slogLogger struct {
	h slog.Handler
	l *slog.Logger
}

func (s *slogLogger) logf(level slog.Level, f string, a []any) {
	if s.h.Enabled(context.Background(), level) {
		s.l.Log(context.Background(), level, fmt.Sprintf(f, a...))
	}
}

func (s *slogLogger) Debugf(f string, a ...any) { s.logf(slog.LevelDebug, f, a) }
func (s *slogLogger) Infof(f string, a ...any)  { s.logf(slog.LevelInfo, f, a) }
func (s *slogLogger) Warnf(f string, a ...any)  { s.logf(slog.LevelWarn, f, a) }
func (s *slogLogger) Errorf(f string, a ...any) { s.logf(slog.LevelError, f, a) }

func (s *slogLogger) With(kv ...any) FieldLogger {
	l := s.l.With(kv...)
	return &slogLogger{h: l.Handler(), l: l}
}

func (s *slogLogger) DebugKV(msg string, kv ...any) { s.l.Debug(msg, kv...) }
func (s *slogLogger) InfoKV(msg string, kv ...any)  { s.l.Info(msg, kv...) }
func (s *slogLogger) WarnKV(msg string, kv ...any)  { s.l.Warn(msg, kv...) }
func (s *slogLogger) ErrorKV(msg string, kv ...any) { s.l.Error(msg, kv...) }

func (s *slogLogger) DebugContext(ctx context.Context, msg string, kv ...any) {
	s.l.DebugContext(ctx, msg, kv...)
}
func (s *slogLogger) InfoContext(ctx context.Context, msg string, kv ...any) {
	s.l.InfoContext(ctx, msg, kv...)
}
func (s *slogLogger) WarnContext(ctx context.Context, msg string, kv ...any) {
	s.l.WarnContext(ctx, msg, kv...)
}
func (s *slogLogger) ErrorContext(ctx context.Context, msg string, kv ...any) {
	s.l.ErrorContext(ctx, msg, kv...)
}

// DebugEnabled reports whether the handler takes debug entries. A device
// and a controller keep its answer and skip debug entries, without
// building them, while it is false; they ask again after each entry they
// deliver.
func (s *slogLogger) DebugEnabled() bool { return s.h.Enabled(context.Background(), slog.LevelDebug) }
