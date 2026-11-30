// SPDX-License-Identifier: MIT

// Package logx writes the log entries that belong to a request: a call of
// the application (a record read, a DCP Set, a re-parameterization) or a
// request of a peer (an RPC call a device serves, a DCP Set it decides).
// Each entry is a constant message with key-value fields, written with the
// request's context:
//
//   - through profinet.ContextLogger when the configured Logger implements
//     it, so that a handler can pick trace and span identifiers out of the
//     context;
//   - else through profinet.FieldLogger, with the same message and fields;
//   - else through the printf method of its level, as one line
//     "message key=value ...", built only when the logger formats it.
//
// Entries that belong to no request (the background goroutines, the
// cyclic path) keep using the printf methods.
package logx

import (
	"context"
	"fmt"
	"strings"

	"github.com/otfabric/go-profinet"
)

// Level is the level of an entry.
type Level uint8

// Levels.
const (
	Debug Level = iota
	Info
	Warn
	Error
)

// Log writes an entry of level lv that belongs to the request of ctx. A
// nil log writes nothing; a nil ctx is taken as context.Background.
// keysAndValues alternate string keys and values, as in log/slog.
func Log(ctx context.Context, log profinet.Logger, lv Level, msg string, keysAndValues ...any) {
	if log == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if cl, ok := log.(profinet.ContextLogger); ok {
		switch lv {
		case Debug:
			cl.DebugContext(ctx, msg, keysAndValues...)
		case Info:
			cl.InfoContext(ctx, msg, keysAndValues...)
		case Warn:
			cl.WarnContext(ctx, msg, keysAndValues...)
		default:
			cl.ErrorContext(ctx, msg, keysAndValues...)
		}
		return
	}
	if fl, ok := log.(profinet.FieldLogger); ok {
		switch lv {
		case Debug:
			fl.DebugKV(msg, keysAndValues...)
		case Info:
			fl.InfoKV(msg, keysAndValues...)
		case Warn:
			fl.WarnKV(msg, keysAndValues...)
		default:
			fl.ErrorKV(msg, keysAndValues...)
		}
		return
	}
	line := entry{msg, keysAndValues}
	switch lv {
	case Debug:
		log.Debugf("%v", line)
	case Info:
		log.Infof("%v", line)
	case Warn:
		log.Warnf("%v", line)
	default:
		log.Errorf("%v", line)
	}
}

// entry formats as "message key=value ..." when a printf logger formats
// it, and not before.
type entry struct {
	msg string
	kv  []any
}

func (e entry) String() string {
	var sb strings.Builder
	sb.WriteString(e.msg)
	for i := 0; i < len(e.kv); i += 2 {
		if i+1 < len(e.kv) {
			fmt.Fprintf(&sb, " %v=%v", e.kv[i], e.kv[i+1])
		} else {
			fmt.Fprintf(&sb, " %v", e.kv[i])
		}
	}
	return sb.String()
}
