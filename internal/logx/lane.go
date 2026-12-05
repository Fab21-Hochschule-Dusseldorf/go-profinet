// SPDX-License-Identifier: MIT

package logx

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/internal/guard"
)

// LaneSize is the number of entries a Lane holds before it drops.
const LaneSize = 256

// Lane delivers the entries of a component's Logger on a goroutine of its
// own, in their order. Logging through it never waits: an entry that
// does not fit in the lane's LaneSize entries is dropped and counted, and
// the count is logged as "log: N entries dropped" before the next entry
// delivered. A Logger call that panics or ends its goroutine is counted
// as failed and the lane goes on. A device and a controller log through a
// Lane, and so does every other component that is given a Logger, so
// that no goroutine of theirs waits for the application's Logger. Stats
// reports the counts without the Logger.
type Lane struct {
	q *guard.Queue[laneEntry]
	// reported is the drop count last reported to a Logger; only the
	// lane's goroutine uses it.
	reported uint64
}

// laneEntry is one entry: a printf line, a request entry (ctx set) or a
// FieldLogger entry (kv set), for the Logger to.
type laneEntry struct {
	lv    *levels
	to    profinet.Logger
	ctx   context.Context
	kv    bool
	level Level
	msg   string
	args  []any
}

// NewLane starts a Lane.
func NewLane() *Lane {
	l := &Lane{}
	l.q = guard.NewQueue(LaneSize, l.deliver)
	return l
}

func (l *Lane) deliver(e laneEntry) {
	// The entries dropped since the last report are reported to the
	// Logger before the next entry.
	if n := l.q.Stats().Dropped; n != l.reported {
		d := n - l.reported
		l.reported = n
		e.to.Warnf("log: %d entries dropped", d)
	}
	e.deliver()
	e.lv.refresh()
}

// debugEnabler is implemented by a Logger that can tell whether it takes
// debug entries (NewSlogLogger's).
type debugEnabler interface{ DebugEnabled() bool }

// levels keeps, for the goroutines that log, whether the Logger takes
// debug entries: they skip a debug entry, without formatting it, when it
// does not. The lane's goroutine asks the Logger again after each entry
// it delivers.
type levels struct {
	de    debugEnabler
	debug atomic.Bool
}

func newLevels(to profinet.Logger) *levels {
	l := &levels{}
	l.debug.Store(true)
	if de, ok := to.(debugEnabler); ok {
		l.de = de
		l.refresh()
	}
	return l
}

func (l *levels) refresh() {
	if l.de != nil {
		l.debug.Store(l.de.DebugEnabled())
	}
}

// skip reports whether an entry of level lv is not taken.
func (l *levels) skip(lv Level) bool { return lv == Debug && !l.debug.Load() }

func (e *laneEntry) deliver() {
	switch {
	case e.ctx != nil:
		Log(e.ctx, e.to, e.level, e.msg, e.args...)
	case e.kv:
		fl := e.to.(profinet.FieldLogger)
		switch e.level {
		case Debug:
			fl.DebugKV(e.msg, e.args...)
		case Info:
			fl.InfoKV(e.msg, e.args...)
		case Warn:
			fl.WarnKV(e.msg, e.args...)
		default:
			fl.ErrorKV(e.msg, e.args...)
		}
	default:
		switch e.level {
		case Debug:
			e.to.Debugf("%s", e.msg)
		case Info:
			e.to.Infof("%s", e.msg)
		case Warn:
			e.to.Warnf("%s", e.msg)
		default:
			e.to.Errorf("%s", e.msg)
		}
	}
}

func (l *Lane) put(e laneEntry) { l.q.Post(e) }

// Dropped returns the number of entries dropped: those that did not fit,
// those logged after Close and those still queued when Close stopped
// waiting.
func (l *Lane) Dropped() uint64 { return l.q.Stats().Dropped }

// Stats returns the counts of the lane.
func (l *Lane) Stats() profinet.ObservationStats { return l.q.Stats() }

// Close delivers the entries queued and stops the lane, waiting at most
// bound. Past it, the entries not yet delivered are dropped and counted,
// and the Logger call in progress, if any, is abandoned and counted: it
// ends on the lane's goroutine. Entries logged after Close are dropped
// and counted. Close reports whether the lane stopped within the bound.
// It is safe to call more than once.
func (l *Lane) Close(bound time.Duration) bool { return l.q.Close(bound) }

// Owned returns a Lane and the Logger to log through it for a component
// given the Logger to: none (nil Lane, NopLogger) when to is nil, to
// itself when it is a Logger of a lane already (the lane's owner closes
// it), and a new Lane otherwise, which the component closes.
func Owned(to profinet.Logger) (*Lane, profinet.Logger) {
	switch to.(type) {
	case nil:
		return nil, profinet.NopLogger()
	case laneLogger, laneFieldLogger:
		return nil, to
	}
	l := NewLane()
	return l, l.Logger(to)
}

// CloseOwned closes a Lane Owned returned, if any, waiting at most bound.
func CloseOwned(l *Lane, bound time.Duration) {
	if l != nil {
		l.Close(bound)
	}
}

// StatsOf returns the counts of a Lane Owned returned; zero for none.
func StatsOf(l *Lane) profinet.ObservationStats {
	if l == nil {
		return profinet.ObservationStats{}
	}
	return l.Stats()
}

// Logger returns a Logger that logs to to through the lane. It
// implements profinet.ContextLogger, and profinet.FieldLogger when to
// does; the entries reach to as they would have without the lane. When
// to has a DebugEnabled method, its answer is kept and debug entries are
// skipped, unformatted, while it is false. A nil to, or a Logger of a
// lane, is returned unchanged.
func (l *Lane) Logger(to profinet.Logger) profinet.Logger {
	switch to.(type) {
	case nil, laneLogger, laneFieldLogger:
		return to
	}
	g := laneLogger{l, to, newLevels(to)}
	if _, ok := to.(profinet.FieldLogger); ok {
		return laneFieldLogger{g}
	}
	return g
}

type laneLogger struct {
	l   *Lane
	to  profinet.Logger
	lvl *levels
}

func (g laneLogger) printf(lv Level, f string, a []any) {
	if g.lvl.skip(lv) {
		return
	}
	g.l.put(laneEntry{lv: g.lvl, to: g.to, level: lv, msg: fmt.Sprintf(f, a...)})
}

func (g laneLogger) Debugf(f string, a ...any) { g.printf(Debug, f, a) }
func (g laneLogger) Infof(f string, a ...any)  { g.printf(Info, f, a) }
func (g laneLogger) Warnf(f string, a ...any)  { g.printf(Warn, f, a) }
func (g laneLogger) Errorf(f string, a ...any) { g.printf(Error, f, a) }

func (g laneLogger) request(ctx context.Context, lv Level, msg string, kv []any) {
	if g.lvl.skip(lv) {
		return
	}
	g.l.put(laneEntry{lv: g.lvl, to: g.to, ctx: ctx, level: lv, msg: msg, args: kv})
}

func (g laneLogger) DebugContext(ctx context.Context, msg string, kv ...any) {
	g.request(ctx, Debug, msg, kv)
}

func (g laneLogger) InfoContext(ctx context.Context, msg string, kv ...any) {
	g.request(ctx, Info, msg, kv)
}

func (g laneLogger) WarnContext(ctx context.Context, msg string, kv ...any) {
	g.request(ctx, Warn, msg, kv)
}

func (g laneLogger) ErrorContext(ctx context.Context, msg string, kv ...any) {
	g.request(ctx, Error, msg, kv)
}

// laneFieldLogger is the lane's Logger for a profinet.FieldLogger.
type laneFieldLogger struct{ laneLogger }

func (g laneFieldLogger) field(lv Level, msg string, kv []any) {
	if g.lvl.skip(lv) {
		return
	}
	g.l.put(laneEntry{lv: g.lvl, to: g.to, kv: true, level: lv, msg: msg, args: kv})
}

func (g laneFieldLogger) DebugKV(msg string, kv ...any) { g.field(Debug, msg, kv) }
func (g laneFieldLogger) InfoKV(msg string, kv ...any)  { g.field(Info, msg, kv) }
func (g laneFieldLogger) WarnKV(msg string, kv ...any)  { g.field(Warn, msg, kv) }
func (g laneFieldLogger) ErrorKV(msg string, kv ...any) { g.field(Error, msg, kv) }

// With returns a lane Logger for the FieldLogger's With, which it calls
// on the caller's goroutine; the library itself never calls With.
func (g laneFieldLogger) With(kv ...any) profinet.FieldLogger {
	return laneFieldLogger{laneLogger{g.l, g.to.(profinet.FieldLogger).With(kv...), g.lvl}}
}
