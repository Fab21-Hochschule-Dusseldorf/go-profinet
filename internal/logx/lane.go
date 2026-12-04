// SPDX-License-Identifier: MIT

package logx

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-profinet"
)

// LaneSize is the number of entries a Lane holds before it drops.
const LaneSize = 256

// Lane delivers the entries of a component's Logger on a goroutine of its
// own, in their order. Logging through it never waits: an entry that
// does not fit in the lane's LaneSize entries is dropped and counted, and
// the count is logged as "log: N entries dropped" before the next entry
// delivered. A device and a controller log through a Lane, so that no
// goroutine of theirs waits for the application's Logger.
type Lane struct {
	mu      sync.Mutex
	closed  bool
	q       chan laneEntry
	abandon chan struct{}
	// abandonOnce closes abandon.
	abandonOnce sync.Once
	done        chan struct{}
	dropped     atomic.Uint64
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
	l := &Lane{q: make(chan laneEntry, LaneSize), abandon: make(chan struct{}), done: make(chan struct{})}
	go l.run()
	return l
}

func (l *Lane) run() {
	defer close(l.done)
	var reported uint64
	for e := range l.q {
		select {
		case <-l.abandon:
			l.dropped.Add(1)
			continue
		default:
		}
		// The entries dropped since the last report are reported to the
		// Logger before the next entry.
		if n := l.dropped.Load(); n != reported {
			e.to.Warnf("log: %d entries dropped", n-reported)
			reported = n
		}
		e.deliver()
		e.lv.refresh()
	}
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

func (l *Lane) put(e laneEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		l.dropped.Add(1)
		return
	}
	select {
	case l.q <- e:
	default:
		l.dropped.Add(1)
	}
}

// Dropped returns the number of entries dropped: those that did not fit,
// those logged after Close and those Close abandoned.
func (l *Lane) Dropped() uint64 { return l.dropped.Load() }

// Close delivers the entries queued and stops the lane, waiting at most
// bound. Past it, the entries not yet delivered are dropped and counted,
// and the Logger call in progress, if any, is abandoned: it ends on the
// lane's goroutine. Entries logged after Close are dropped and counted.
// Close reports whether the lane stopped within the bound. It is safe to
// call more than once.
func (l *Lane) Close(bound time.Duration) bool {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.q)
	}
	l.mu.Unlock()
	t := time.NewTimer(bound)
	defer t.Stop()
	select {
	case <-l.done:
	case <-t.C:
	}
	select {
	case <-l.done:
		return true
	default:
	}
	l.abandonOnce.Do(func() { close(l.abandon) })
	return false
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
