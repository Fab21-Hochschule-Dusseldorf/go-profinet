// SPDX-License-Identifier: MIT

package logx

import (
	"bytes"
	"context"
	"log"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
)

// TestLaneDelivers: each kind of entry reaches the Logger as it would
// without the lane, in its order.
func TestLaneDelivers(t *testing.T) {
	var std bytes.Buffer
	var sl bytes.Buffer
	var traces []string
	l := NewLane()
	plain := l.Logger(profinet.NewStdLogger(log.New(&std, "", 0)))
	slg := l.Logger(profinet.NewSlogLogger(traceHandler{slog.NewTextHandler(&sl, &slog.HandlerOptions{Level: slog.LevelDebug}), &traces}))
	if _, ok := plain.(profinet.FieldLogger); ok {
		t.Fatal("a printf Logger became a FieldLogger")
	}
	if l.Logger(plain) != plain || l.Logger(nil) != nil {
		t.Fatal("wrapped twice")
	}
	ctx := context.WithValue(context.Background(), traceKey{}, "t1")
	for _, lv := range []Level{Debug, Info, Warn, Error} {
		Log(ctx, plain, lv, "req", "k", int(lv))
		Log(ctx, slg, lv, "req", "k", int(lv))
	}
	plain.Debugf("d %d", 1)
	plain.Infof("i %d", 2)
	plain.Warnf("w %d", 3)
	plain.Errorf("e %d", 4)
	fl := slg.(profinet.FieldLogger).With("dev", "x")
	fl.DebugKV("kv", "n", 1)
	fl.InfoKV("kv", "n", 2)
	fl.WarnKV("kv", "n", 3)
	fl.ErrorKV("kv", "n", 4)
	if !l.Close(time.Minute) {
		t.Fatal("Close did not stop the lane")
	}
	if !l.Close(0) {
		t.Fatal("a second Close: not stopped")
	}
	want := "DEBUG req k=0\nINFO  req k=1\nWARN  req k=2\nERROR req k=3\nDEBUG d 1\nINFO  i 2\nWARN  w 3\nERROR e 4\n"
	if std.String() != want {
		t.Fatalf("printf logger:\n%s", std.String())
	}
	if got := strings.Count(sl.String(), "msg=req"); got != 4 {
		t.Fatalf("%d request entries:\n%s", got, sl.String())
	}
	if got := strings.Count(sl.String(), "msg=kv dev=x"); got != 4 {
		t.Fatalf("%d field entries:\n%s", got, sl.String())
	}
	// The request entries reach the handler with their context.
	if strings.Join(traces, ",") != "t1,t1,t1,t1" {
		t.Fatalf("traces %v", traces)
	}
	if l.Dropped() != 0 {
		t.Fatalf("dropped %d", l.Dropped())
	}
	plain.Infof("after Close")
	if l.Dropped() != 1 || strings.Contains(std.String(), "after") {
		t.Fatalf("after Close: dropped %d", l.Dropped())
	}
}

// gateLogger blocks in every call until its gate opens.
type gateLogger struct {
	entered chan string
	gate    chan struct{}
	mu      sync.Mutex
	lines   []string
}

func (g *gateLogger) log(s string) {
	g.entered <- s
	<-g.gate
	g.mu.Lock()
	g.lines = append(g.lines, s)
	g.mu.Unlock()
}

func (g *gateLogger) Debugf(f string, _ ...any) { g.log(f) }
func (g *gateLogger) Infof(f string, _ ...any)  { g.log(f) }
func (g *gateLogger) Warnf(f string, _ ...any)  { g.log(f) }
func (g *gateLogger) Errorf(f string, _ ...any) { g.log(f) }

// TestLaneNeverWaits (C1, C11): while the Logger blocks, logging returns
// at once; what does not fit is dropped and counted; Close returns at its
// bound, drops what it did not deliver, and the Logger call in progress
// ends on the lane's goroutine.
func TestLaneNeverWaits(t *testing.T) {
	g := &gateLogger{entered: make(chan string, LaneSize+2), gate: make(chan struct{})}
	l := NewLane()
	lg := l.Logger(g)
	lg.Infof("first")
	<-g.entered // the lane's goroutine is in the Logger
	for range LaneSize + 3 {
		lg.Infof("more")
	}
	if l.Dropped() != 3 {
		t.Fatalf("dropped %d, want 3", l.Dropped())
	}
	if l.Close(time.Millisecond) {
		t.Fatal("Close reported the lane stopped while the Logger blocks")
	}
	close(g.gate)
	if !l.Close(time.Minute) {
		t.Fatal("the lane did not stop once the Logger returned")
	}
	if st := l.Stats(); st.Abandoned != 1 || st.Delivered != 0 {
		t.Fatalf("stats %+v", st)
	}
	if l.Dropped() != 3+LaneSize {
		t.Fatalf("dropped %d after Close", l.Dropped())
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.lines) != 1 || g.lines[0] != "%s" {
		t.Fatalf("delivered %v", g.lines)
	}
}

// TestLaneReportsDrops: the entries dropped while the Logger blocked are
// reported to it before the next entry.
func TestLaneReportsDrops(t *testing.T) {
	g := &gateLogger{entered: make(chan string, 2*LaneSize), gate: make(chan struct{})}
	l := NewLane()
	lg := l.Logger(g)
	lg.Infof("first")
	<-g.entered
	for range LaneSize + 2 {
		lg.Infof("more")
	}
	close(g.gate)
	if !l.Close(time.Minute) {
		t.Fatal("Close did not stop the lane")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	// first, the report, then the LaneSize entries that fitted.
	if len(g.lines) != 2+LaneSize || g.lines[1] != "log: %d entries dropped" {
		t.Fatalf("%d lines, second %q", len(g.lines), g.lines[1])
	}
	if l.Dropped() != 2 {
		t.Fatalf("dropped %d", l.Dropped())
	}
}

// signalHandler signals each entry it handles.
type signalHandler struct {
	slog.Handler
	handled chan string
}

func (h signalHandler) Handle(ctx context.Context, r slog.Record) error {
	err := h.Handler.Handle(ctx, r)
	h.handled <- r.Message
	return err
}

// TestLaneLevel: with a Logger that tells it takes no debug entries, the
// lane skips them without queueing them; it asks again after each entry
// it delivers.
func TestLaneLevel(t *testing.T) {
	var buf bytes.Buffer
	var lv slog.LevelVar
	lv.Set(slog.LevelInfo)
	h := signalHandler{slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: &lv}), make(chan string, 8)}
	l := NewLane()
	lg := l.Logger(profinet.NewSlogLogger(h))
	lg.Debugf("skipped %d", 1)
	Log(context.Background(), lg, Debug, "skipped")
	lg.(profinet.FieldLogger).DebugKV("skipped")
	lv.Set(slog.LevelDebug)
	lg.Debugf("still skipped") // until the lane delivers an entry
	lg.Infof("info")
	lg.Infof("barrier") // delivered after the lane asked again
	<-h.handled
	<-h.handled
	lg.Debugf("taken")
	if !l.Close(time.Minute) {
		t.Fatal("Close did not stop the lane")
	}
	out := buf.String()
	if strings.Contains(out, "skipped") || !strings.Contains(out, "info") || !strings.Contains(out, "taken") || l.Dropped() != 0 {
		t.Fatalf("dropped %d:\n%s", l.Dropped(), out)
	}
}

type panicLogger struct{ n atomic.Int32 }

func (p *panicLogger) Debugf(string, ...any) { p.n.Add(1); panic("logger") }
func (p *panicLogger) Infof(string, ...any)  { p.n.Add(1); panic("logger") }
func (p *panicLogger) Warnf(string, ...any)  { p.n.Add(1); runtime.Goexit() }
func (p *panicLogger) Errorf(string, ...any) { p.n.Add(1) }

// TestLaneLoggerFailures: a Logger that panics or ends its goroutine
// does not end the process or the lane: the entry is counted as failed
// and the next one is delivered.
func TestLaneLoggerFailures(t *testing.T) {
	p := &panicLogger{}
	l := NewLane()
	lg := l.Logger(p)
	lg.Infof("a")
	lg.Warnf("b")
	lg.Errorf("c")
	if !l.Close(time.Minute) {
		t.Fatal("not stopped")
	}
	if st := l.Stats(); st.Failed != 2 || st.Delivered != 1 || p.n.Load() != 3 {
		t.Fatalf("stats %+v, %d calls", st, p.n.Load())
	}
}

// TestOwned: a component given no Logger gets no lane, one given a lane
// Logger logs through that lane, and one given another Logger gets a
// lane of its own.
func TestOwned(t *testing.T) {
	if l, lg := Owned(nil); l != nil || lg == nil {
		t.Fatal("nil Logger")
	}
	CloseOwned(nil, 0)
	if StatsOf(nil) != (profinet.ObservationStats{}) {
		t.Fatal("stats of none")
	}
	outer := NewLane()
	defer outer.Close(time.Minute)
	in := outer.Logger(profinet.NopLogger())
	if l, lg := Owned(in); l != nil || lg != in {
		t.Fatal("a lane Logger was wrapped again")
	}
	l, lg := Owned(profinet.NopLogger())
	if l == nil || lg == nil {
		t.Fatal("no lane")
	}
	lg.Infof("x")
	CloseOwned(l, time.Minute)
	if StatsOf(l).Delivered != 1 {
		t.Fatalf("stats %+v", StatsOf(l))
	}
}
