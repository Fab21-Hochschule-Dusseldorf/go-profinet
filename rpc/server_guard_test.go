// SPDX-License-Identifier: MIT

package rpc

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// lines is a Logger that keeps the lines it is given.
type lines struct {
	mu  sync.Mutex
	all []string
}

func (l *lines) add(lv, f string, a []any) {
	l.mu.Lock()
	l.all = append(l.all, lv+" "+fmt.Sprintf(f, a...))
	l.mu.Unlock()
}
func (l *lines) Debugf(f string, a ...any) { l.add("DEBUG", f, a) }
func (l *lines) Infof(f string, a ...any)  { l.add("INFO", f, a) }
func (l *lines) Warnf(f string, a ...any)  { l.add("WARN", f, a) }
func (l *lines) Errorf(f string, a ...any) { l.add("ERROR", f, a) }

func (l *lines) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.all...)
}

func (l *lines) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.all {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

// TestServerGuardsHandler: a handler of a standalone Server that panics or
// calls runtime.Goexit is answered with a FAULT (it grants nothing), the
// activity is free for its next call, the worker is released, and the
// server and the process go on.
func TestServerGuardsHandler(t *testing.T) {
	log := &lines{}
	srv := NewServer(listen(t), true, ServerOptions{Logger: log, Workers: 1})
	t.Cleanup(func() { _ = srv.Close() })
	var mu sync.Mutex
	effects := 0
	srv.Register(testIface, 1, HandlerFunc(func(ctx context.Context, r *Request) ([]byte, error) {
		switch r.Header.OpNum {
		case 1:
			panic("handler panics")
		case 2:
			runtime.Goexit()
		case 3:
			// An effect before the failure stays: the server cannot undo it.
			mu.Lock()
			effects++
			mu.Unlock()
			panic(errors.New("after an effect"))
		}
		return []byte("ok"), nil
	}))
	c := NewClient(listen(t), true, ClientOptions{Retransmit: 100 * time.Millisecond})
	t.Cleanup(func() { _ = c.Close() })
	act := c.NewActivity()
	call := func(op uint16) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		r, err := c.DoActivity(ctx, act, srv.LocalAddr(), Call{Iface: testIface, IfaceVersion: 1, OpNum: op, Idempotent: true})
		if err != nil {
			return nil, err
		}
		return r.Body, nil
	}
	for _, op := range []uint16{1, 2, 3} {
		_, err := call(op)
		var f *Fault
		if !errors.As(err, &f) || f.Reject || f.Status != StatusFaultUnspec {
			t.Fatalf("opnum %d: err %v, want a FAULT with StatusFaultUnspec", op, err)
		}
		// The same activity, and the single worker, serve the next call.
		if b, err := call(0); err != nil || string(b) != "ok" {
			t.Fatalf("after opnum %d: %q %v", op, b, err)
		}
	}
	if st := srv.Stats(); st.HandlerFailures != 3 || st.Busy != 0 {
		t.Fatalf("stats %+v, want 3 handler failures and none busy", st)
	}
	// The server logs on a goroutine of its own.
	waitFor(t, "3 failure lines", func() bool { return log.count("rpc: handler failed") >= 3 })
	if n := log.count("rpc: handler failed"); n != 3 {
		t.Fatalf("%d failure lines, want 3: %q", n, log.snapshot())
	}
	for _, want := range []string{"callback panicked: handler panics", "callback ended its goroutine", "after an effect"} {
		if log.count(want) != 1 {
			t.Errorf("no line with %q: %q", want, log.snapshot())
		}
	}
	if effects != 1 {
		t.Fatalf("effects %d", effects)
	}
}

// TestServerHandlerErrorLogged: an error that is not a *Fault is answered
// with StatusFaultUnspec and logged once, as a handler error.
func TestServerHandlerErrorLogged(t *testing.T) {
	log := &lines{}
	srv := NewServer(listen(t), true, ServerOptions{Logger: log})
	t.Cleanup(func() { _ = srv.Close() })
	srv.Register(testIface, 1, HandlerFunc(func(context.Context, *Request) ([]byte, error) {
		return nil, errors.New("boom")
	}))
	c := NewClient(listen(t), true, ClientOptions{Retransmit: 100 * time.Millisecond})
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := c.Do(ctx, srv.LocalAddr(), Call{Iface: testIface, IfaceVersion: 1})
	var f *Fault
	if !errors.As(err, &f) || f.Status != StatusFaultUnspec {
		t.Fatalf("err %v", err)
	}
	waitFor(t, "the handler error logged", func() bool { return log.count("WARN rpc: handler error opnum=0") >= 1 })
	if log.count("WARN rpc: handler error opnum=0") != 1 || log.count("boom") != 1 || log.count("handler failed") != 0 {
		t.Fatalf("lines %q", log.snapshot())
	}
	if srv.Stats().HandlerFailures != 0 {
		t.Fatal("an error counted as a failure")
	}
}
