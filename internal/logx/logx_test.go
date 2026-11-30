// SPDX-License-Identifier: MIT

package logx

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/otfabric/go-profinet"
)

type traceKey struct{}

// traceHandler records each entry with the trace identifier of its context.
type traceHandler struct {
	slog.Handler
	traces *[]string
}

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	id, _ := ctx.Value(traceKey{}).(string)
	*h.traces = append(*h.traces, id)
	return h.Handler.Handle(ctx, r)
}

func TestContextLogger(t *testing.T) {
	var buf bytes.Buffer
	var traces []string
	h := traceHandler{slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}), &traces}
	log := profinet.NewSlogLogger(h)
	ctx := context.WithValue(context.Background(), traceKey{}, "t-1")
	for _, lv := range []Level{Debug, Info, Warn, Error} {
		Log(ctx, log, lv, "rpc: handler failed", "opnum", 3)
	}
	if len(traces) != 4 {
		t.Fatalf("%d entries, want 4", len(traces))
	}
	for i, id := range traces {
		if id != "t-1" {
			t.Errorf("entry %d: trace %q, want the request's", i, id)
		}
	}
	out := buf.String()
	for _, want := range []string{"level=DEBUG", "level=INFO", "level=WARN", "level=ERROR", `msg="rpc: handler failed" opnum=3`} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	// A nil context is the background.
	var none context.Context
	Log(none, log, Info, "x")
	if traces[len(traces)-1] != "" {
		t.Errorf("nil context carried a trace")
	}
}

// fieldOnly is a FieldLogger that is not a ContextLogger.
type fieldOnly struct {
	profinet.Logger
	got *[]string
}

func (f fieldOnly) With(...any) profinet.FieldLogger { return f }
func (f fieldOnly) add(lv, msg string, kv []any) {
	*f.got = append(*f.got, fmt.Sprint(lv, " ", msg, kv))
}
func (f fieldOnly) DebugKV(msg string, kv ...any) { f.add("D", msg, kv) }
func (f fieldOnly) InfoKV(msg string, kv ...any)  { f.add("I", msg, kv) }
func (f fieldOnly) WarnKV(msg string, kv ...any)  { f.add("W", msg, kv) }
func (f fieldOnly) ErrorKV(msg string, kv ...any) { f.add("E", msg, kv) }

func TestFieldLogger(t *testing.T) {
	var got []string
	log := fieldOnly{profinet.NopLogger(), &got}
	for _, lv := range []Level{Debug, Info, Warn, Error} {
		Log(context.Background(), log, lv, "m", "k", 1)
	}
	want := []string{"D m[k 1]", "I m[k 1]", "W m[k 1]", "E m[k 1]"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

// printf records the formatted lines of a plain Logger.
type printf struct{ lines *[]string }

func (p printf) add(lv, f string, a []any) { *p.lines = append(*p.lines, lv+" "+fmt.Sprintf(f, a...)) }
func (p printf) Debugf(f string, a ...any) { p.add("D", f, a) }
func (p printf) Infof(f string, a ...any)  { p.add("I", f, a) }
func (p printf) Warnf(f string, a ...any)  { p.add("W", f, a) }
func (p printf) Errorf(f string, a ...any) { p.add("E", f, a) }

func TestPrintfLogger(t *testing.T) {
	var lines []string
	log := printf{&lines}
	for _, lv := range []Level{Debug, Info, Warn, Error} {
		Log(context.Background(), log, lv, "dcp: set not allowed", "dst", "02:00:00:00:00:01", "block", "IP/IP parameter")
	}
	Log(context.Background(), log, Info, "odd", "key")
	want := []string{
		"D dcp: set not allowed dst=02:00:00:00:00:01 block=IP/IP parameter",
		"I dcp: set not allowed dst=02:00:00:00:00:01 block=IP/IP parameter",
		"W dcp: set not allowed dst=02:00:00:00:00:01 block=IP/IP parameter",
		"E dcp: set not allowed dst=02:00:00:00:00:01 block=IP/IP parameter",
		"I odd key",
	}
	if fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Errorf("got %q\nwant %q", lines, want)
	}
	// A nil logger writes nothing and does not panic.
	Log(context.Background(), nil, Error, "nothing")
}

// TestNopAllocatesNothingToFormat checks that a logger that discards an
// entry does not make it be formatted.
func TestNopFormatsNothing(t *testing.T) {
	formatted := false
	v := stringerFunc(func() string { formatted = true; return "" })
	Log(context.Background(), profinet.NopLogger(), Warn, "m", "k", v)
	if formatted {
		t.Error("a discarded entry was formatted")
	}
}

type stringerFunc func() string

func (f stringerFunc) String() string { return f() }
