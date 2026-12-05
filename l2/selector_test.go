// SPDX-License-Identifier: MIT

package l2

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/ethernet"
)

// TestMatcherFailedCounted: a Matcher that panics is counted.
func TestMatcherFailedCounted(t *testing.T) {
	s := newSetup(t)
	sub, err := s.mux.Subscribe(func(f *ethernet.Frame) bool {
		if f.Payload[0] == 1 {
			panic("matcher")
		}
		return true
	}, 8)
	if err != nil {
		t.Fatal(err)
	}
	s.send(t, 0x88B5, append([]byte{1}, make([]byte, 45)...)...)
	s.send(t, 0x88B5, append([]byte{2}, make([]byte, 45)...)...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if f, err := sub.Recv(ctx); err != nil || f.Payload[0] != 2 {
		t.Fatalf("frame %v", err)
	}
	if sub.MatcherFailed() != 1 {
		t.Fatalf("%d failures", sub.MatcherFailed())
	}
}

// TestSubscribeSelector: a selector selects by EtherType and by FrameID
// range, and an empty or inverted one is refused.
func TestSubscribeSelector(t *testing.T) {
	s := newSetup(t)
	for _, sel := range []Selector{{}, {FrameIDs: []FrameIDRange{{First: 2, Last: 1}}}} {
		if _, err := s.mux.SubscribeSelector(sel, 1); !errors.Is(err, profinet.ErrInvalidConfig) {
			t.Fatalf("%+v: %v", sel, err)
		}
	}
	sub, err := s.mux.SubscribeSelector(Selector{EtherTypes: []ethernet.EtherType{0x88B5}, FrameIDs: []FrameIDRange{{First: 0x8000, Last: 0x8001}}}, 8)
	if err != nil {
		t.Fatal(err)
	}
	s.send(t, ethernet.EtherTypeProfinet, append([]byte{0x80, 0x02}, make([]byte, 44)...)...)
	s.send(t, ethernet.EtherTypeProfinet, append([]byte{0x80, 0x01}, make([]byte, 44)...)...)
	s.send(t, 0x88B5, make([]byte, 46)...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, want := range []ethernet.EtherType{ethernet.EtherTypeProfinet, 0x88B5} {
		f, err := sub.Recv(ctx)
		if err != nil || f.EtherType != want {
			t.Fatalf("frame %v, %v, want %v", f.EtherType, err, want)
		}
	}
	waitFor(t, "the unselected frame", func() bool { return s.mux.Stats().Unclaimed == 1 })
	sub.Close()
	if _, err := s.mux.SubscribeSelector(Selector{EtherTypes: []ethernet.EtherType{1}}, 0); err != nil {
		t.Fatal(err)
	}
}
