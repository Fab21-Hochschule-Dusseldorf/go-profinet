// SPDX-License-Identifier: MIT

package l2

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/ethernet"
)

// TestMatcherBlocksItsSubscriptionOnly: a Matcher that blocks on a frame
// a peer chose holds only the Recv of its own subscription: another
// subscription of the Mux still receives, and closing it does not wait
// for the Matcher.
func TestMatcherBlocksItsSubscriptionOnly(t *testing.T) {
	s := newSetup(t)
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	blocking, err := s.mux.Subscribe(func(f *ethernet.Frame) bool {
		if f.EtherType == 0x88B5 {
			once.Do(func() { close(entered) })
			<-gate
		}
		return false
	}, 8)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = blocking.Recv(context.Background()) }()
	other, err := s.mux.Subscribe(MatchEtherType(0x88B6), 8)
	if err != nil {
		t.Fatal(err)
	}
	s.send(t, 0x88B5, make([]byte, 46)...)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the Matcher was not called")
	}
	s.send(t, 0x88B6, make([]byte, 46)...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := other.Recv(ctx); err != nil {
		t.Fatalf("another subscription while a Matcher blocks: %v", err)
	}
	done := make(chan struct{})
	go func() { other.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Subscription.Close waits for a Matcher")
	}
}

// TestMatcherPanicSkipsTheFrame: a Matcher that panics skips the frame;
// the next frame it selects is returned.
func TestMatcherPanicSkipsTheFrame(t *testing.T) {
	s := newSetup(t)
	sub, err := s.mux.Subscribe(func(f *ethernet.Frame) bool {
		if f.Payload[0] == 1 {
			panic("matcher")
		}
		return f.EtherType == 0x88B5
	}, 8)
	if err != nil {
		t.Fatal(err)
	}
	s.send(t, 0x88B5, append([]byte{1}, make([]byte, 45)...)...)
	s.send(t, 0x88B6, make([]byte, 46)...)
	s.send(t, 0x88B5, append([]byte{2}, make([]byte, 45)...)...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f, err := sub.Recv(ctx)
	if err != nil || f.Payload[0] != 2 {
		t.Fatalf("frame %v, %v", f.Payload[:1], err)
	}
}
