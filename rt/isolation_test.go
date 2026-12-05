// SPDX-License-Identifier: MIT

package rt

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/vnet"
)

// dispatchEnv is a Dispatcher on a virtual network with two consumers,
// and the endpoint that sends to it.
func dispatchEnv(t *testing.T) (*vnet.Endpoint, *Consumer, *Consumer) {
	t.Helper()
	n := vnet.New(1)
	t.Cleanup(func() { _ = n.Close() })
	epA, err := n.NewEndpoint(vnet.EndpointConfig{Name: "a", MAC: macA})
	if err != nil {
		t.Fatal(err)
	}
	epB, err := n.NewEndpoint(vnet.EndpointConfig{Name: "b", MAC: macB})
	if err != nil {
		t.Fatal(err)
	}
	mux := l2.NewMux(epB)
	t.Cleanup(func() { _ = mux.Close() })
	d, err := NewDispatcher(mux)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	c1 := NewConsumer(ConsumerConfig{FrameID: 0xC001, DataLength: MinDataLength, Src: macA})
	c2 := NewConsumer(ConsumerConfig{FrameID: 0x8001, DataLength: MinDataLength, Src: macA})
	d.Add(c1)
	d.Add(c2)
	return epA, c1, c2
}

func sendCyclic(t *testing.T, ep *vnet.Endpoint, id, counter uint16) {
	t.Helper()
	b := AppendEthernet(nil, macB, macA, 0, &Frame{FrameID: id, Data: make([]byte, MinDataLength), CycleCounter: counter, DataStatus: DefaultDataStatus})
	if err := ep.WriteFrame(context.Background(), b); err != nil {
		t.Fatal(err)
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
	}
}

// TestOnUpdateDoesNotHoldTheDispatcher: an OnUpdate that blocks on a
// frame a peer sent does not stop the Dispatcher: another consumer still
// receives.
func TestOnUpdateDoesNotHoldTheDispatcher(t *testing.T) {
	ep, c1, c2 := dispatchEnv(t)
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	c1.OnUpdate(func([]byte, DataStatus) { once.Do(func() { close(entered) }); <-gate })
	sendCyclic(t, ep, 0xC001, 1)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnUpdate not called")
	}
	sendCyclic(t, ep, 0x8001, 1)
	sendCyclic(t, ep, 0xC001, 2)
	waitUntil(t, "the other consumer's frame", func() bool { return c2.Stats().Received == 1 })
	waitUntil(t, "the blocked consumer's next frame", func() bool { return c1.Stats().Received == 2 })
}

// TestOnUpdateFailuresAreContained: an OnUpdate that panics or ends its
// goroutine does not end the process; the deliveries go on.
func TestOnUpdateFailuresAreContained(t *testing.T) {
	ep, c1, _ := dispatchEnv(t)
	var mu sync.Mutex
	calls := 0
	c1.OnUpdate(func([]byte, DataStatus) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		switch n {
		case 1:
			panic("application")
		case 2:
			runtime.Goexit()
		}
	})
	for i := uint16(1); i <= 3; i++ {
		sendCyclic(t, ep, 0xC001, i)
		waitUntil(t, "the call", func() bool { mu.Lock(); defer mu.Unlock(); return calls == int(i) })
	}
}
