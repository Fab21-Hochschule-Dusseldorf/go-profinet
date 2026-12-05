// SPDX-License-Identifier: MIT

package lldp

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/vnet"
)

// TestOnChangeDoesNotHoldTheAgent: an OnChange that blocks does not stop
// the agent: frames a peer sends still update the neighbor table, and
// Close returns.
func TestOnChangeDoesNotHoldTheAgent(t *testing.T) {
	n := vnet.New(1)
	defer func() { _ = n.Close() }()
	peer := newNode(t, n, 2)
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	a := newAgent(t, newNode(t, n, 1), AgentOptions{Interval: -1, OnChange: func() { once.Do(func() { close(entered) }); <-gate }})
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-001"), TTL: 20})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnChange not called")
	}
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-002"), TTL: 20})
	waitFor(t, "the second neighbor", func() bool { return len(a.Neighbors()) == 2 })
	done := make(chan struct{})
	go func() { a.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for OnChange")
	}
}

// TestOnChangePanicIsContained: an OnChange that panics does not end the
// process; the next notifications go on.
func TestOnChangePanicIsContained(t *testing.T) {
	n := vnet.New(1)
	defer func() { _ = n.Close() }()
	peer := newNode(t, n, 2)
	var calls atomic.Int32
	_ = newAgent(t, newNode(t, n, 1), AgentOptions{Interval: -1, OnChange: func() {
		if calls.Add(1) == 1 {
			panic("application")
		}
	}})
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-001"), TTL: 20})
	waitFor(t, "the OnChange that panics", func() bool { return calls.Load() == 1 })
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-002"), TTL: 20})
	waitFor(t, "the next OnChange", func() bool { return calls.Load() >= 2 })
}
