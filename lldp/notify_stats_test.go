// SPDX-License-Identifier: MIT

package lldp

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/vnet"
)

// TestNotificationStats: an OnChange that panics is counted as failed;
// one that Close stops waiting for is counted as abandoned.
func TestNotificationStats(t *testing.T) {
	n := vnet.New(1)
	defer func() { _ = n.Close() }()
	peer := newNode(t, n, 2)
	gate, entered := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	var calls atomic.Int32
	a := newAgent(t, newNode(t, n, 1), AgentOptions{Interval: -1, OnChange: func() {
		if calls.Add(1) == 1 {
			panic("application")
		}
		once.Do(func() { close(entered) })
		<-gate
	}})
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-001"), TTL: 20})
	waitFor(t, "the failure counted", func() bool { return a.Notifications().Failed == 1 })
	peer.sendLLDP(t, Frame{ChassisSubtype: 7, ChassisID: []byte("peer"), PortSubtype: 7, PortID: []byte("port-002"), TTL: 20})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("OnChange not called")
	}
	done := make(chan struct{})
	go func() { a.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close waits for OnChange")
	}
	if s := a.Notifications(); s.Abandoned != 1 || s.Failed != 1 {
		t.Fatalf("notifications %+v", s)
	}
}
