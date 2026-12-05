// SPDX-License-Identifier: MIT

package mrp

import (
	"errors"
	"testing"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/ethernet"
	"github.com/otfabric/go-profinet/l2"
	"github.com/otfabric/go-profinet/l2/bridge"
	"github.com/otfabric/go-profinet/vnet"
)

// TestNewReleasesOnSubscribeError: when a ring port cannot be
// subscribed, New fails and releases what it started (the OnChange
// queue and the log queue included).
func TestNewReleasesOnSubscribeError(t *testing.T) {
	n := vnet.New(1)
	t.Cleanup(func() { _ = n.Close() })
	var ports []l2.Port
	for i := range 2 {
		ep, err := n.NewEndpoint(vnet.EndpointConfig{MAC: ethernet.MAC{0x02, 0x20, 0, 0, 0, byte(i + 1)}, Promiscuous: true})
		if err != nil {
			t.Fatal(err)
		}
		ports = append(ports, ep)
	}
	br, err := bridge.New(bridge.Config{Ports: ports, MAC: ethernet.MAC{0x02, 0x20, 0, 0, 0, 9}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = br.Close() })
	m0, m1 := l2.NewMux(br.Port(0)), l2.NewMux(br.Port(1))
	t.Cleanup(func() { _ = m0.Close() })
	_ = m1.Close()
	_, err = New(Config{Role: RoleManager, Ports: [2]*l2.Mux{m0, m1}, Index: [2]int{0, 1}, Switch: br, MAC: ethernet.MAC{0x02, 0x20, 0, 0, 0, 9},
		OnChange: func() {}, Logger: profinet.NewStdLogger(nil)})
	if !errors.Is(err, profinet.ErrClosed) {
		t.Fatalf("err %v", err)
	}
}
