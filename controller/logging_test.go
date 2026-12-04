// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/device"
)

// heldWriter holds every Write until it is let go; entered is closed at
// the first.
type heldWriter struct {
	once    sync.Once
	entered chan struct{}
	letGo   chan struct{}
}

func (w *heldWriter) Write(b []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.letGo
	return len(b), nil
}

// TestLoggingLane (C1, C8): the controller's and the device's goroutines
// never wait for their Logger. With the library's NewStdLogger on writers
// that take nothing, the controller connects the device and the cyclic
// data flows both ways; both Close.
func TestLoggingLane(t *testing.T) {
	w := &heldWriter{entered: make(chan struct{}), letGo: make(chan struct{})}
	// Registered first, so it runs after the Closes.
	t.Cleanup(func() { close(w.letGo) })
	lg := profinet.NewStdLogger(log.New(w, "", 0))
	n := newNet(t)
	c, _ := n.controller(func(cfg *Config) { cfg.Logger, cfg.DCP.Logger = lg, lg })
	dev, _ := n.device(devIP, func(dc *device.Config) { dc.Logger = lg })
	cd, err := c.AddDevice(DeviceConfig{StationName: "dut", Model: testModel(), DataHoldFactor: 1000, WatchdogFactor: 1000})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, cd, StateRunning, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	select {
	case <-w.entered:
	case <-ctx.Done():
		t.Fatal("the Logger was never called")
	}
	eventually(t, 10*time.Second, "cyclic data both ways", func() bool {
		s := cd.Stats()
		return s.Consumer.Received >= 5 && s.Provider.Sent >= 5
	})
	if c.lane == nil {
		t.Fatal("no lane")
	}
	closed := make(chan struct{})
	go func() {
		_ = c.Close()
		_ = dev.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("Close did not return")
	}
}
