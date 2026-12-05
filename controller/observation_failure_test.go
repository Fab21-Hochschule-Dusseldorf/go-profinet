// SPDX-License-Identifier: MIT

package controller

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// failingMetrics is a recorder whose first OnStateChange panics and whose
// second ends its goroutine (runtime.Goexit); the others are recorded.
type failingMetrics struct {
	recorder
	calls atomic.Int32
}

func (m *failingMetrics) OnStateChange(station, from, to string, err error) {
	switch m.calls.Add(1) {
	case 1:
		panic("metrics panics")
	case 2:
		runtime.Goexit()
	}
	m.recorder.OnStateChange(station, from, to, err)
}

// TestObservationFailureLogged: a Metrics callback that panics or ends
// its goroutine on the controller's observation goroutine is counted as
// failed and logged as a warning, and the later observations are still
// delivered.
func TestObservationFailureLogged(t *testing.T) {
	n := newNet(t)
	var met failingMetrics
	log := &textLog{}
	c, _ := n.controller(func(cfg *Config) { cfg.Metrics, cfg.Logger = &met, log })
	n.device(devIP)
	cd, err := c.AddDevice(DeviceConfig{StationName: "dut", Model: testModel(), DataHoldFactor: 100})
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, cd, StateRunning, 10*time.Second)
	eventually(t, 5*time.Second, "the Running state observed", func() bool { return met.has("state dut WaitApplicationReady>Running") })
	// The controller's log lines reach its Logger on a lane of their own.
	eventually(t, 5*time.Second, "a warning for the panic", func() bool {
		return log.has("WARN controller: observation: callback panicked: metrics panics")
	})
	eventually(t, 5*time.Second, "a warning for the Goexit", func() bool {
		return log.has("WARN controller: observation: callback ended its goroutine")
	})
	if obs := c.Callbacks().Observations; obs.Failed != 2 || obs.Delivered == 0 {
		t.Fatalf("observations %+v", obs)
	}
}
