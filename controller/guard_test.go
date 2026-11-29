// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-profinet/device"
	"github.com/otfabric/go-profinet/pnio"
)

// TestCallbackFailures: an OnState and an OnAlarm that panic or end their
// goroutine (runtime.Goexit) do not end the lifecycle or the alarm
// goroutine: the device reaches Running and its alarm is acknowledged.
func TestCallbackFailures(t *testing.T) {
	for name, fail := range map[string]func(){"panic": func() { panic("callback") }, "goexit": runtime.Goexit} {
		t.Run(name, func(t *testing.T) {
			n := newNet(t)
			c, _ := n.controller()
			dev, _ := n.device(devIP)
			var states, alarms atomic.Int32
			cd, err := c.AddDevice(DeviceConfig{StationName: "dut", Model: testModel(),
				OnState: func(_, _ State, _ error) { states.Add(1); fail() },
				OnAlarm: func(AlarmEvent) { alarms.Add(1); fail() }})
			if err != nil {
				t.Fatal(err)
			}
			waitState(t, cd, StateRunning, 10*time.Second)
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if ars := dev.ARs(); len(ars) == 1 && ars[0].State == device.ARStateData {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("device AR not in Data")
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := dev.SendAlarm(ctx, device.Alarm{Type: pnio.AlarmProcess, Slot: 3, Subslot: 1}); err != nil {
				t.Fatalf("alarm not acknowledged: %v", err)
			}
			if states.Load() < 2 || alarms.Load() != 1 {
				t.Fatalf("%d state calls, %d alarm calls", states.Load(), alarms.Load())
			}
		})
	}
}
