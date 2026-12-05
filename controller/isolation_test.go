// SPDX-License-Identifier: MIT

package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-profinet"
	"github.com/otfabric/go-profinet/device"
	"github.com/otfabric/go-profinet/pnio"
)

func waitDeviceData(t *testing.T, dev *device.Device) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if ars := dev.ARs(); len(ars) == 1 && ars[0].State == device.ARStateData {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("device AR not in Data")
		}
	}
}

func sendProcessAlarm(d *device.Device, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.SendAlarm(ctx, device.Alarm{Type: pnio.AlarmProcess, Slot: 3, Subslot: 1})
}

// stationHolder blocks the Metrics calls of one station: OnAlarm and
// OnStateChange to Offline.
type stationHolder struct {
	profinet.NopMetrics
	station string
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
}

func newStationHolder(station string) *stationHolder {
	return &stationHolder{station: station, entered: make(chan struct{}), gate: make(chan struct{})}
}

func (m *stationHolder) hold(st string) {
	if st != m.station {
		return
	}
	m.once.Do(func() { close(m.entered) })
	<-m.gate
}

func (m *stationHolder) OnAlarm(st, _ string, _ bool) { m.hold(st) }

func (m *stationHolder) OnStateChange(st, _, to string, _ error) {
	if to == StateOffline.String() {
		m.hold(st)
	}
}

// twoDevices runs a controller with two devices, dut1 and dut2, both
// Running with their ARs in Data.
func twoDevices(t *testing.T, cfg func(*Config), one, two DeviceConfig) (*Device, *Device, *device.Device, *device.Device) {
	t.Helper()
	n := newNet(t)
	c, _ := n.controller(func(c *Config) { c.CloseTimeout = 50 * time.Millisecond; cfg(c) })
	d1, _ := n.device("192.168.0.10", func(c *device.Config) { c.StationName = "dut1" })
	d2, _ := n.device("192.168.0.11", func(c *device.Config) { c.StationName = "dut2" })
	one.StationName, one.Model = "dut1", testModel()
	two.StationName, two.Model = "dut2", testModel()
	for _, dc := range []*DeviceConfig{&one, &two} {
		dc.ReconnectMin, dc.ReconnectMax = 10*time.Millisecond, 50*time.Millisecond
	}
	c1, err := c.AddDevice(one)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := c.AddDevice(two)
	if err != nil {
		t.Fatal(err)
	}
	waitState(t, c1, StateRunning, 15*time.Second)
	waitState(t, c2, StateRunning, 15*time.Second)
	waitDeviceData(t, d1)
	waitDeviceData(t, d2)
	return c1, c2, d1, d2
}

// restarts aborts the device's ARs and reports whether the controller
// leaves Running and comes back to it.
func restarts(c *Device, d *device.Device) (bool, State) {
	for _, a := range d.ARs() {
		_ = d.AbortAR(a.UUID)
	}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if st, _ := c.State(); st != StateRunning {
			break
		}
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if st, _ := c.State(); st == StateRunning {
			return true, st
		}
	}
	st, _ := c.State()
	return false, st
}

func entered(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s not called", what)
	}
}

// TestOnAlarmDoesNotWithholdTheAck: while a device's OnAlarm blocks, the
// controller acknowledges that device's alarms and another device's.
func TestOnAlarmDoesNotWithholdTheAck(t *testing.T) {
	gate, in := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	_, _, d1, d2 := twoDevices(t, func(*Config) {},
		DeviceConfig{OnAlarm: func(AlarmEvent) { once.Do(func() { close(in) }); <-gate }}, DeviceConfig{})
	if err := sendProcessAlarm(d1, 3*time.Second); err != nil {
		t.Fatalf("alarm of the device whose OnAlarm blocks: %v", err)
	}
	entered(t, in, "OnAlarm")
	if err := sendProcessAlarm(d1, 3*time.Second); err != nil {
		t.Fatalf("second alarm of the device whose OnAlarm blocks: %v", err)
	}
	if err := sendProcessAlarm(d2, 3*time.Second); err != nil {
		t.Fatalf("alarm of another device: %v", err)
	}
}

// TestMetricsDoNotWithholdTheAck: while the controller's Metrics.OnAlarm
// blocks for one device, the controller acknowledges its alarms and
// another device's.
func TestMetricsDoNotWithholdTheAck(t *testing.T) {
	m := newStationHolder("dut1")
	defer close(m.gate)
	_, _, d1, d2 := twoDevices(t, func(c *Config) { c.Metrics = m }, DeviceConfig{}, DeviceConfig{})
	if err := sendProcessAlarm(d1, 3*time.Second); err != nil {
		t.Fatalf("alarm while Metrics.OnAlarm blocks: %v", err)
	}
	entered(t, m.entered, "Metrics.OnAlarm")
	if err := sendProcessAlarm(d2, 3*time.Second); err != nil {
		t.Fatalf("alarm of another device: %v", err)
	}
}

// TestOnStateDoesNotHoldTheLifecycle: while a device's OnState blocks,
// the controller reconnects that device and another one, and
// acknowledges the other's alarms.
func TestOnStateDoesNotHoldTheLifecycle(t *testing.T) {
	gate, in := make(chan struct{}), make(chan struct{})
	defer close(gate)
	var once sync.Once
	c1, c2, d1, d2 := twoDevices(t, func(*Config) {}, DeviceConfig{OnState: func(_, to State, _ error) {
		if to == StateOffline {
			once.Do(func() { close(in) })
			<-gate
		}
	}}, DeviceConfig{})
	ok, st := restarts(c1, d1)
	entered(t, in, "OnState")
	if !ok {
		t.Fatalf("no reconnect while its OnState blocks: in %s", st)
	}
	if ok, st := restarts(c2, d2); !ok {
		t.Fatalf("another device did not reconnect: in %s", st)
	}
	waitDeviceData(t, d2)
	if err := sendProcessAlarm(d2, 3*time.Second); err != nil {
		t.Fatalf("alarm of another device: %v", err)
	}
}

// TestMetricsDoNotHoldTheLifecycle: while the controller's
// Metrics.OnStateChange blocks for one device, both devices reconnect.
func TestMetricsDoNotHoldTheLifecycle(t *testing.T) {
	m := newStationHolder("dut1")
	defer close(m.gate)
	c1, c2, d1, d2 := twoDevices(t, func(c *Config) { c.Metrics = m }, DeviceConfig{}, DeviceConfig{})
	ok, st := restarts(c1, d1)
	entered(t, m.entered, "Metrics.OnStateChange")
	if !ok {
		t.Fatalf("no reconnect while Metrics.OnStateChange blocks: in %s", st)
	}
	if ok, st := restarts(c2, d2); !ok {
		t.Fatalf("another device did not reconnect: in %s", st)
	}
}
