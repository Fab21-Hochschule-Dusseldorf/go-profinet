# Upgrading

What an application changes when it moves to a release whose notes have a
"Breaking" section. Releases without one need nothing.

## v0.29.0

The Go API is compatible: no exported identifier was removed or changed.
What changed is when calls return and what `Close` waits for.

### `device.Device.AbortAR` requests the abort

Before, `AbortAR` returned once the AR was released. Now it returns once the
abort is admitted: the AR refuses records, alarms and cyclic use at once,
and its `Config.Authorize` grant has ended, but its FrameID, alarm
endpoints, submodules and entry in `ARs` are released afterwards, on a
goroutine of the device, and `Handler.StateChanged` reports Closed after
that.

- Code that only ends an AR needs no change.
- Code that reads `ARs`, `Stats` or the submodule owners right after
  `AbortAR` and expects the AR gone waits for the release:

  ```go
  done, err := dev.AbortARDone(uuid)
  if err != nil {
      return err // profinet.ErrNotFound: no such AR
  }
  select {
  case <-done: // released
  case <-ctx.Done():
      return ctx.Err()
  }
  ```

- Until the release, the AR is still found: a second `AbortAR` joins the
  abort and returns nil, where it used to return `profinet.ErrNotFound`
  once the first had returned. Code that relies on `ErrNotFound` to learn
  that an AR is gone waits for `AbortARDone` first.
- `AbortAR` may now be called from every `Handler` method; from
  `AlarmAck` it used to deadlock.
- An alarm that waits for the previous alarm of its priority when the
  AR's abort is admitted is not sent: `SendAlarm` returns an error
  matching `profinet.ErrAborted`.

### `Close` is bounded and may be called from a callback

`device.Device.Close`, `controller.Device.Close`, `controller.Controller.Close`
and `dcp.Responder.Close` wait for application code (Handler methods,
`Authorize`, `Events`, `Metrics`, `Store.Save`, `ApplyIP`, `SetDHCP`, `OnState`, `OnAlarm`,
`dcp.Policy.Authorize` and `Audit`) at most `CloseTimeout` (`device.Config`
and `controller.Config`, 5 s by default; the DCP responder does not wait).
A callback still running then is abandoned: `Close` returns, the callback
goes on running on its own goroutine until it returns, what it returns is
discarded, and the device makes no further call. `Stats().Callbacks`
(device, DCP responder) and `Controller.Callbacks()` count them.

- A callback that must finish before the process exits finishes within
  `CloseTimeout`, or the application waits for it itself.
- Calling `Close` from a callback was forbidden and is now allowed: it
  returns after at most `CloseTimeout` (and, for a device or a controller
  with a Logger, at most one second more for the log entries still
  queued, as in v0.28.2).
- A test that checks for leaked goroutines right after `Close` sees an
  abandoned callback until it returns; release what it waits for first.

### Callbacks of an aborted AR

Once an AR's abort is admitted, the device no longer waits for an
`AlarmAck` or `PrmEnd` of that AR (they are abandoned and counted), and
delivers no further `AlarmAck` for it. `PrmEnd` was already bounded by its
context; it now also ends with the AR.

### The device's RPC workers keep two for requests without application code

A device whose application configured a `Handler`, `Authorize`, `Events`,
`Store` or `Metrics` lets at most 6 of its 8 RPC workers serve Connect,
Control, Read, ReadImplicit and Write requests, which may run that code,
and one source (an IPv4 address or an IPv6 /64) at most one of them at a
time: PROFINET RPC authenticates nobody, so no single peer may take the
others' share. A request beyond them is refused at once, where it used to
wait for a worker: a Read or Write with PNIORW "resource busy" (0xC2), a Connect,
PrmBegin or PrmEnd with CMRPC "out of memory" (0x08). `Stats.Busy` counts
them. A Release is always served by the other two.

- A controller retries a refused Read or Write as it retries any busy
  answer; a refused Connect is retried as a Connect the device could not
  take. An application that sees `Stats.Busy` grow has callbacks that
  take long: make them return promptly, or move their work to its own
  goroutine.
- A controller whose requests to the device overlap (several RPC
  activities from one address, a controller and an engineering tool on one
  host) sees the second refused while the first runs application code;
  it retries as for any busy answer.
- A device without any of these callbacks takes no reservation and
  behaves as before.

### `Authorize`, `ReadRecord` and `WriteRecord` end with their request

The RPC worker waits for them until the request's context ends (30 s, a
Connect's CM activity timeout, or the controller's CL-RPC cancel), not
until they return. Then a decision is refused with `ErrLateDecision`, a
`ReadRecord` answered "read error" and a `WriteRecord` "write error"; the
callback is abandoned and counted in `Stats().Callbacks`, and keeps its
request's reservation until it returns.

- A callback that honours its context needs no change.
- A `WriteRecord` that ignores its context and returns late may store data
  the controller was told was not written: honour the context, or make
  the write idempotent.

### `rpc.Server`: a bounded wait for a worker, and cancel

For applications that run their own `rpc.Server`:
`ServerOptions.HandlerTimeout` now bounds a call from when its request is
complete, its wait for a worker included. A request still waiting at the
deadline is rejected with `StatusServerTooBusy` (counted in
`ServerStats.Busy`); the handler of one that got a worker has what is left
of the timeout. A client's CL-RPC cancel ends the call's context; a call
cancelled before it got a worker is answered with a FAULT
(`StatusFaultCancel`) and its handler never runs.
