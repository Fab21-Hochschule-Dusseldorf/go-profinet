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
