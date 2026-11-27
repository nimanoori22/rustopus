# Changelog

## 0.3.0 — 2026-11-27

- Add `Arm::try_send_once` for caller-managed retries. It returns typed
  admission denials immediately and shares all admission limits with `send`.

## 0.2.0 — 2026-11-12

### Added

- Optional exact rolling request budgets, combined across all configured
  minute/hour/day windows and shared by clones of an arm.
- Validated `Budget` definitions and an infallible `ArmBuilder::budget` method.
- Typed admission errors for returned history-allocation failures and
  unrepresentable time/pacing calculations.

### Fixed

- Retain a policy-requested shared pause when the current request exhausts its
  attempts, so subsequent admissions on that arm honor it.
- Recheck pauses introduced or extended while waiting for pacing admission.

### Upgrade notes

- Change the dependency to `rustopus = "0.2"`. Existing builder methods and
  `build`/`build_with` signatures are unchanged. Budgets are opt-in.
- Every admitted retry counts against every configured budget. Waiting is
  asynchronous and remains covered by the caller's total timeout/cancellation.
- Existing callers can observe additional waiting where a final response's
  pause was previously discarded. StatusPolicy's 60-second Retry-After cap and
  unsupported HTTP-date behavior are unchanged.
- Keep wildcard arms when matching non-exhaustive request errors; the new
  `Error::Admission` reports a local failure before dispatch and policy handling.
- Histories remain process-local and reset on restart. Queue memory grows
  lazily with configured counts; no separate memory ceiling is imposed.
