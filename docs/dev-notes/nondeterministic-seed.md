# Dev note: the "deterministic" simulator gave three different answers for one seed

**Date:** 2026-11-19, during development · **Severity:** high for the project; no data was at risk, but the main testing tool was quietly unreliable · **Status:** fixed · **Blameless:** the author wrote the bug.

## Summary

The simulator's value rests on one promise: a seed replays exactly, so a failing seed is a reproducible bug report. That promise was broken. One seed, replayed ten times on the same binary, failed 7 times and passed 3 times, and the passing runs differed from each other. The cause was ranging over a Go map, whose order is randomized, on a code path that draws from the seeded random generator. Every bug-hunting count measured before the fix was unreliable, including a "0 of 2,000 seeds" result that was simply wrong.

## Impact

- A failing seed couldn't be relied on to fail again. Debugging a simulator failure depends on replaying it with a verbose trace, so a whole class of failures would have been close to impossible to debug.
- The counts of how often each injected bug is caught were noise. The case that exposed this: the `CommitPrevTerm` hunt reported **0 of 2,000** seeds, and a 20,000-seed run on the same code then reported seed **480** as its first catch.
- Clean runs of the correct implementation weren't affected in a way that hid bugs, since each run is still a valid execution. But they weren't reproducible either.

## Detection

A contradiction between two runs of the bug hunt (`TestHuntBugs`), with no code change in between:

| Run | Seeds | `CommitPrevTerm` caught | First failing seed |
|---|---|---|---|
| 1 | 1..2,000 | 0 | none |
| 2 | 1..20,000 (180 s) | 2 | **480** |

Seed 480 is inside 1..2,000, so the first run had run it and passed. Replaying seed 480 ten times gave three different outcomes:

```
7×  FAIL state-machine-safety  ops=9   events=1455  sim=2.4s
2×  ok                         ops=90  events=7723  sim=15.4s
1×  ok                         ops=90  events=8283  sim=16.2s
```

## Timeline

All on 2026-11-19, in order:

1. `TestDeterminism` was written early on. It ran seeds 7, 42 and 1234 twice each, compared event counts and outcomes, and passed.
2. The bug hunt over 1,000, then 2,000, seeds reported `CommitPrevTerm` as never caught. I added a per-seed fault pace (some seeds inject faults every 20 to 200 ms) to make it reachable. Still 0 of 2,000.
3. A 20,000-seed hunt ran in the background while other work continued. It reported seed 480.
4. 480 < 2,000, so either the code had changed or the simulator wasn't deterministic. The code hadn't changed.
5. The ten-replay experiment above confirmed nondeterminism.
6. Searching `sim/` for `range` over maps found two loops on an RNG-consuming path. I fixed them, strengthened the determinism test, and re-ran every hunt from scratch.

## Root cause

When a leader steps down, the simulator's node driver tells every client with an outstanding request to retry:

```go
for idx, p := range n.props {        // map[uint64]pendingProp
    s.reply(n, p.client, p.op, response{retry: true})
    ...
}
for ctx, p := range n.reads { ... }  // map[uint64]pendingRead
```

`s.reply` sends the answer over the simulated network. That draws from the seeded RNG three times: drop or not, duplicate or not, delay. Go deliberately randomizes map iteration order. With two or more requests pending, the RNG values went to the replies in a different order on each run. Every later random choice shifted with them: message delays, fault timing, client operations.

Why `TestDeterminism` didn't catch it: the bug needs a leader to step down with **at least two** requests outstanding. Seeds 7, 42 and 1234 never did that, and the check compared summary counts rather than the whole history.

## Fix

- Iterate pending requests in sorted key order (`sortedKeys`, `sim/sim.go`). The other map loops in `sim/` were audited too. Those in the invariant checks don't touch the RNG, but now also go in key order, so failure messages are stable.
- `Report.Digest` is a SHA-256 over the complete client history (every input, output and timestamp), each replica's final applied index and state hash, and the event count. Two runs agree only if they're identical.
- `TestDeterminism` now runs 20 seeds × every configuration (the correct one plus each injected bug), twice each, and compares digests. The bug configurations matter: they're what drives leaders to step down with requests pending.
- Every hunt count in the README was measured after the fix.

## Test that guards it

`sim.TestDeterminism`: 20 seeds (470 to 489, which include 480) × 9 configurations, each run twice and compared by digest. It passed three consecutive times (`-count=3`) after the fix.

## Lessons

- **"Deterministic" needs a test as strong as the claim.** Compare the whole observable history, not summary numbers. Run it on the configurations that reach unusual paths, not only the happy one.
- **In a seeded simulation, every `range` over a map on a path that touches the RNG is a bug**, even when the loop looks order-independent. Here the loop body was "reply to each", which seems commutative; the RNG made it not.
- **A surprising result is information.** "0 of 2,000" for a famous Raft bug should have been questioned before it was believed. The contradiction with the 20,000-seed run is what finally forced the check.

## Action items

- [x] Sorted iteration in the driver; audit of all map ranges in `sim/`.
- [x] Digest-based determinism test across all bug configurations.
- [x] Re-run and re-pin every injected-bug seed.
- [ ] A lint (a `go vet` analyzer) flagging `range` over a map inside `package sim`. Not done; for now this postmortem and the test are the guard.
