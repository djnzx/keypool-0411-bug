# How we found the `keypool` 0.4.11 permit-loss bug

A record of how a stuck HTTP client in a load test was traced to a slot leak in
[`keypool`](https://github.com/typelevel/keypool) 0.4.11, a transitive dependency of http4s Ember. The
tests here reproduce it. It is fixed in 0.4.12 by
**[typelevel/keypool#706](https://github.com/typelevel/keypool/pull/706)**.

## 1. The symptom

During load tests, one instance's outbound HTTP client got stuck for good. Every call to a healthy
dependency waited out its full timeout and failed, with no load, until the instance was restarted.
Other instances were fine, and the dependency was healthy.

A client that fails forever with no load is not slow, it is out of capacity. That points at the
connection pool: Ember's client limits connections with a pool of fixed size, and if its slots are
never given back, nothing is left for later calls.

## 2. Where the slots go

`keypool` is a transitive dependency, so we did not choose it directly:

| http4s | `keypool` | result |
| --- | --- | --- |
| 0.23.38 | 0.4.11 | affected |
| 0.23.39 | 0.4.12 | fixed |

We found [keypool#706](https://github.com/typelevel/keypool/pull/706), reported from a connection pool
that lost connections the same way. Its explanation fit our symptom: `keypool`'s `RequestSemaphore` (a
copy of an older cats-effect `MiniSemaphore`) hands a released slot to a waiter by completing its
`Deferred`. A waiter cancelled at that very instant still receives the slot and never returns it. Each
occurrence leaks one slot; once all are gone the pool is wedged.

That predicts two preconditions, and both must hold:

- **a queue**: more callers than slots, so some wait;
- **cancellation**: a timeout fires while a caller waits.

## 3. Reproducing it

We wanted to see it fail, not just read about it, and to know how likely it is in our setup. The spec,
[`PoolWedgeSpec`](src/test/scala/keypoolbug/PoolWedgeSpec.scala), works from the pool outward:

- **Probe.** Taking every slot at once must succeed. A failure is repeated after 5 s with no load; only
  a second failure counts as a wedge, so a lost race with stragglers is not reported.
- **Pool alone, virtual time.** `keypool`'s own scenario from #706: one slot, a holder releasing at 1 s, 8
  callers cancelled at 999 ms, then a final `take` must succeed. Failed in round 1 to 5 of 100.
  `TestControl` randomises scheduling, so a round can pass by luck.
- **Pool alone, real time.** 100 slots (Ember's default), 300 callers 150 at a time, each holding and
  being cancelled after a random 0 to 1.5 ms, so cancels land while slots are handed on. It took up to
  about 150 rounds to wedge.
- **Real Ember client.** Pool of 2, a small timeout wrapper, a local Ember server with random delays;
  bursts of 40 calls. Wedged in round 2 to 3, and the symptom matched section 1: every later call
  fails with the timeout while the server is healthy.

## 4. Proving it is the bug and not the test

For each test we kept one precondition out and checked it passes on the broken version too:

```
test                                                            queue cancel 0.4.11 0.4.12
keypool version on the classpath (prints only)                  -     -      passes  passes
pool keeps its slots when queued callers time out as one frees  yes   yes    fails   passes
default-sized pool keeps its slots when cancelled callers queue yes   yes    fails   passes
control: default-sized pool keeps its slots when none queue     no    yes    passes  passes
client recovers after a burst larger than the pool times out    yes   yes    fails   passes
control: client recovers after a burst that never times out     yes   no     passes  passes
control: client recovers after timeouts when none queue         no    yes    passes  passes
```

- Cancellation without a queue (callers capped at 65 under a pool of 100; at most 2 calls for a pool of
  2) does not wedge.
- A queue without cancellation (a 10 s timeout nobody reaches) does not wedge.

So the failures need both, as the cause predicts, and the probe and setup are sound. The same tests
pass on 0.4.12. The cats-effect version does not matter: these tests run cats-effect 3.7.1, which has
the upstream fix, and still fail on `keypool` 0.4.11.

## 5. What it means in practice

A service that caps inbound concurrency below its pool size never queues, so it does not meet the
bug. We could explain why other instances did not wedge, and why the bug appeared under a load test
that pushed callers past the pool size with timeouts. A later change to a limit or an extra outbound
call per request could turn it on.

## Run it

```
sbt test                              # http4s 0.23.38 -> keypool 0.4.11: 3 of 7 tests fail
sbt -Dhttp4s.version=0.23.39 test     # http4s 0.23.39 -> keypool 0.4.12: all 7 pass
```
