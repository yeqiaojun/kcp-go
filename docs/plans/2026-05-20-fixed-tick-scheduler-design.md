# Fixed Tick Scheduler Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Replace the current heap-and-timer session scheduler with a sharded fixed-tick scheduler, then measure the 5000-session before/after CPU baseline.

**Architecture:** Keep `TimedSched` as the public/internal scheduling entry point, but replace its internals with fixed shards that each own a ticker and a task slice. `UDPSession.update` keeps rescheduling itself through `TimedSched.Put`, so the behavior stays explicit while removing the current prepend goroutine, heap operations, and per-worker timer resets.

**Tech Stack:** Go, `testing`, `go test -bench`, existing `UDPSession`/`TimedSched` internals.

---

### Task 1: Add scheduler regression coverage and a 5000-session benchmark

**Files:**
- Modify: `D:\kcp-go\sess_test.go`

**Step 1: Write the failing test**

Add a regression test that proves `NewTimedSched(0)` still executes scheduled work instead of silently creating a dead scheduler.

**Step 2: Run test to verify it fails**

Run: `go test ./... -run TestTimedSchedZeroParallelStillRunsTasks -count=1`
Expected: FAIL because the current scheduler creates zero workers and never executes the task.

**Step 3: Add the benchmark harness**

Add a benchmark that creates a dedicated scheduler, schedules 5000 recurring tasks, waits for steady-state execution, and reports the scheduling cost.

**Step 4: Run the benchmark as the pre-change baseline**

Run: `go test -run ^$ -bench BenchmarkTimedSched5000Recurring -benchmem -count=3`
Expected: PASS with baseline timing/allocation numbers captured for later comparison.

### Task 2: Replace the scheduler internals with sharded fixed-tick workers

**Files:**
- Modify: `D:\kcp-go\timedsched.go`
- Modify: `D:\kcp-go\sess.go`

**Step 1: Implement fixed shards**

Each shard owns:
- a ticker
- a protected pending-task slice
- a staging queue for new tasks
- a compacting scan that executes due tasks and retains future tasks

**Step 2: Preserve the existing external contract**

Keep:
- `NewTimedSched(parallel int) *TimedSched`
- `(*TimedSched).Put(func(), deadline time.Time)`
- `(*TimedSched).Close()`

Behavior changes:
- clamp `parallel` to at least 1
- remove the prepend goroutine, worker-local heap, and per-task timer reset logic
- wake shards immediately only for already-due tasks

**Step 3: Keep `UDPSession` integration minimal**

Continue to call:
- `SystemTimedSched.Put(sess.update, time.Now())` on session creation
- `SystemTimedSched.Put(s.update, time.Now().Add(...))` after each update

No API expansion in `UDPSession` unless verification proves it is required.

### Task 3: Verify correctness and collect after-change numbers

**Files:**
- Modify if needed: `D:\kcp-go\sess_test.go`

**Step 1: Run targeted scheduler tests**

Run: `go test ./... -run "TestTimedSched(Close|ZeroParallelStillRunsTasks)" -count=1`

**Step 2: Run the same scheduler benchmark again**

Run: `go test -run ^$ -bench BenchmarkTimedSched5000Recurring -benchmem -count=3`

**Step 3: Run broader regression coverage**

Run: `go test ./... -count=1`

**Step 4: Compare baseline vs after**

Report:
- ns/op delta
- allocs/op delta
- any behavior changes or residual risks
