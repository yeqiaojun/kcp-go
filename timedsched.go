// The MIT License (MIT)
//
// Copyright (c) 2015 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package kcp

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const timedSchedResolution = 10 * time.Millisecond

// SystemTimedSched is the library-level timed scheduler, shared by all sessions.
// It drives periodic KCP flush()/update() calls, avoiding one goroutine per session.
var SystemTimedSched *TimedSched = NewTimedSched(defaultTimedSchedParallel())

func defaultTimedSchedParallel() int {
	n := runtime.GOMAXPROCS(0)
	if n < 2 {
		return 2
	}
	if n > 4 {
		return 4
	}
	return n
}

type timedFunc struct {
	execute func()
	ts      time.Time
}

type timedSchedShard struct {
	mu       sync.Mutex
	incoming []timedFunc
	wake     chan struct{}
}

// TimedSched is a sharded fixed-tick scheduler.
//
// Each shard owns one goroutine and scans pending tasks at a fixed cadence.
// Due-now work also wakes the shard immediately so ready tasks do not wait for
// the next periodic tick.
type TimedSched struct {
	shards    []timedSchedShard
	nextShard atomic.Uint64

	dieOnce sync.Once
	die     chan struct{}
}

// NewTimedSched creates a sharded fixed-tick scheduler with the given parallelism.
func NewTimedSched(parallel int) *TimedSched {
	if parallel < 1 {
		parallel = 1
	}

	ts := &TimedSched{
		shards: make([]timedSchedShard, parallel),
		die:    make(chan struct{}),
	}

	for i := range ts.shards {
		ts.shards[i].wake = make(chan struct{}, 1)
		go ts.runShard(&ts.shards[i])
	}

	return ts
}

func (ts *TimedSched) runShard(shard *timedSchedShard) {
	ticker := time.NewTicker(timedSchedResolution)
	defer ticker.Stop()

	var tasks []timedFunc
	for {
		select {
		case <-ticker.C:
		case <-shard.wake:
		case <-ts.die:
			return
		}

		tasks = ts.drainIncoming(shard, tasks)
		if len(tasks) == 0 {
			continue
		}

		now := time.Now()
		kept := tasks[:0]
		for i := range tasks {
			task := tasks[i]
			if now.After(task.ts) || now.Equal(task.ts) {
				tasks[i] = timedFunc{}
				task.execute()
				continue
			}
			kept = append(kept, task)
		}

		clear(tasks[len(kept):])
		tasks = kept
	}
}

func (ts *TimedSched) drainIncoming(shard *timedSchedShard, tasks []timedFunc) []timedFunc {
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if len(shard.incoming) == 0 {
		return tasks
	}

	tasks = append(tasks, shard.incoming...)
	clear(shard.incoming)
	shard.incoming = shard.incoming[:0]
	return tasks
}

// Put a function 'f' awaiting to be executed at 'deadline'
func (ts *TimedSched) Put(f func(), deadline time.Time) {
	if f == nil {
		return
	}

	select {
	case <-ts.die:
		return
	default:
	}

	idx := int((ts.nextShard.Add(1) - 1) % uint64(len(ts.shards)))
	shard := &ts.shards[idx]

	shard.mu.Lock()
	shard.incoming = append(shard.incoming, timedFunc{execute: f, ts: deadline})
	shard.mu.Unlock()

	if !deadline.After(time.Now()) {
		select {
		case shard.wake <- struct{}{}:
		default:
		}
	}
}

// Close terminates this scheduler
func (ts *TimedSched) Close() {
	ts.dieOnce.Do(func() {
		close(ts.die)
	})
}
