package logship

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// limiter is a token bucket for the requests that open a log, like client-go's default rate
// limiter (5 per second, burst 10). It limits request starts, not the bytes of open streams.
type limiter struct {
	mu       sync.Mutex
	perToken time.Duration
	burst    float64
	tokens   float64
	last     time.Time
}

func newLimiter(perSecond, burst int) *limiter {
	return &limiter{perToken: time.Second / time.Duration(max(perSecond, 1)), burst: float64(max(burst, 1)),
		tokens: float64(max(burst, 1)), last: time.Now()}
}

// wait takes a token, waiting for it at most until requestContext ends.
func (bucket *limiter) wait(requestContext context.Context) bool {
	bucket.mu.Lock()
	now := time.Now()
	bucket.tokens = min(bucket.burst, bucket.tokens+float64(now.Sub(bucket.last))/float64(bucket.perToken))
	bucket.last = now
	bucket.tokens-- // a reservation: later callers wait behind this one
	missing := -bucket.tokens
	bucket.mu.Unlock()
	if missing <= 0 {
		return requestContext.Err() == nil
	}
	if sleep(requestContext, time.Duration(missing*float64(bucket.perToken))) {
		return true
	}
	bucket.mu.Lock()
	bucket.tokens++ // the reservation is given back
	bucket.mu.Unlock()
	return false
}

// sleep waits for delay unless the context ends first.
func sleep(waitContext context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-waitContext.Done():
		return false
	case <-timer.C:
		return true
	}
}

// backoff doubles a randomized delay from minimum to maximum, like the dskit backoff Alloy uses.
type backoff struct {
	minimum, maximum, next time.Duration
}

func newBackoff(minimum, maximum time.Duration) *backoff {
	return &backoff{minimum: minimum, maximum: maximum, next: minimum}
}

// delay returns a duration between half and all of the current step, then doubles the step. The
// randomness keeps hundreds of streams from reconnecting in step.
func (state *backoff) delay() time.Duration {
	step := state.next
	state.next = min(state.maximum, 2*state.next)
	return step/2 + rand.N(step/2+1) // #nosec G404 -- jitter, not a secret
}

func (state *backoff) wait(waitContext context.Context) bool {
	return sleep(waitContext, state.delay())
}

func (state *backoff) reset() { state.next = state.minimum }

// budget bounds the bytes of log records waiting between the readers and the batcher. Waiters are
// served in order, so a large record is not passed over forever.
type budget struct {
	mu        sync.Mutex
	available int
	capacity  int
	waiting   []*budgetWaiter
}

type budgetWaiter struct {
	amount int
	ready  chan struct{}
}

func newBudget(capacity int) *budget { return &budget{available: capacity, capacity: capacity} }

func (pool *budget) acquire(waitContext context.Context, amount int) bool {
	amount = min(max(amount, 1), pool.capacity)
	pool.mu.Lock()
	if len(pool.waiting) == 0 && pool.available >= amount {
		pool.available -= amount
		pool.mu.Unlock()
		return true
	}
	waiter := &budgetWaiter{amount: amount, ready: make(chan struct{})}
	pool.waiting = append(pool.waiting, waiter)
	pool.mu.Unlock()
	select {
	case <-waiter.ready:
		return true
	case <-waitContext.Done():
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for index, candidate := range pool.waiting {
		if candidate == waiter {
			pool.waiting = append(pool.waiting[:index], pool.waiting[index+1:]...)
			pool.grant()
			return false
		}
	}
	// Granted while the context ended: give it back.
	pool.available += amount
	pool.grant()
	return false
}

func (pool *budget) release(amount int) {
	amount = min(max(amount, 1), pool.capacity)
	pool.mu.Lock()
	defer pool.mu.Unlock()
	pool.available = min(pool.capacity, pool.available+amount)
	pool.grant()
}

// grant serves the waiters in order; the caller holds the lock.
func (pool *budget) grant() {
	for len(pool.waiting) > 0 && pool.waiting[0].amount <= pool.available {
		waiter := pool.waiting[0]
		pool.waiting = pool.waiting[1:]
		pool.available -= waiter.amount
		close(waiter.ready)
	}
}

func (pool *budget) used() int {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	return pool.capacity - pool.available
}
