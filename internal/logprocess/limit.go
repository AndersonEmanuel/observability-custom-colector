package logprocess

import (
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

// maxLimitWait bounds the wait of one record for the rate limit; a record that would wait longer
// is dropped and counted. Alloy waits without a bound; 10s is the flush timeout of its stages.
const maxLimitWait = 10 * time.Second

// bucket is a token bucket over monotonic time, like golang.org/x/time/rate, which Alloy uses.
type bucket struct {
	tokens float64
	last   time.Time
}

// limiter is Alloy's stage.limit: one bucket, or one per value of a trusted label with a hard
// cap on their number. Records without a value for the label are not limited, as in Alloy.
type limiter struct {
	settings config.RateLimit
	mutex    sync.Mutex
	shared   bucket
	// current and previous are two generations of per-label buckets: a label used in the
	// previous generation moves to the current one, the others are forgotten at the next turn.
	// Together they never hold more than MaxDistinctLabels buckets.
	current, previous map[string]*bucket
}

func newLimiter(settings config.RateLimit) *limiter {
	return &limiter{settings: settings, shared: bucket{tokens: float64(settings.Burst)}, current: map[string]*bucket{}, previous: map[string]*bucket{}}
}

// reserve takes one token and returns how long the record must wait for it; ok is false when
// the record is dropped instead.
func (limiter *limiter) reserve(label string, now time.Time) (wait time.Duration, ok bool) {
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	target := &limiter.shared
	if limiter.settings.ByLabelName != "" {
		if label == "" {
			return 0, true
		}
		target = limiter.labelBucket(label, now)
	}
	elapsed := now.Sub(target.last).Seconds()
	if elapsed > 0 {
		target.tokens = min(float64(limiter.settings.Burst), target.tokens+elapsed*limiter.settings.Rate)
		target.last = now
	}
	if target.tokens >= 1 {
		target.tokens--
		return 0, true
	}
	if limiter.settings.Drop {
		return 0, false
	}
	wait = time.Duration((1 - target.tokens) / limiter.settings.Rate * float64(time.Second))
	if wait > maxLimitWait {
		return 0, false
	}
	target.tokens-- // the token is taken now and paid for by the wait
	return wait, true
}

func (limiter *limiter) labelBucket(label string, now time.Time) *bucket {
	if found := limiter.current[label]; found != nil {
		return found
	}
	if found := limiter.previous[label]; found != nil {
		delete(limiter.previous, label)
		limiter.current[label] = found
		return found
	}
	half := max(1, limiter.settings.MaxDistinctLabels/2)
	if len(limiter.current) >= half {
		limiter.previous, limiter.current = limiter.current, make(map[string]*bucket, half)
	}
	for len(limiter.current)+len(limiter.previous) >= limiter.settings.MaxDistinctLabels {
		for key := range limiter.previous { // forget one bucket of the old generation
			delete(limiter.previous, key)
			break
		}
	}
	created := &bucket{tokens: float64(limiter.settings.Burst), last: now}
	limiter.current[label] = created
	return created
}

// admit applies the rate limit to one record, waiting when the limit does not drop. A closed
// processor lets waiting records through rather than lose them at shutdown.
func (processor *Processor) admit(identity identity) bool {
	wait, ok := processor.limiter.reserve(identity.label(processor.limiter.settings.ByLabelName), processor.now())
	if !ok {
		return false
	}
	if wait > 0 {
		processor.counters.limitWait.Add(uint64(wait))
		processor.sleep(wait, processor.closed)
	}
	return true
}
