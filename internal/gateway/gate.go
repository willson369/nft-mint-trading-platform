package gateway

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/bits-and-blooms/bloom/v3"
)

// Sentinel-like local limiter: QPS window + circuit breaker.
type RateLimiter struct {
	limit   int64
	window  time.Duration
	count   atomic.Int64
	resetAt atomic.Int64
	blocked atomic.Int64
}

func NewRateLimiter(qps int, window time.Duration) *RateLimiter {
	rl := &RateLimiter{limit: int64(qps), window: window}
	rl.resetAt.Store(time.Now().Add(window).UnixNano())
	return rl
}

func (r *RateLimiter) Allow() bool {
	now := time.Now().UnixNano()
	reset := r.resetAt.Load()
	if now >= reset {
		if r.resetAt.CompareAndSwap(reset, time.Now().Add(r.window).UnixNano()) {
			r.count.Store(0)
		}
	}
	if r.count.Add(1) > r.limit {
		r.blocked.Add(1)
		return false
	}
	return true
}

func (r *RateLimiter) Blocked() int64 { return r.blocked.Load() }

// BloomGuard intercepts known-bad actors / replay fingerprints.
// False-positive rate is tunable; default targets ~1% FP for expected N.
type BloomGuard struct {
	mu     sync.RWMutex
	filter *bloom.BloomFilter
	hits   atomic.Int64
	miss   atomic.Int64
}

func NewBloomGuard(expectedN uint, fpRate float64) *BloomGuard {
	return &BloomGuard{filter: bloom.NewWithEstimates(expectedN, fpRate)}
}

func (b *BloomGuard) AddMalicious(fingerprint string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.filter.AddString(fingerprint)
}

func (b *BloomGuard) IsMalicious(fingerprint string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.filter.TestString(fingerprint) {
		b.hits.Add(1)
		return true
	}
	b.miss.Add(1)
	return false
}

func (b *BloomGuard) Stats() (hits, miss int64) {
	return b.hits.Load(), b.miss.Load()
}

// Gate combines bloom intercept + QPS limit (gateway protection net).
type Gate struct {
	Bloom *BloomGuard
	QPS   *RateLimiter
}

func NewGate(qps int, bloomN uint, fp float64) *Gate {
	return &Gate{
		Bloom: NewBloomGuard(bloomN, fp),
		QPS:   NewRateLimiter(qps, time.Second),
	}
}

// Admit returns false when request should be rejected at the edge.
func (g *Gate) Admit(fingerprint string) (ok bool, reason string) {
	if g.Bloom.IsMalicious(fingerprint) {
		return false, "BLOOM_BLOCK"
	}
	if !g.QPS.Allow() {
		return false, "RATE_LIMIT"
	}
	return true, ""
}
