package gateway

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/bits-and-blooms/bloom/v3"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

// RateLimiter: fixed window QPS guard.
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

// KeyedLimiter applies per-key QPS (user / IP / device).
type KeyedLimiter struct {
	qps    int
	window time.Duration
	mu     sync.Mutex
	keys   map[string]*RateLimiter
}

func NewKeyedLimiter(qps int, window time.Duration) *KeyedLimiter {
	return &KeyedLimiter{qps: qps, window: window, keys: make(map[string]*RateLimiter)}
}

func (k *KeyedLimiter) Allow(key string) bool {
	if key == "" {
		key = "_"
	}
	k.mu.Lock()
	lim, ok := k.keys[key]
	if !ok {
		lim = NewRateLimiter(k.qps, k.window)
		k.keys[key] = lim
	}
	k.mu.Unlock()
	return lim.Allow()
}

// CircuitBreaker opens when error ratio exceeds threshold in a window.
type CircuitBreaker struct {
	errorRate float64
	window    time.Duration
	openFor   time.Duration
	success   atomic.Int64
	failure   atomic.Int64
	openedAt  atomic.Int64
	mu        sync.Mutex
	resetAt   time.Time
}

func NewCircuitBreaker(errorRate float64, window, openFor time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		errorRate: errorRate,
		window:    window,
		openFor:   openFor,
		resetAt:   time.Now().Add(window),
	}
}

func (c *CircuitBreaker) Allow() bool {
	opened := c.openedAt.Load()
	if opened > 0 {
		if time.Now().UnixNano() < opened {
			return false
		}
		c.openedAt.Store(0)
	}
	return true
}

func (c *CircuitBreaker) Observe(success bool) {
	c.mu.Lock()
	if time.Now().After(c.resetAt) {
		c.success.Store(0)
		c.failure.Store(0)
		c.resetAt = time.Now().Add(c.window)
	}
	c.mu.Unlock()
	if success {
		c.success.Add(1)
	} else {
		c.failure.Add(1)
	}
	s, f := c.success.Load(), c.failure.Load()
	total := s + f
	if total >= 20 && float64(f)/float64(total) >= c.errorRate {
		c.openedAt.Store(time.Now().Add(c.openFor).UnixNano())
	}
}

// BloomGuard intercepts known-bad fingerprints.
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

func (b *BloomGuard) Replace(filter *bloom.BloomFilter) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.filter = filter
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

// AdmitRequest carries multi-dimensional identity for Ideal risk policy.
type AdmitRequest struct {
	Fingerprint string
	UserID      string
	IP          string
	DeviceID    string
}

// Gate is the ideal edge protection net.
type Gate struct {
	Bloom   *BloomGuard
	InstQPS *RateLimiter
	UserQPS *KeyedLimiter
	IPQPS   *KeyedLimiter
	DevQPS  *KeyedLimiter
	Breaker *CircuitBreaker
	Policy  policy.RiskPolicy
}

func NewGateFromPolicy(p policy.RiskPolicy) *Gate {
	return &Gate{
		Bloom:   NewBloomGuard(p.BloomExpectedN, p.BloomFPRate),
		InstQPS: NewRateLimiter(p.InstanceQPS, time.Second),
		UserQPS: NewKeyedLimiter(p.UserQPS, time.Second),
		IPQPS:   NewKeyedLimiter(p.IPQPS, time.Second),
		DevQPS:  NewKeyedLimiter(p.DeviceQPS, time.Second),
		Breaker: NewCircuitBreaker(p.CircuitErrorRate, p.CircuitWindow, p.CircuitOpenFor),
		Policy:  p,
	}
}

// NewGate keeps backward-compatible constructor used by older tests.
func NewGate(qps int, bloomN uint, fp float64) *Gate {
	p := policy.Ideal().Risk
	p.InstanceQPS = qps
	p.BloomExpectedN = bloomN
	p.BloomFPRate = fp
	return NewGateFromPolicy(p)
}

func (g *Gate) Admit(fingerprint string) (bool, string) {
	return g.AdmitDim(AdmitRequest{Fingerprint: fingerprint})
}

func (g *Gate) AdmitDim(req AdmitRequest) (ok bool, reason string) {
	if !g.Breaker.Allow() {
		return false, "CIRCUIT_OPEN"
	}
	if g.Bloom.IsMalicious(req.Fingerprint) {
		return false, "BLOOM_BLOCK"
	}
	if !g.InstQPS.Allow() {
		return false, "RATE_LIMIT"
	}
	if !g.UserQPS.Allow(req.UserID) {
		return false, "USER_RATE_LIMIT"
	}
	if !g.IPQPS.Allow(req.IP) {
		return false, "IP_RATE_LIMIT"
	}
	if !g.DevQPS.Allow(req.DeviceID) {
		return false, "DEVICE_RATE_LIMIT"
	}
	return true, ""
}

// BlacklistSync periodically rebuilds bloom from an upstream source (risk mid-platform).
type BlacklistSync struct {
	Gate     *Gate
	Interval time.Duration
	Fetch    func() []string
}

func (s *BlacklistSync) Run(ctxDone <-chan struct{}) {
	if s.Interval <= 0 {
		s.Interval = 60 * time.Second
	}
	t := time.NewTicker(s.Interval)
	defer t.Stop()
	s.refresh()
	for {
		select {
		case <-ctxDone:
			return
		case <-t.C:
			s.refresh()
		}
	}
}

func (s *BlacklistSync) refresh() {
	if s.Fetch == nil {
		return
	}
	items := s.Fetch()
	f := bloom.NewWithEstimates(s.Gate.Policy.BloomExpectedN, s.Gate.Policy.BloomFPRate)
	for _, it := range items {
		f.AddString(it)
	}
	s.Gate.Bloom.Replace(f)
}
