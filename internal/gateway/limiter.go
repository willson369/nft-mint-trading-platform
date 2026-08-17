package gateway

import (
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// RateLimiter is a simple token-bucket QPS limiter for betting endpoints.
type RateLimiter struct {
	tokens   chan struct{}
	interval time.Duration
	stop     chan struct{}
}

func NewRateLimiter(qps int) *RateLimiter {
	if qps < 1 {
		qps = 1
	}
	rl := &RateLimiter{
		tokens:   make(chan struct{}, qps),
		interval: time.Second / time.Duration(qps),
		stop:     make(chan struct{}),
	}
	for i := 0; i < qps; i++ {
		rl.tokens <- struct{}{}
	}
	go rl.refill()
	return rl
}

func (rl *RateLimiter) refill() {
	t := time.NewTicker(rl.interval)
	defer t.Stop()
	for {
		select {
		case <-rl.stop:
			return
		case <-t.C:
			select {
			case rl.tokens <- struct{}{}:
			default:
			}
		}
	}
}

func (rl *RateLimiter) Allow() bool {
	select {
	case <-rl.tokens:
		return true
	default:
		return false
	}
}

func (rl *RateLimiter) Close() { close(rl.stop) }

// CircuitBreaker opens after consecutive failures and returns fallback responses.
type CircuitBreaker struct {
	mu              sync.Mutex
	failures        int
	threshold       int
	openUntil       time.Time
	openDuration    time.Duration
	state           atomic.Int32 // 0=closed, 1=open, 2=half-open
	fallbackHandler http.HandlerFunc
}

func NewCircuitBreaker(threshold int, openFor time.Duration, fallback http.HandlerFunc) *CircuitBreaker {
	cb := &CircuitBreaker{
		threshold:       threshold,
		openDuration:    openFor,
		fallbackHandler: fallback,
	}
	return cb
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if time.Now().Before(cb.openUntil) {
		cb.state.Store(1)
		return false
	}
	if cb.state.Load() == 1 {
		cb.state.Store(2) // half-open probe
	}
	return true
}

func (cb *CircuitBreaker) Success() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures = 0
	cb.state.Store(0)
}

func (cb *CircuitBreaker) Failure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.failures++
	if cb.failures >= cb.threshold {
		cb.openUntil = time.Now().Add(cb.openDuration)
		cb.state.Store(1)
		cb.failures = 0
	}
}

func (cb *CircuitBreaker) State() string {
	switch cb.state.Load() {
	case 1:
		return "open"
	case 2:
		return "half-open"
	default:
		return "closed"
	}
}

// Middleware applies QPS limiting then circuit breaking around the next handler.
func Middleware(rl *RateLimiter, cb *CircuitBreaker) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !rl.Allow() {
				cb.Failure()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-RateLimit", "exceeded")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"qps_limit","message":"竞猜接口限流中"}`))
				return
			}
			if !cb.Allow() {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Circuit", "open")
				if cb.fallbackHandler != nil {
					cb.fallbackHandler(w, r)
					return
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"circuit_open","odds":[],"fallback":true}`))
				return
			}
			rw := &statusRecorder{ResponseWriter: w, code: 200}
			next.ServeHTTP(rw, r)
			if rw.code >= 500 {
				cb.Failure()
			} else {
				cb.Success()
			}
		})
	}
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

// StaticOddsFallback returns canned odds when the circuit is open.
func StaticOddsFallback(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"fallback":true,"odds":[{"option":"A","odds":1.85},{"option":"B","odds":1.95}],"message":"熔断降级静态赔率"}`))
}
