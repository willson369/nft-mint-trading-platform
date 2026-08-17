package gateway_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
)

func TestRateLimiterBlocksOverQPS(t *testing.T) {
	rl := gateway.NewRateLimiter(5)
	defer rl.Close()
	allowed := 0
	for i := 0; i < 20; i++ {
		if rl.Allow() {
			allowed++
		}
	}
	if allowed < 5 || allowed > 6 {
		t.Fatalf("expected ~5 tokens initially, got %d", allowed)
	}
}

func TestCircuitOpensAndServesFallback(t *testing.T) {
	cb := gateway.NewCircuitBreaker(3, 200*time.Millisecond, gateway.StaticOddsFallback)
	rl := gateway.NewRateLimiter(1000)
	defer rl.Close()

	failing := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"db_down"}`))
	})
	h := gateway.Middleware(rl, cb)(failing)

	for i := 0; i < 3; i++ {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/bets", nil))
		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 before open, got %d", rr.Code)
		}
	}

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/bets", nil))
	if rr.Header().Get("X-Circuit") != "open" {
		t.Fatalf("expected circuit open header, body=%s state=%s", rr.Body.String(), cb.State())
	}
	body, _ := io.ReadAll(rr.Body)
	if !contains(string(body), `"fallback":true`) {
		t.Fatalf("expected static fallback odds, got %s", body)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
