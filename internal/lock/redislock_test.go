package lock_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/lock"
)

func TestRedisLock_Exclusive(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	l, err := lock.New(rdb)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tok, ok, err := l.Acquire(ctx, "token-1", time.Second)
	if err != nil || !ok {
		t.Fatalf("first acquire: ok=%v err=%v", ok, err)
	}
	_, ok, err = l.Acquire(ctx, "token-1", time.Second)
	if err != nil || ok {
		t.Fatalf("second acquire should fail: ok=%v err=%v", ok, err)
	}
	if err := l.Release(ctx, "token-1", tok); err != nil {
		t.Fatal(err)
	}
	_, ok, err = l.Acquire(ctx, "token-1", time.Second)
	if err != nil || !ok {
		t.Fatalf("after release: ok=%v err=%v", ok, err)
	}
}
