package lock

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// RedisLock is a Redis SET NX PX distributed lock used on secondary-market
// unique-asset transfers to prevent double-spend across instances.
type RedisLock struct {
	rdb    redis.Cmdable
	lock   *redis.Script
	unlock *redis.Script
}

func New(rdb redis.Cmdable) (*RedisLock, error) {
	lockSrc, err := readLua("lock.lua")
	if err != nil {
		return nil, err
	}
	unlockSrc, err := readLua("unlock.lua")
	if err != nil {
		return nil, err
	}
	return &RedisLock{
		rdb:    rdb,
		lock:   redis.NewScript(lockSrc),
		unlock: redis.NewScript(unlockSrc),
	}, nil
}

func (l *RedisLock) Acquire(ctx context.Context, resource string, ttl time.Duration) (token string, ok bool, err error) {
	if ttl <= 0 {
		ttl = 3 * time.Second
	}
	token = uuid.NewString()
	res, err := l.lock.Run(ctx, l.rdb, []string{key(resource)}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return "", false, err
	}
	return token, res == 1, nil
}

func (l *RedisLock) Release(ctx context.Context, resource, token string) error {
	_, err := l.unlock.Run(ctx, l.rdb, []string{key(resource)}, token).Result()
	return err
}

func key(resource string) string { return "nft:lock:" + resource }

func repoRoot() string {
	if _, file, _, ok := runtime.Caller(0); ok {
		return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	}
	return "."
}

func readLua(name string) (string, error) {
	candidates := []string{
		filepath.Join(repoRoot(), "lua", name),
		filepath.Join("lua", name),
		filepath.Join("..", "..", "lua", name),
	}
	var last error
	for _, p := range candidates {
		b, err := os.ReadFile(p)
		if err == nil {
			return string(b), nil
		}
		last = err
	}
	return "", fmt.Errorf("%s not found: %w", name, last)
}
