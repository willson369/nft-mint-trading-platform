package inventory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

var (
	ErrSoldOut       = errors.New("SOLD_OUT")
	ErrLimitExceeded = errors.New("LIMIT_EXCEEDED")
	ErrDuplicate     = errors.New("DUPLICATE")
	ErrInvalid       = errors.New("INVALID")
	ErrNoOrder       = errors.New("NO_ORDER")
)

// DeductResult is the outcome of an atomic Lua stock deduction.
type DeductResult struct {
	OK        bool
	Remaining int64
	Code      string
}

// StockService performs atomic inventory operations via Redis + Lua.
type StockService struct {
	rdb        redis.Cmdable
	deduct     *redis.Script
	compensate *redis.Script
}

var (
	luaOnce     sync.Once
	deductSrc   string
	compSrc     string
	luaLoadErr  error
)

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

func loadLuaSources() error {
	luaOnce.Do(func() {
		var err error
		deductSrc, err = readLua("deduct_inventory.lua")
		if err != nil {
			luaLoadErr = err
			return
		}
		compSrc, err = readLua("compensate_inventory.lua")
		if err != nil {
			luaLoadErr = err
		}
	})
	return luaLoadErr
}

// NewStockService creates a stock service bound to a Redis client.
func NewStockService(rdb redis.Cmdable) (*StockService, error) {
	if err := loadLuaSources(); err != nil {
		return nil, err
	}
	return &StockService{
		rdb:        rdb,
		deduct:     redis.NewScript(deductSrc),
		compensate: redis.NewScript(compSrc),
	}, nil
}

func stockKey(collectionID string) string {
	return "nft:stock:" + collectionID
}

func buyerKey(collectionID string) string {
	return "nft:buyers:" + collectionID
}

func orderKey(requestID string) string {
	return "nft:order:" + requestID
}

// SeedStock initializes remaining stock for a collection (overwrite).
func (s *StockService) SeedStock(ctx context.Context, collectionID string, qty int64) error {
	return s.rdb.Set(ctx, stockKey(collectionID), qty, 0).Err()
}

// Remaining returns current stock.
func (s *StockService) Remaining(ctx context.Context, collectionID string) (int64, error) {
	n, err := s.rdb.Get(ctx, stockKey(collectionID)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return n, err
}

// Deduct atomically validates eligibility and decrements stock.
func (s *StockService) Deduct(ctx context.Context, collectionID, userID, requestID string, qty, maxPerUser int64, orderTTLSec int) (*DeductResult, error) {
	res, err := s.deduct.Run(ctx, s.rdb,
		[]string{stockKey(collectionID), buyerKey(collectionID), orderKey(requestID)},
		userID, qty, maxPerUser, orderTTLSec,
	).Result()
	if err != nil {
		return nil, err
	}
	return parseLuaResult(res)
}

// Compensate restores stock after publish/chain failure (idempotent).
func (s *StockService) Compensate(ctx context.Context, collectionID, userID, requestID string, qty int64) (*DeductResult, error) {
	res, err := s.compensate.Run(ctx, s.rdb,
		[]string{stockKey(collectionID), buyerKey(collectionID), orderKey(requestID)},
		userID, qty,
	).Result()
	if err != nil {
		return nil, err
	}
	arr, ok := res.([]interface{})
	if !ok || len(arr) < 2 {
		return nil, fmt.Errorf("unexpected lua result: %#v", res)
	}
	codeNum, err := toInt64(arr[0])
	if err != nil {
		return nil, err
	}
	switch codeNum {
	case 1:
		rem, err := toInt64(arr[1])
		if err != nil {
			return nil, err
		}
		return &DeductResult{OK: true, Remaining: rem, Code: "COMPENSATED"}, nil
	case -2:
		return &DeductResult{OK: false, Code: ErrNoOrder.Error()}, ErrNoOrder
	default:
		return &DeductResult{OK: false, Code: ErrInvalid.Error()}, ErrInvalid
	}
}

func parseLuaResult(res interface{}) (*DeductResult, error) {
	arr, ok := res.([]interface{})
	if !ok || len(arr) < 2 {
		return nil, fmt.Errorf("unexpected lua result: %#v", res)
	}
	codeNum, err := toInt64(arr[0])
	if err != nil {
		return nil, err
	}
	switch codeNum {
	case 1:
		rem, err := toInt64(arr[1])
		if err != nil {
			return nil, err
		}
		return &DeductResult{OK: true, Remaining: rem, Code: "OK"}, nil
	case 0:
		return &DeductResult{OK: false, Code: ErrSoldOut.Error()}, ErrSoldOut
	case -1:
		return &DeductResult{OK: false, Code: ErrLimitExceeded.Error()}, ErrLimitExceeded
	case -2:
		return &DeductResult{OK: false, Code: ErrDuplicate.Error()}, ErrDuplicate
	default:
		return &DeductResult{OK: false, Code: ErrInvalid.Error()}, ErrInvalid
	}
}

func toInt64(v interface{}) (int64, error) {
	switch t := v.(type) {
	case int64:
		return t, nil
	case int:
		return int64(t), nil
	case string:
		return strconv.ParseInt(t, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}
