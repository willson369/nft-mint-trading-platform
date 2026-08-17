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
)

// DeductResult is the outcome of an atomic Lua stock deduction.
type DeductResult struct {
	OK        bool
	Remaining int64
	Code      string
}

// StockService performs atomic inventory operations via Redis + Lua.
type StockService struct {
	rdb    redis.Cmdable
	script *redis.Script
}

var (
	luaOnce    sync.Once
	luaSource  string
	luaLoadErr error
)

func loadLuaSource() (string, error) {
	luaOnce.Do(func() {
		candidates := []string{
			"lua/deduct_inventory.lua",
			filepath.Join("..", "..", "lua", "deduct_inventory.lua"),
		}
		if _, file, _, ok := runtime.Caller(0); ok {
			root := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
			candidates = append([]string{filepath.Join(root, "lua", "deduct_inventory.lua")}, candidates...)
		}
		for _, p := range candidates {
			b, err := os.ReadFile(p)
			if err == nil {
				luaSource = string(b)
				return
			}
		}
		luaLoadErr = fmt.Errorf("deduct_inventory.lua not found in %v", candidates)
	})
	return luaSource, luaLoadErr
}

// NewStockService creates a stock service bound to a Redis client.
func NewStockService(rdb redis.Cmdable) (*StockService, error) {
	src, err := loadLuaSource()
	if err != nil {
		return nil, err
	}
	return &StockService{rdb: rdb, script: redis.NewScript(src)}, nil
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
	return s.rdb.Get(ctx, stockKey(collectionID)).Int64()
}

// Deduct atomically validates eligibility and decrements stock.
func (s *StockService) Deduct(ctx context.Context, collectionID, userID, requestID string, qty, maxPerUser int64, orderTTLSec int) (*DeductResult, error) {
	res, err := s.script.Run(ctx, s.rdb,
		[]string{stockKey(collectionID), buyerKey(collectionID), orderKey(requestID)},
		userID, qty, maxPerUser, orderTTLSec,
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
