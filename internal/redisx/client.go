package redisx

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Client wraps Redis advanced structures used by live interaction:
// ZSet leaderboards, BitMap check-in, HyperLogLog UV.
type Client struct {
	rdb redis.UniversalClient
}

func New(addr string) (*Client, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return &Client{rdb: rdb}, nil
}

func NewFromUniversal(rdb redis.UniversalClient) *Client {
	return &Client{rdb: rdb}
}

func (c *Client) Close() error {
	return c.rdb.Close()
}

func (c *Client) Raw() redis.UniversalClient {
	return c.rdb
}

// --- ZSet: power / odds leaderboard ---

func leaderboardKey(roomID, kind string) string {
	return fmt.Sprintf("lb:%s:%s", roomID, kind)
}

func (c *Client) UpdateScore(ctx context.Context, roomID, kind, member string, score float64) error {
	return c.rdb.ZAdd(ctx, leaderboardKey(roomID, kind), redis.Z{Score: score, Member: member}).Err()
}

func (c *Client) IncrScore(ctx context.Context, roomID, kind, member string, delta float64) (float64, error) {
	return c.rdb.ZIncrBy(ctx, leaderboardKey(roomID, kind), delta, member).Result()
}

type RankEntry struct {
	Member string  `json:"member"`
	Score  float64 `json:"score"`
	Rank   int64   `json:"rank"`
}

func (c *Client) TopN(ctx context.Context, roomID, kind string, n int64) ([]RankEntry, error) {
	zs, err := c.rdb.ZRevRangeWithScores(ctx, leaderboardKey(roomID, kind), 0, n-1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]RankEntry, 0, len(zs))
	for i, z := range zs {
		out = append(out, RankEntry{
			Member: fmt.Sprint(z.Member),
			Score:  z.Score,
			Rank:   int64(i + 1),
		})
	}
	return out, nil
}

// --- BitMap: daily check-in for tens of millions of users ---

func checkinKey(day string) string {
	return "checkin:" + day
}

func (c *Client) CheckIn(ctx context.Context, day string, userID uint64) (bool, error) {
	ok, err := c.rdb.SetBit(ctx, checkinKey(day), int64(userID), 1).Result()
	if err != nil {
		return false, err
	}
	// SETBIT returns previous bit value; 0 means first check-in today.
	return ok == 0, nil
}

func (c *Client) HasCheckedIn(ctx context.Context, day string, userID uint64) (bool, error) {
	bit, err := c.rdb.GetBit(ctx, checkinKey(day), int64(userID)).Result()
	return bit == 1, err
}

func (c *Client) CheckInCount(ctx context.Context, day string) (int64, error) {
	return c.rdb.BitCount(ctx, checkinKey(day), &redis.BitCount{Start: 0, End: -1}).Result()
}

// --- HyperLogLog: unique visitor (UV) ---

func uvKey(roomID, day string) string {
	return fmt.Sprintf("uv:%s:%s", roomID, day)
}

func (c *Client) TrackUV(ctx context.Context, roomID, day, visitorID string) error {
	return c.rdb.PFAdd(ctx, uvKey(roomID, day), visitorID).Err()
}

func (c *Client) UVCount(ctx context.Context, roomID, day string) (int64, error) {
	return c.rdb.PFCount(ctx, uvKey(roomID, day)).Result()
}

// --- Likes counter (string INCR, room scoped) ---

func likesKey(roomID string) string {
	return "likes:" + roomID
}

func (c *Client) IncrLikes(ctx context.Context, roomID string, n int64) (int64, error) {
	return c.rdb.IncrBy(ctx, likesKey(roomID), n).Result()
}

func (c *Client) GetLikes(ctx context.Context, roomID string) (int64, error) {
	v, err := c.rdb.Get(ctx, likesKey(roomID)).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}

// Snapshot helpers used by cluster failover consistency tests.
func (c *Client) DumpLeaderboardScores(ctx context.Context, roomID, kind string) (map[string]float64, error) {
	zs, err := c.rdb.ZRangeWithScores(ctx, leaderboardKey(roomID, kind), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	m := make(map[string]float64, len(zs))
	for _, z := range zs {
		m[fmt.Sprint(z.Member)] = z.Score
	}
	return m, nil
}
