package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/redisx"
	"github.com/willson369/nft-mint-trading-platform/internal/ws"
)

type LiveService struct {
	Redis         *redisx.Client
	Broker        mq.Broker
	Hub           *ws.Hub
	TopicDanmaku  string
	TopicBet      string
	PersistDanmaku func(ctx context.Context, d DanmakuEvent) error
	PersistBet     func(ctx context.Context, b BetEvent) error
}

type DanmakuEvent struct {
	RoomID  string `json:"roomId"`
	UserID  string `json:"userId"`
	Content string `json:"content"`
	TS      int64  `json:"ts"`
}

type LikeEvent struct {
	RoomID string `json:"roomId"`
	UserID string `json:"userId"`
	Count  int64  `json:"count"`
	Total  int64  `json:"total"`
	TS     int64  `json:"ts"`
}

type BetEvent struct {
	RoomID string  `json:"roomId"`
	UserID string  `json:"userId"`
	Option string  `json:"option"`
	Amount float64 `json:"amount"`
	Odds   float64 `json:"odds"`
	TS     int64   `json:"ts"`
}

func (s *LiveService) StartConsumers(ctx context.Context) error {
	if s.PersistDanmaku == nil {
		s.PersistDanmaku = func(context.Context, DanmakuEvent) error { return nil }
	}
	if s.PersistBet == nil {
		s.PersistBet = func(context.Context, BetEvent) error { return nil }
	}
	if err := s.Broker.Subscribe(s.TopicDanmaku, func(ctx context.Context, msg mq.Message) error {
		var e DanmakuEvent
		if err := json.Unmarshal(msg.Payload, &e); err != nil {
			return err
		}
		return s.PersistDanmaku(ctx, e)
	}); err != nil {
		return err
	}
	return s.Broker.Subscribe(s.TopicBet, func(ctx context.Context, msg mq.Message) error {
		var e BetEvent
		if err := json.Unmarshal(msg.Payload, &e); err != nil {
			return err
		}
		return s.PersistBet(ctx, e)
	})
}

func (s *LiveService) PushDanmaku(ctx context.Context, e DanmakuEvent) error {
	if e.TS == 0 {
		e.TS = time.Now().UnixMilli()
	}
	if err := s.Broker.Publish(ctx, s.TopicDanmaku, e.RoomID, e); err != nil {
		return fmt.Errorf("kafka buffer danmaku: %w", err)
	}
	return s.Hub.Broadcast(e.RoomID, map[string]any{
		"type": "danmaku",
		"data": e,
	})
}

func (s *LiveService) PushLike(ctx context.Context, roomID, userID string, n int64) (*LikeEvent, error) {
	if n < 1 {
		n = 1
	}
	total, err := s.Redis.IncrLikes(ctx, roomID, n)
	if err != nil {
		return nil, err
	}
	e := &LikeEvent{RoomID: roomID, UserID: userID, Count: n, Total: total, TS: time.Now().UnixMilli()}
	_ = s.Hub.Broadcast(roomID, map[string]any{"type": "like", "data": e})
	return e, nil
}

func (s *LiveService) PlaceBet(ctx context.Context, e BetEvent) error {
	if e.TS == 0 {
		e.TS = time.Now().UnixMilli()
	}
	// Buffer write to protect DB; update live odds board in Redis.
	if err := s.Broker.Publish(ctx, s.TopicBet, e.RoomID+":"+e.UserID, e); err != nil {
		return err
	}
	_, err := s.Redis.IncrScore(ctx, e.RoomID, "odds", e.Option, e.Amount)
	if err != nil {
		return err
	}
	board, _ := s.Redis.TopN(ctx, e.RoomID, "odds", 20)
	_ = s.Hub.Broadcast(e.RoomID, map[string]any{"type": "odds_board", "data": board})
	return nil
}

func (s *LiveService) UpdatePower(ctx context.Context, roomID, player string, power float64) error {
	if err := s.Redis.UpdateScore(ctx, roomID, "power", player, power); err != nil {
		return err
	}
	board, err := s.Redis.TopN(ctx, roomID, "power", 50)
	if err != nil {
		return err
	}
	return s.Hub.Broadcast(roomID, map[string]any{"type": "power_board", "data": board})
}

func (s *LiveService) CheckIn(ctx context.Context, userID uint64) (map[string]any, error) {
	day := time.Now().UTC().Format("2006-01-02")
	first, err := s.Redis.CheckIn(ctx, day, userID)
	if err != nil {
		return nil, err
	}
	count, err := s.Redis.CheckInCount(ctx, day)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"day":       day,
		"userId":    userID,
		"firstToday": first,
		"total":     count,
	}, nil
}

func (s *LiveService) TrackUV(ctx context.Context, roomID, visitorID string) (int64, error) {
	day := time.Now().UTC().Format("2006-01-02")
	if err := s.Redis.TrackUV(ctx, roomID, day, visitorID); err != nil {
		return 0, err
	}
	return s.Redis.UVCount(ctx, roomID, day)
}
