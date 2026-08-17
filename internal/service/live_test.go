package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/redisx"
	"github.com/willson369/nft-mint-trading-platform/internal/service"
	"github.com/willson369/nft-mint-trading-platform/internal/ws"
)

func TestDanmakuBufferedAndPersisted(t *testing.T) {
	rdb, err := redisx.New("127.0.0.1:6379")
	if err != nil {
		t.Skip(err)
	}
	defer rdb.Close()

	broker := mq.NewMemoryBroker()
	defer broker.Close()
	hub := ws.NewHub()

	var mu sync.Mutex
	var persisted []service.DanmakuEvent

	svc := &service.LiveService{
		Redis:        rdb,
		Broker:       broker,
		Hub:          hub,
		TopicDanmaku: "live.danmaku",
		TopicBet:     "live.bet",
		PersistDanmaku: func(_ context.Context, d service.DanmakuEvent) error {
			mu.Lock()
			persisted = append(persisted, d)
			mu.Unlock()
			return nil
		},
	}
	if err := svc.StartConsumers(context.Background()); err != nil {
		t.Fatal(err)
	}

	err = svc.PushDanmaku(context.Background(), service.DanmakuEvent{
		RoomID: "r1", UserID: "u1", Content: "666",
	})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(persisted)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(persisted) < 1 || persisted[0].Content != "666" {
		b, _ := json.Marshal(persisted)
		t.Fatalf("persist miss: %s", b)
	}
}

func TestPlaceBetUpdatesOddsBoard(t *testing.T) {
	rdb, err := redisx.New("127.0.0.1:6379")
	if err != nil {
		t.Skip(err)
	}
	defer rdb.Close()
	broker := mq.NewMemoryBroker()
	defer broker.Close()
	svc := &service.LiveService{
		Redis: rdb, Broker: broker, Hub: ws.NewHub(),
		TopicDanmaku: "live.danmaku", TopicBet: "live.bet",
	}
	_ = svc.StartConsumers(context.Background())

	room := fmt.Sprintf("bet-room-%d", time.Now().UnixNano())
	err = svc.PlaceBet(context.Background(), service.BetEvent{
		RoomID: room, UserID: "u", Option: "A", Amount: 10, Odds: 1.9,
	})
	if err != nil {
		t.Fatal(err)
	}
	top, err := rdb.TopN(context.Background(), room, "odds", 5)
	if err != nil || len(top) == 0 || top[0].Member != "A" {
		t.Fatalf("odds board: %+v err=%v", top, err)
	}
}
