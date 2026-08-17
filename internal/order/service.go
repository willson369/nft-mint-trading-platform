package order

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
)

const TopicMintOrder = "nft-mint-order"

type PlaceRequest struct {
	CollectionID string
	UserID       string
	RequestID    string
	Qty          int64
	MaxPerUser   int64
	Fingerprint  string
}

type PlaceResponse struct {
	Accepted  bool
	OrderID   string
	LatencyMs int64
	Reason    string
	Remaining int64
}

type PersistFunc func(ctx context.Context, orderID string, req PlaceRequest, remaining int64) error

// Service is the hot path: gate -> Redis Lua deduct -> MQ async persist.
type Service struct {
	Gate       *gateway.Gate
	Stock      *inventory.StockService
	Broker     *mq.Broker
	OrderTTL   int
	Persist    PersistFunc
	OnAccepted func(orderID string, req PlaceRequest)
}

func (s *Service) Place(ctx context.Context, req PlaceRequest) (*PlaceResponse, error) {
	start := time.Now()
	if req.RequestID == "" {
		req.RequestID = uuid.NewString()
	}
	if req.Qty < 1 {
		req.Qty = 1
	}
	if req.MaxPerUser < 1 {
		req.MaxPerUser = 1
	}

	if ok, reason := s.Gate.Admit(req.Fingerprint); !ok {
		return &PlaceResponse{Accepted: false, Reason: reason, LatencyMs: msSince(start)}, nil
	}

	res, err := s.Stock.Deduct(ctx, req.CollectionID, req.UserID, req.RequestID, req.Qty, req.MaxPerUser, s.OrderTTL)
	if err != nil {
		code := "ERROR"
		if res != nil {
			code = res.Code
		}
		return &PlaceResponse{Accepted: false, Reason: code, LatencyMs: msSince(start)}, nil
	}

	orderID := req.RequestID
	body, _ := json.Marshal(map[string]any{
		"orderId":      orderID,
		"collectionId": req.CollectionID,
		"userId":       req.UserID,
		"qty":          req.Qty,
		"remaining":    res.Remaining,
		"ts":           time.Now().UnixMilli(),
	})
	if err := s.Broker.Publish(mq.Message{Topic: TopicMintOrder, Key: orderID, Body: body}); err != nil {
		// Stock already deducted; production would compensate via reverse Lua / reconcile job.
		return &PlaceResponse{Accepted: false, Reason: "MQ_FULL", LatencyMs: msSince(start), Remaining: res.Remaining}, fmt.Errorf("publish: %w", err)
	}
	if s.OnAccepted != nil {
		s.OnAccepted(orderID, req)
	}
	return &PlaceResponse{
		Accepted:  true,
		OrderID:   orderID,
		Remaining: res.Remaining,
		LatencyMs: msSince(start),
	}, nil
}

// StartAsyncPersist wires MQ consumers to durable write (DB / chain enqueue).
func (s *Service) StartAsyncPersist(ctx context.Context, workers int) {
	persist := s.Persist
	if persist == nil {
		persist = func(context.Context, string, PlaceRequest, int64) error { return nil }
	}
	s.Broker.StartConsumers(ctx, workers, func(ctx context.Context, msg mq.Message) error {
		var payload struct {
			OrderID      string `json:"orderId"`
			CollectionID string `json:"collectionId"`
			UserID       string `json:"userId"`
			Qty          int64  `json:"qty"`
			Remaining    int64  `json:"remaining"`
		}
		if err := json.Unmarshal(msg.Body, &payload); err != nil {
			return err
		}
		return persist(ctx, payload.OrderID, PlaceRequest{
			CollectionID: payload.CollectionID,
			UserID:       payload.UserID,
			RequestID:    payload.OrderID,
			Qty:          payload.Qty,
		}, payload.Remaining)
	})
}

func msSince(t time.Time) int64 {
	return time.Since(t).Milliseconds()
}
