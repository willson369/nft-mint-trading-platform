package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/willson369/nft-mint-trading-platform/internal/catalog"
	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

const TopicMintOrder = "nft-mint-order"

type PlaceRequest struct {
	CollectionID string `json:"collectionId"`
	UserID       string `json:"userId"`
	RequestID    string `json:"requestId"`
	Qty          int64  `json:"qty"`
	MaxPerUser   int64  `json:"maxPerUser"`
	Fingerprint  string `json:"fingerprint"`
	IP           string `json:"ip"`
	DeviceID     string `json:"deviceId"`
}

type PlaceResponse struct {
	Accepted  bool   `json:"accepted"`
	OrderID   string `json:"orderId,omitempty"`
	LatencyMs int64  `json:"latencyMs"`
	Reason    string `json:"reason,omitempty"`
	Remaining int64  `json:"remaining"`
}

// Service is the ideal hot path: catalog window → identity → gate → Lua deduct → MQ.
type Service struct {
	Policy   policy.IdealDefaults
	Gate     *gateway.Gate
	Stock    *inventory.StockService
	Broker   *mq.Broker
	Identity *identity.Directory
	Registry *mint.Registry
	Catalog  *catalog.Store
	Minter   *chain.Minter
	OrderTTL int
}

func NewService(p policy.IdealDefaults, gate *gateway.Gate, stock *inventory.StockService, broker *mq.Broker, id *identity.Directory, reg *mint.Registry, minter *chain.Minter) *Service {
	ttl := p.Ops.OrderTTLSec
	if ttl <= 0 {
		ttl = 3600
	}
	return &Service{
		Policy: p, Gate: gate, Stock: stock, Broker: broker,
		Identity: id, Registry: reg, Minter: minter, OrderTTL: ttl,
	}
}

func (s *Service) Place(ctx context.Context, req PlaceRequest) (*PlaceResponse, error) {
	start := time.Now()
	if req.RequestID == "" {
		req.RequestID = uuid.NewString()
	}
	if req.Qty < 1 {
		req.Qty = 1
	}

	if s.Catalog != nil {
		col, ok := s.Catalog.Get(req.CollectionID)
		if !ok {
			return &PlaceResponse{Accepted: false, Reason: "COLLECTION_NOT_FOUND", LatencyMs: msSince(start)}, nil
		}
		if st := s.Catalog.SaleStatus(req.CollectionID, time.Now()); st != "ON_SALE" {
			return &PlaceResponse{Accepted: false, Reason: st, LatencyMs: msSince(start)}, nil
		}
		if req.MaxPerUser < 1 {
			req.MaxPerUser = col.MaxPerUser
		}
	}
	if req.MaxPerUser < 1 {
		req.MaxPerUser = s.Policy.Risk.DefaultMaxPerUser
	}
	if req.MaxPerUser < 1 {
		req.MaxPerUser = 1
	}

	if s.Registry != nil && s.Registry.IsFrozen(req.CollectionID) {
		return &PlaceResponse{Accepted: false, Reason: "COLLECTION_FROZEN", LatencyMs: msSince(start)}, nil
	}

	if s.Identity != nil {
		if _, err := s.Identity.AssertEligible(req.UserID, s.Policy.Chain.RequireWalletBound, s.Policy.Chain.RequireKYC); err != nil {
			return &PlaceResponse{Accepted: false, Reason: err.Error(), LatencyMs: msSince(start)}, nil
		}
	}

	ok, reason := s.Gate.AdmitDim(gateway.AdmitRequest{
		Fingerprint: req.Fingerprint,
		UserID:      req.UserID,
		IP:          req.IP,
		DeviceID:    req.DeviceID,
	})
	if !ok {
		s.Gate.Breaker.Observe(false)
		return &PlaceResponse{Accepted: false, Reason: reason, LatencyMs: msSince(start)}, nil
	}

	res, err := s.Stock.Deduct(ctx, req.CollectionID, req.UserID, req.RequestID, req.Qty, req.MaxPerUser, s.OrderTTL)
	if err != nil {
		code := "ERROR"
		if res != nil {
			code = res.Code
		}
		s.Gate.Breaker.Observe(false)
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
		_, _ = s.Stock.Compensate(ctx, req.CollectionID, req.UserID, orderID, req.Qty)
		s.Gate.Breaker.Observe(false)
		return &PlaceResponse{Accepted: false, Reason: "MQ_FULL", LatencyMs: msSince(start)}, fmt.Errorf("publish: %w", err)
	}
	if s.Catalog != nil {
		s.Catalog.AddAccepted(req.CollectionID, req.Qty)
	}
	s.Gate.Breaker.Observe(true)
	return &PlaceResponse{
		Accepted:  true,
		OrderID:   orderID,
		Remaining: res.Remaining,
		LatencyMs: msSince(start),
	}, nil
}

// StartAsyncPersist: off-chain mint ledger → on-chain safeMint with retry → compensate on exhaust.
func (s *Service) StartAsyncPersist(ctx context.Context, workers int) {
	s.Broker.StartConsumers(ctx, workers, s.handleMintMessage)
}

func (s *Service) handleMintMessage(ctx context.Context, msg mq.Message) error {
	var payload struct {
		OrderID      string `json:"orderId"`
		CollectionID string `json:"collectionId"`
		UserID       string `json:"userId"`
		Qty          int64  `json:"qty"`
	}
	if err := json.Unmarshal(msg.Body, &payload); err != nil {
		return err
	}
	if payload.Qty < 1 {
		payload.Qty = 1
	}

	wallet := ""
	if s.Identity != nil {
		if p, ok := s.Identity.Get(payload.UserID); ok {
			wallet = p.WalletAddress
		}
	}

	asset, err := s.Registry.ConfirmMint(ctx, payload.OrderID, payload.CollectionID, payload.UserID, wallet)
	if err != nil {
		return err
	}
	if asset.TxHash != "" {
		return nil
	}
	if s.Minter == nil {
		return nil
	}

	rcpt, err := s.Minter.MintWithRetry(ctx, chain.MintRequest{
		OrderID:      payload.OrderID,
		CollectionID: payload.CollectionID,
		TokenID:      asset.TokenID,
		ToAddress:    wallet,
	})
	if err != nil {
		if errors.Is(err, chain.ErrMintExhausted) {
			if _, cErr := s.Stock.Compensate(ctx, payload.CollectionID, payload.UserID, payload.OrderID, payload.Qty); cErr == nil && s.Catalog != nil {
				s.Catalog.AddAccepted(payload.CollectionID, -payload.Qty)
			}
		}
		return err
	}
	return s.Registry.AttachTxHash(payload.OrderID, rcpt.TxHash)
}

func msSince(t time.Time) int64 {
	return time.Since(t).Milliseconds()
}
