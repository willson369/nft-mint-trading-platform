package market

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/lock"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

type Listing struct {
	ID        string    `json:"id"`
	OrderID   string    `json:"orderId"`
	TokenID   string    `json:"tokenId"`
	SellerID  string    `json:"sellerId"`
	PriceWei  string    `json:"priceWei"`
	CreatedAt time.Time `json:"createdAt"`
}

type Trade struct {
	ID        string    `json:"id"`
	ListingID string    `json:"listingId"`
	OrderID   string    `json:"orderId"`
	BuyerID   string    `json:"buyerId"`
	SellerID  string    `json:"sellerId"`
	PriceWei  string    `json:"priceWei"`
	CreatedAt time.Time `json:"createdAt"`
}

type Service struct {
	Policy   policy.IdealDefaults
	Reg      *mint.Registry
	Identity *identity.Directory
	Gate     *gateway.Gate
	Lock     *lock.RedisLock
	mu       sync.Mutex
	open     map[string]Listing // listingID
	byOrder  map[string]string  // orderID -> listingID
	trades   []Trade
}

func NewService(p policy.IdealDefaults, reg *mint.Registry, id *identity.Directory, gate *gateway.Gate, lk *lock.RedisLock) *Service {
	return &Service{
		Policy:   p,
		Reg:      reg,
		Identity: id,
		Gate:     gate,
		Lock:     lk,
		open:     make(map[string]Listing),
		byOrder:  make(map[string]string),
	}
}

func (s *Service) ListAsset(sellerID, orderID, priceWei string) (Listing, error) {
	a, ok := s.Reg.GetByOrder(orderID)
	if !ok {
		return Listing{}, fmt.Errorf("ASSET_NOT_FOUND")
	}
	if a.OwnerID != sellerID {
		return Listing{}, fmt.Errorf("NOT_OWNER")
	}
	if a.TxHash == "" {
		return Listing{}, fmt.Errorf("NOT_CHAIN_CONFIRMED")
	}
	if priceWei == "" {
		return Listing{}, fmt.Errorf("INVALID_PRICE")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, listed := s.byOrder[orderID]; listed {
		return Listing{}, fmt.Errorf("ALREADY_LISTED")
	}
	l := Listing{
		ID:        uuid.NewString(),
		OrderID:   orderID,
		TokenID:   a.TokenID,
		SellerID:  sellerID,
		PriceWei:  priceWei,
		CreatedAt: time.Now().UTC(),
	}
	s.open[l.ID] = l
	s.byOrder[orderID] = l.ID
	return l, nil
}

func (s *Service) Cancel(sellerID, listingID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.open[listingID]
	if !ok {
		return fmt.Errorf("LISTING_NOT_FOUND")
	}
	if l.SellerID != sellerID {
		return fmt.Errorf("NOT_OWNER")
	}
	delete(s.open, listingID)
	delete(s.byOrder, l.OrderID)
	return nil
}

type BuyRequest struct {
	ListingID   string
	BuyerID     string
	Fingerprint string
	IP          string
	DeviceID    string
}

func (s *Service) Buy(ctx context.Context, req BuyRequest) (Trade, error) {
	buyer, err := s.Identity.AssertEligible(req.BuyerID, s.Policy.Chain.RequireWalletBound, s.Policy.Chain.RequireKYC)
	if err != nil {
		return Trade{}, err
	}
	if ok, reason := s.Gate.AdmitDim(gateway.AdmitRequest{
		Fingerprint: req.Fingerprint, UserID: req.BuyerID, IP: req.IP, DeviceID: req.DeviceID,
	}); !ok {
		return Trade{}, fmt.Errorf("%s", reason)
	}

	s.mu.Lock()
	l, ok := s.open[req.ListingID]
	s.mu.Unlock()
	if !ok {
		return Trade{}, fmt.Errorf("LISTING_NOT_FOUND")
	}
	if l.SellerID == req.BuyerID {
		return Trade{}, fmt.Errorf("SELF_TRADE")
	}

	token, locked, err := s.Lock.Acquire(ctx, "asset:"+l.OrderID, 3*time.Second)
	if err != nil {
		return Trade{}, err
	}
	if !locked {
		return Trade{}, fmt.Errorf("LOCK_BUSY")
	}
	defer func() { _ = s.Lock.Release(ctx, "asset:"+l.OrderID, token) }()

	s.mu.Lock()
	l, ok = s.open[req.ListingID]
	if !ok {
		s.mu.Unlock()
		return Trade{}, fmt.Errorf("LISTING_NOT_FOUND")
	}
	delete(s.open, req.ListingID)
	delete(s.byOrder, l.OrderID)
	s.mu.Unlock()

	tradeID := uuid.NewString()
	if err := s.Reg.Transfer(l.OrderID, l.SellerID, req.BuyerID, buyer.WalletAddress, tradeID); err != nil {
		s.mu.Lock()
		s.open[l.ID] = l
		s.byOrder[l.OrderID] = l.ID
		s.mu.Unlock()
		return Trade{}, err
	}
	tr := Trade{
		ID:        tradeID,
		ListingID: l.ID,
		OrderID:   l.OrderID,
		BuyerID:   req.BuyerID,
		SellerID:  l.SellerID,
		PriceWei:  l.PriceWei,
		CreatedAt: time.Now().UTC(),
	}
	s.mu.Lock()
	s.trades = append(s.trades, tr)
	s.mu.Unlock()
	return tr, nil
}

func (s *Service) OpenListings() []Listing {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Listing, 0, len(s.open))
	for _, l := range s.open {
		out = append(out, l)
	}
	return out
}

func (s *Service) Trades() []Trade {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := append([]Trade(nil), s.trades...)
	return out
}
