package chain

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

var (
	ErrReceiptFailed = errors.New("receipt status failed")
	ErrMintExhausted = errors.New("mint retries exhausted")
)

// MintRequest maps 1:1 to safeMint(to, tokenId, tokenURI, orderId).
type MintRequest struct {
	OrderID      string
	CollectionID string
	TokenID      string
	ToAddress    string
	TokenURI     string
}

// Receipt is the ideal ownership proof payload.
type Receipt struct {
	TxHash      string
	Status      uint64 // 1 = success
	BlockNumber uint64
	TokenID     string
	ToAddress   string
	Event       string // Transfer(...)
}

// TransferRequest maps to safeTransferFrom(from, to, tokenId) for batch settle.
type TransferRequest struct {
	TradeID   string
	TokenID   string
	From      string
	ToAddress string
}

// Client abstracts the on-chain NFT contract.
type Client interface {
	SafeMint(ctx context.Context, req MintRequest) (Receipt, error)
	SafeTransferFrom(ctx context.Context, req TransferRequest) (Receipt, error)
}

// Simulator is a deterministic in-process chain for tests and local runs.
type Simulator struct {
	failTimes atomic.Int64 // next N calls fail (receipt status 0 / transport)
	mu        sync.Mutex
	mints     map[string]Receipt // orderId -> receipt (idempotent)
	xfers     map[string]Receipt // tradeId -> receipt
	seq       atomic.Uint64
	tipGwei   int64
	maxFeeMul float64
}

func NewSimulator(p policy.ChainPolicy) *Simulator {
	return &Simulator{
		mints:     make(map[string]Receipt),
		xfers:     make(map[string]Receipt),
		tipGwei:   p.GasTipGwei,
		maxFeeMul: p.GasMaxFeeMul,
	}
}

func (s *Simulator) InjectFailures(n int64) { s.failTimes.Store(n) }

func (s *Simulator) SafeMint(ctx context.Context, req MintRequest) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	if req.ToAddress == "" || req.TokenID == "" || req.OrderID == "" {
		return Receipt{}, fmt.Errorf("invalid mint request")
	}

	s.mu.Lock()
	if prev, ok := s.mints[req.OrderID]; ok {
		s.mu.Unlock()
		return prev, nil
	}
	s.mu.Unlock()

	if s.failTimes.Add(-1) >= 0 {
		return Receipt{Status: 0, Event: "Transfer"}, ErrReceiptFailed
	}

	h := sha256.Sum256([]byte(req.OrderID + ":" + req.TokenID + ":" + req.ToAddress))
	tx := "0x" + hex.EncodeToString(h[:])
	rcpt := Receipt{
		TxHash:      tx,
		Status:      1,
		BlockNumber: s.seq.Add(1),
		TokenID:     req.TokenID,
		ToAddress:   req.ToAddress,
		Event:       fmt.Sprintf("Transfer(0x0,%s,%s)", req.ToAddress, req.TokenID),
	}
	s.mu.Lock()
	s.mints[req.OrderID] = rcpt
	s.mu.Unlock()
	return rcpt, nil
}

func (s *Simulator) SafeTransferFrom(ctx context.Context, req TransferRequest) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	if req.TokenID == "" || req.ToAddress == "" || req.TradeID == "" {
		return Receipt{}, fmt.Errorf("invalid transfer request")
	}
	s.mu.Lock()
	if prev, ok := s.xfers[req.TradeID]; ok {
		s.mu.Unlock()
		return prev, nil
	}
	s.mu.Unlock()

	if s.failTimes.Add(-1) >= 0 {
		return Receipt{Status: 0, Event: "Transfer"}, ErrReceiptFailed
	}
	h := sha256.Sum256([]byte(req.TradeID + ":" + req.TokenID + ":" + req.ToAddress))
	rcpt := Receipt{
		TxHash:      "0x" + hex.EncodeToString(h[:]),
		Status:      1,
		BlockNumber: s.seq.Add(1),
		TokenID:     req.TokenID,
		ToAddress:   req.ToAddress,
		Event:       fmt.Sprintf("Transfer(%s,%s,%s)", req.From, req.ToAddress, req.TokenID),
	}
	s.mu.Lock()
	s.xfers[req.TradeID] = rcpt
	s.mu.Unlock()
	return rcpt, nil
}

// Minter retries SafeMint per Ideal chain policy and validates receipt.
type Minter struct {
	Client  Client
	Policy  policy.ChainPolicy
	URIFor  func(collectionID, tokenID string) string
}

func NewMinter(c Client, p policy.ChainPolicy) *Minter {
	return &Minter{
		Client: c,
		Policy: p,
		URIFor: func(collectionID, tokenID string) string {
			u := p.TokenURITemplate
			u = strings.ReplaceAll(u, "{collection}", collectionID)
			u = strings.ReplaceAll(u, "{tokenId}", tokenID)
			return u
		},
	}
}

func (m *Minter) MintWithRetry(ctx context.Context, req MintRequest) (Receipt, error) {
	if req.TokenURI == "" {
		req.TokenURI = m.URIFor(req.CollectionID, req.TokenID)
	}
	var last error
	backoff := m.Policy.RetryBackoff
	if backoff <= 0 {
		backoff = 200 * time.Millisecond
	}
	retries := m.Policy.MintRetries
	if retries < 1 {
		retries = 1
	}
	for i := 0; i < retries; i++ {
		rcpt, err := m.Client.SafeMint(ctx, req)
		if err == nil && rcpt.Status == 1 && rcpt.TxHash != "" {
			return rcpt, nil
		}
		if err == nil {
			err = ErrReceiptFailed
		}
		last = err
		select {
		case <-ctx.Done():
			return Receipt{}, ctx.Err()
		case <-time.After(backoff << i):
		}
	}
	return Receipt{}, fmt.Errorf("%w: %v", ErrMintExhausted, last)
}

func (m *Minter) TransferWithRetry(ctx context.Context, req TransferRequest) (Receipt, error) {
	var last error
	backoff := m.Policy.RetryBackoff
	if backoff <= 0 {
		backoff = 200 * time.Millisecond
	}
	retries := m.Policy.MintRetries
	if retries < 1 {
		retries = 1
	}
	for i := 0; i < retries; i++ {
		rcpt, err := m.Client.SafeTransferFrom(ctx, req)
		if err == nil && rcpt.Status == 1 && rcpt.TxHash != "" {
			return rcpt, nil
		}
		if err == nil {
			err = ErrReceiptFailed
		}
		last = err
		select {
		case <-ctx.Done():
			return Receipt{}, ctx.Err()
		case <-time.After(backoff << i):
		}
	}
	return Receipt{}, fmt.Errorf("%w: %v", ErrMintExhausted, last)
}
