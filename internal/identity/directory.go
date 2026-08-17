package identity

import (
	"errors"
	"sync"
)

var (
	ErrWalletNotBound = errors.New("WALLET_NOT_BOUND")
	ErrKYCRequired   = errors.New("KYC_REQUIRED")
)

// Profile is the ideal pre-order identity gate.
type Profile struct {
	UserID        string
	WalletAddress string
	KYCPassed     bool
}

// Directory stores user wallet + KYC state (ideal: required before place).
type Directory struct {
	mu   sync.RWMutex
	byID map[string]Profile
}

func NewDirectory() *Directory {
	return &Directory{byID: make(map[string]Profile)}
}

func (d *Directory) Upsert(p Profile) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byID[p.UserID] = p
}

func (d *Directory) Get(userID string) (Profile, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	p, ok := d.byID[userID]
	return p, ok
}

// AssertEligible enforces Ideal chain policy: wallet bound + KYC.
func (d *Directory) AssertEligible(userID string, requireWallet, requireKYC bool) (Profile, error) {
	p, ok := d.Get(userID)
	if !ok {
		if requireWallet {
			return Profile{}, ErrWalletNotBound
		}
		return Profile{UserID: userID}, nil
	}
	if requireWallet && p.WalletAddress == "" {
		return Profile{}, ErrWalletNotBound
	}
	if requireKYC && !p.KYCPassed {
		return Profile{}, ErrKYCRequired
	}
	return p, nil
}
