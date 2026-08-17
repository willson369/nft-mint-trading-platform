package identity

import (
	"errors"
	"sync"
)

var (
	ErrWalletNotBound = errors.New("WALLET_NOT_BOUND")
	ErrKYCRequired    = errors.New("KYC_REQUIRED")
)

// Profile is the ideal pre-order identity gate.
type Profile struct {
	UserID        string `json:"userId"`
	WalletAddress string `json:"walletAddress"`
	KYCPassed     bool   `json:"kycPassed"`
}

// Directory stores user wallet + KYC state (ideal: required before place).
type Directory struct {
	mu          sync.RWMutex
	byID        map[string]Profile
	captchaFail map[string]int
}

func NewDirectory() *Directory {
	return &Directory{byID: make(map[string]Profile), captchaFail: make(map[string]int)}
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

// RecordCaptchaFail increments fail count; returns true when fingerprint should be bloom-banned.
func (d *Directory) RecordCaptchaFail(fingerprint string, banHits int) (int, bool) {
	if fingerprint == "" {
		return 0, false
	}
	if banHits < 1 {
		banHits = 3
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.captchaFail[fingerprint]++
	n := d.captchaFail[fingerprint]
	return n, n >= banHits
}
