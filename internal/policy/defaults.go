package policy

import "time"

// IdealDefaults is the production-ready decision set for chain, risk, and ops.
// Values are intentional product defaults — change via config overlay, not ad-hoc code.
type IdealDefaults struct {
	Chain ChainPolicy
	Risk  RiskPolicy
	Ops   OpsPolicy
	SLO   SLOPolicy
}

type ChainPolicy struct {
	// MintMethod is the on-chain entrypoint (ERC-721 style).
	MintMethod string // safeMint(to, tokenId, tokenURI, orderId)
	// ConfirmEvent ownership proof.
	ConfirmEvent string // Transfer(from,to,tokenId) + receipt.status==1
	GasTipGwei   int64
	GasMaxFeeMul float64 // maxFee = baseFee * mul + tip
	MintRetries  int
	RetryBackoff time.Duration
	// SecondaryMarket: centralized match + periodic batch settle.
	SecondaryMode          string
	BatchSettleEvery       time.Duration
	BatchSettleMaxTrades   int
	RequireWalletBound      bool
	RequireKYC             bool
	TokenURITemplate       string // https://meta.example/{collection}/{tokenId}.json
}

type RiskPolicy struct {
	BloomExpectedN     uint
	BloomFPRate        float64
	InstanceQPS        int
	UserQPS            int
	IPQPS              int
	DeviceQPS          int
	CircuitErrorRate   float64 // trip when error ratio exceeds this in window
	CircuitWindow      time.Duration
	CircuitOpenFor     time.Duration
	DefaultMaxPerUser  int64
	BlacklistRefresh   time.Duration
	CaptchaFailBanHits int
}

type OpsPolicy struct {
	MQBacklogDepthAlert   int
	MQLagAlert            time.Duration
	ReconcileInterval     time.Duration
	OrderTTLSec           int
	MQWorkers             int
	MQCapacity            int
	FreezeOnReconcileMiss bool
}

type SLOPolicy struct {
	Availability       float64
	MaxErrorRate       float64
	PlaceP99           time.Duration
	DegradeMode        string // REJECT_SYNC — never unbounded sync queue
	TargetBloomBlockPct float64
}

func Ideal() IdealDefaults {
	return IdealDefaults{
		Chain: ChainPolicy{
			MintMethod:           "safeMint(address to, uint256 tokenId, string tokenURI, bytes32 orderId)",
			ConfirmEvent:         "Transfer(address indexed from, address indexed to, uint256 indexed tokenId) && receipt.status==1",
			GasTipGwei:           2,
			GasMaxFeeMul:         2.0,
			MintRetries:          3,
			RetryBackoff:         200 * time.Millisecond,
			SecondaryMode:        "centralized_match_batch_settle",
			BatchSettleEvery:     5 * time.Minute,
			BatchSettleMaxTrades: 500,
			RequireWalletBound:    true,
			RequireKYC:           true,
			TokenURITemplate:     "https://meta.nft.local/{collection}/{tokenId}.json",
		},
		Risk: RiskPolicy{
			BloomExpectedN:     2_000_000,
			BloomFPRate:        0.001,
			InstanceQPS:        8000,
			UserQPS:            5,
			IPQPS:              50,
			DeviceQPS:          10,
			CircuitErrorRate:   0.20,
			CircuitWindow:      10 * time.Second,
			CircuitOpenFor:     30 * time.Second,
			DefaultMaxPerUser:  1,
			BlacklistRefresh:   60 * time.Second,
			CaptchaFailBanHits: 3,
		},
		Ops: OpsPolicy{
			MQBacklogDepthAlert:   10_000,
			MQLagAlert:            5 * time.Second,
			ReconcileInterval:     30 * time.Second,
			OrderTTLSec:           3600,
			MQWorkers:             16,
			MQCapacity:            65536,
			FreezeOnReconcileMiss: true,
		},
		SLO: SLOPolicy{
			Availability:        0.9999,
			MaxErrorRate:        0.001,
			PlaceP99:            20 * time.Millisecond,
			DegradeMode:         "REJECT_SYNC",
			TargetBloomBlockPct: 0.95,
		},
	}
}
