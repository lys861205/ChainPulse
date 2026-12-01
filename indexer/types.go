package indexer

import (
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// FactorySpec describes a factory contract event that deploys new child contracts
// to be dynamically added to the indexer's watched address set.
type FactorySpec struct {
	FactoryAddress common.Address
	EventName      string
	ChildField     string // decoded argument name holding the new child contract address
}

// Config configures the blockchain data indexer pipeline.
type Config struct {
	RPCURLs           []string
	StartBlock        uint64
	BatchSize         uint64
	Confirmations     uint64
	UseFinalized      bool
	PollInterval      time.Duration
	RateLimitRPS      float64
	RateLimitBurst    int
	RPCTimeout        time.Duration
	MaxRetries        int
	BaseBackoff       time.Duration
	MaxBackoff        time.Duration
	LagAlertThreshold uint64
	Addresses         []common.Address
	FactoryContracts  []FactorySpec
	AlertHook         func(lagBlocks uint64, msg string)
}

// DefaultConfig returns a production-ready default configuration.
func DefaultConfig() Config {
	return Config{
		BatchSize:         1000,
		Confirmations:     6,
		PollInterval:      2 * time.Second,
		RateLimitRPS:      20,
		RateLimitBurst:    40,
		RPCTimeout:        10 * time.Second,
		MaxRetries:        4,
		BaseBackoff:       200 * time.Millisecond,
		MaxBackoff:        5 * time.Second,
		LagAlertThreshold: 20,
	}
}

// BlockRecord stores canonical block metadata used for parentHash reorg detection.
type BlockRecord struct {
	Number     uint64
	Hash       common.Hash
	ParentHash common.Hash
	Timestamp  uint64
	Finalized  bool
}

// DecodedEvent represents an ABI-decoded Ethereum event log.
type DecodedEvent struct {
	EventName       string
	ContractAddress common.Address
	Args            map[string]any
	FromAddress     string
	ToAddress       string
	TokenAddress    string
	Amount          *big.Int
	Raw             types.Log
	BlockTimestamp  uint64
}

// RawEventRecord represents a persisted event row in SQLite.
type RawEventRecord struct {
	ID              int64          `json:"id"`
	BlockNumber     uint64         `json:"block_number"`
	BlockHash       string         `json:"block_hash"`
	TxHash          string         `json:"tx_hash"`
	LogIndex        uint           `json:"log_index"`
	ContractAddress string         `json:"contract_address"`
	EventName       string         `json:"event_name"`
	Topic0          string         `json:"topic0"`
	TopicsJSON      string         `json:"topics_json"`
	DataHex         string         `json:"data_hex"`
	DecodedJSON     string         `json:"decoded_json"`
	FromAddress     string         `json:"from_address,omitempty"`
	ToAddress       string         `json:"to_address,omitempty"`
	Amount          string         `json:"amount,omitempty"` // NUMERIC(78,0) stored as base-10 string
	Removed         bool           `json:"removed"`
	Confirmed       bool           `json:"confirmed"`
	BlockTimestamp  uint64         `json:"block_timestamp"`
	CreatedAt       int64          `json:"created_at"`
}

// DecodeErrorRecord logs malformed or unrecognized logs without halting the pipeline.
type DecodeErrorRecord struct {
	ID              int64  `json:"id"`
	BlockNumber     uint64 `json:"block_number"`
	TxHash          string `json:"tx_hash"`
	LogIndex        uint   `json:"log_index"`
	ContractAddress string `json:"contract_address"`
	Topic0          string `json:"topic0"`
	ErrorMsg        string `json:"error_msg"`
	RawJSON         string `json:"raw_json"`
	CreatedAt       int64  `json:"created_at"`
}

// Checkpoint tracks the last cleanly committed block number and hash.
type Checkpoint struct {
	ChainID       string `json:"chain_id"`
	LastBlock     uint64 `json:"last_block"`
	LastBlockHash string `json:"last_block_hash"`
	Initialized   bool   `json:"initialized"`
	UpdatedAt     int64  `json:"updated_at"`
}

// BalanceRecord represents derived per-account, per-token balance and totals.
type BalanceRecord struct {
	Account        string `json:"account"`
	Token          string `json:"token"`
	Balance        string `json:"balance"`         // NUMERIC(78,0)
	TotalDeposited string `json:"total_deposited"` // NUMERIC(78,0)
	TotalWithdrawn string `json:"total_withdrawn"` // NUMERIC(78,0)
	UpdatedBlock   uint64 `json:"updated_block"`
}

// DailyVolumeRecord represents derived daily transaction volume and count.
type DailyVolumeRecord struct {
	Day     string `json:"day"` // YYYY-MM-DD (UTC)
	Token   string `json:"token"`
	Volume  string `json:"volume"` // NUMERIC(78,0)
	TxCount int64  `json:"tx_count"`
}

// WithdrawalRecord tracks derived withdrawal lifecycle status.
type WithdrawalRecord struct {
	TxHash      string `json:"tx_hash"`
	LogIndex    uint   `json:"log_index"`
	Account     string `json:"account"`
	Token       string `json:"token"`
	Amount      string `json:"amount"` // NUMERIC(78,0)
	Status      string `json:"status"` // pending, confirmed, reverted
	BlockNumber uint64 `json:"block_number"`
	UpdatedAt   int64  `json:"updated_at"`
}

// EventQuery specifies filter, sorting, and pagination criteria for querying events.
type EventQuery struct {
	Address         string // matches either from_address or to_address
	ContractAddress string
	EventName       string
	TxHash          string
	FromBlock       *uint64
	ToBlock         *uint64
	FromTime        *uint64
	ToTime          *uint64
	ConfirmedOnly   bool
	SortAsc         bool
	Page            int
	PageSize        int
}

// PageResult wraps paginated query results.
type PageResult[T any] struct {
	Items    []T   `json:"items"`
	Total    int64 `json:"total"`
	Page     int   `json:"page"`
	PageSize int   `json:"page_size"`
}
