package indexer

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/common"
)

// Storage abstracts durable persistence for checkpoints, canonical blocks,
// raw events, decode errors, watched contracts, and derived query tables.
// Different instances can plug in different storage backends (SQLite, memory,
// PostgreSQL, ClickHouse, etc.).
type Storage interface {
	Close() error

	// Ingestion, checkpoint, and reorg state management
	GetCheckpoint(ctx context.Context) (Checkpoint, error)
	GetBlockByNumber(ctx context.Context, blockNum uint64) (*BlockRecord, error)
	ListWatchedContracts(ctx context.Context) ([]common.Address, error)
	CommitBatch(
		ctx context.Context,
		chainID string,
		blocks []BlockRecord,
		events []DecodedEvent,
		decodeErrors []DecodeErrorRecord,
		newContracts []common.Address,
		checkpointBlock uint64,
		checkpointHash common.Hash,
		safeConfirmedBlock uint64,
	) error
	RollbackToBlock(ctx context.Context, chainID string, ancestorBlock uint64, ancestorHash common.Hash, safeConfirmedBlock uint64) error
	ReplayDerivedState(ctx context.Context, safeConfirmedBlock uint64) error

	// Read / query API
	QueryEvents(ctx context.Context, q EventQuery) (PageResult[RawEventRecord], error)
	GetAccountBalances(ctx context.Context, account, token string) ([]BalanceRecord, error)
	GetDailyVolumes(ctx context.Context, token, fromDay, toDay string) ([]DailyVolumeRecord, error)
	GetWithdrawals(ctx context.Context, account, status string, page, pageSize int) (PageResult[WithdrawalRecord], error)
	GetDecodeErrors(ctx context.Context) ([]DecodeErrorRecord, error)
}

// Compile-time assertions that built-in stores satisfy Storage.
var (
	_ Storage = (*Store)(nil)
	_ Storage = (*MemoryStore)(nil)
)

// StorageOpener constructs a Storage backend from a DSN / location string.
type StorageOpener func(dsn string, metrics *Metrics) (Storage, error)

var (
	storageMu      sync.RWMutex
	storageDrivers = map[string]StorageOpener{}
)

func init() {
	RegisterStorage("sqlite", func(dsn string, metrics *Metrics) (Storage, error) {
		return OpenStore(dsn, metrics)
	})
	RegisterStorage("memory", func(_ string, metrics *Metrics) (Storage, error) {
		return NewMemoryStore(metrics), nil
	})
}

// RegisterStorage registers a named storage backend driver so different
// indexer instances can open different storage implementations by name.
func RegisterStorage(driver string, opener StorageOpener) {
	if opener == nil {
		return
	}
	key := strings.ToLower(strings.TrimSpace(driver))
	storageMu.Lock()
	defer storageMu.Unlock()
	storageDrivers[key] = opener
}

// OpenStorage opens a Storage backend registered under driver using dsn.
// An empty driver defaults to "sqlite".
func OpenStorage(driver, dsn string, metrics *Metrics) (Storage, error) {
	key := strings.ToLower(strings.TrimSpace(driver))
	if key == "" {
		key = "sqlite"
	}

	storageMu.RLock()
	opener, ok := storageDrivers[key]
	storageMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown storage driver %q", driver)
	}
	return opener(dsn, metrics)
}
