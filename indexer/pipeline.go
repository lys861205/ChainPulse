package indexer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Indexer orchestrates resilient RPC ingestion, ABI decoding, reorg detection,
// atomic SQLite persistence, derived state updates, and graceful shutdown.
type Indexer struct {
	cfg     Config
	pool    *RPCPool
	decoder *Decoder
	store   Storage
	metrics *Metrics
	logger  *slog.Logger
	chainID string
}

// NewIndexer constructs an Indexer from its components.
func NewIndexer(cfg Config, pool *RPCPool, decoder *Decoder, store Storage, metrics *Metrics, logger *slog.Logger) *Indexer {
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 1000
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if metrics == nil {
		metrics = NewMetrics()
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Indexer{
		cfg:     cfg,
		pool:    pool,
		decoder: decoder,
		store:   store,
		metrics: metrics,
		logger:  logger,
	}
}

// Run executes backfill + live tailing (polling-primary, subscription-assisted)
// until ctx is cancelled, finishing any in-flight batch commit before returning.
func (idx *Indexer) Run(ctx context.Context) error {
	if err := idx.init(ctx); err != nil {
		return err
	}

	notifyCh := make(chan struct{}, 1)
	triggerSync := func() {
		select {
		case notifyCh <- struct{}{}:
		default:
		}
	}

	// Start WS subscription helper in background (best-effort; polling still drives correctness).
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	go idx.runSubscriptions(subCtx, triggerSync)

	// Initial backfill + catch-up.
	if err := idx.SyncToHead(ctx); err != nil && !errors.Is(err, context.Canceled) {
		idx.logger.Warn("initial sync encountered error", "err", err)
	}

	ticker := time.NewTicker(idx.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			idx.logger.Info("indexer shutting down gracefully")
			return nil
		case <-notifyCh:
		case <-ticker.C:
		}

		if ctx.Err() != nil {
			return nil
		}
		if err := idx.SyncToHead(ctx); err != nil && !errors.Is(err, context.Canceled) {
			idx.logger.Warn("sync cycle error", "err", err)
		}
	}
}

func (idx *Indexer) init(ctx context.Context) error {
	cid, err := idx.pool.ChainID(ctx)
	if err != nil {
		return fmt.Errorf("fetch chain id: %w", err)
	}
	idx.chainID = cid.String()

	// Restore any dynamically discovered factory child contracts from DB.
	persisted, err := idx.store.ListWatchedContracts(ctx)
	if err != nil {
		return fmt.Errorf("load watched contracts: %w", err)
	}
	for _, addr := range persisted {
		idx.decoder.AddWatchedAddress(addr)
	}
	return nil
}

// SyncToHead advances the indexer from the current checkpoint up to the target chain head
// in BatchSize chunks. Both historical backfill and live tailing share this exact path.
func (idx *Indexer) SyncToHead(ctx context.Context) error {
	if idx.chainID == "" {
		if err := idx.init(ctx); err != nil {
			return err
		}
	}

	chainHead, err := idx.pool.BlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("get block number: %w", err)
	}

	targetHead := chainHead
	if idx.cfg.UseFinalized {
		fin, err := idx.pool.FinalizedBlockNumber(ctx)
		if err != nil {
			return fmt.Errorf("get finalized block: %w", err)
		}
		targetHead = fin
	}

	var safeConfirmed uint64
	if idx.cfg.UseFinalized {
		safeConfirmed = targetHead
	} else if chainHead >= idx.cfg.Confirmations {
		safeConfirmed = chainHead - idx.cfg.Confirmations
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		cp, err := idx.store.GetCheckpoint(ctx)
		if err != nil {
			return fmt.Errorf("get checkpoint: %w", err)
		}

		var nextBlock uint64
		if !cp.Initialized {
			nextBlock = idx.cfg.StartBlock
		} else {
			nextBlock = cp.LastBlock + 1
		}

		if nextBlock > targetHead {
			idx.metrics.UpdateLag(chainHead, cp.LastBlock, idx.cfg.LagAlertThreshold, idx.cfg.AlertHook)
			return nil
		}

		toBlock := nextBlock + idx.cfg.BatchSize - 1
		if toBlock > targetHead {
			toBlock = targetHead
		}

		reorged, err := idx.processBatch(ctx, cp, nextBlock, toBlock, safeConfirmed)
		if err != nil {
			return err
		}
		if reorged {
			// Re-read rewound checkpoint and continue syncing from common ancestor + 1.
			continue
		}

		idx.metrics.UpdateLag(chainHead, toBlock, idx.cfg.LagAlertThreshold, idx.cfg.AlertHook)
	}
}

func (idx *Indexer) processBatch(
	ctx context.Context,
	cp Checkpoint,
	fromBlock, toBlock, safeConfirmed uint64,
) (bool, error) {
	// 1. Fetch headers for [fromBlock..toBlock] to verify parentHash continuity and record timestamps.
	blocks := make([]BlockRecord, 0, toBlock-fromBlock+1)
	blockTimestamps := make(map[uint64]uint64, toBlock-fromBlock+1)

	for b := fromBlock; b <= toBlock; b++ {
		hdr, err := idx.pool.HeaderByNumber(ctx, b)
		if err != nil {
			return false, fmt.Errorf("header %d: %w", b, err)
		}

		// Reorg check against persisted parent hash.
		if b == fromBlock && cp.Initialized {
			expectedParent := common.HexToHash(cp.LastBlockHash)
			if hdr.ParentHash != expectedParent {
				idx.logger.Warn("reorg detected via parentHash mismatch",
					"block", b,
					"expected_parent", expectedParent.Hex(),
					"actual_parent", hdr.ParentHash.Hex(),
				)
				if err := idx.handleReorg(ctx, fromBlock, safeConfirmed); err != nil {
					return false, fmt.Errorf("handle reorg at %d: %w", fromBlock, err)
				}
				return true, nil
			}
		} else if len(blocks) > 0 {
			prev := blocks[len(blocks)-1]
			if hdr.ParentHash != prev.Hash {
				idx.logger.Warn("intra-batch reorg detected",
					"block", b,
					"expected_parent", prev.Hash.Hex(),
					"actual_parent", hdr.ParentHash.Hex(),
				)
				if err := idx.handleReorg(ctx, b, safeConfirmed); err != nil {
					return false, fmt.Errorf("handle intra-batch reorg at %d: %w", b, err)
				}
				return true, nil
			}
		}

		rec := BlockRecord{
			Number:     b,
			Hash:       hdr.Hash(),
			ParentHash: hdr.ParentHash,
			Timestamp:  hdr.Time,
			Finalized:  idx.cfg.UseFinalized,
		}
		blocks = append(blocks, rec)
		blockTimestamps[b] = hdr.Time
	}

	// 2. Fetch logs for the batch (adaptive splitting on RPC range/result limits).
	watched := idx.decoder.WatchedAddresses()
	logs, err := idx.pool.FilterLogsAdaptive(ctx, fromBlock, toBlock, watched)
	if err != nil {
		return false, fmt.Errorf("filter logs [%d..%d]: %w", fromBlock, toBlock, err)
	}

	// 3. Decode logs; isolate bad logs into decode_errors instead of halting the pipeline.
	var decodedEvents []DecodedEvent
	var decodeErrors []DecodeErrorRecord
	var newContracts []common.Address

	for _, lg := range logs {
		if lg.Removed {
			idx.logger.Warn("removed log encountered during FilterLogs, triggering reorg check",
				"block", lg.BlockNumber,
				"tx_hash", lg.TxHash.Hex(),
			)
			if err := idx.handleReorg(ctx, lg.BlockNumber, safeConfirmed); err != nil {
				return false, err
			}
			return true, nil
		}

		ts := blockTimestamps[lg.BlockNumber]
		ev, newChild, err := idx.decoder.Decode(lg, ts)
		if err != nil {
			idx.metrics.DecodeErrorsTotal.Add(1)
			rawBytes, _ := json.Marshal(lg)
			var topic0 string
			if len(lg.Topics) > 0 {
				topic0 = lg.Topics[0].Hex()
			}
			idx.logger.Warn("failed to decode log, skipping",
				"block", lg.BlockNumber,
				"tx_hash", lg.TxHash.Hex(),
				"log_index", lg.Index,
				"err", err,
			)
			decodeErrors = append(decodeErrors, DecodeErrorRecord{
				BlockNumber:     lg.BlockNumber,
				TxHash:          lg.TxHash.Hex(),
				LogIndex:        lg.Index,
				ContractAddress: lg.Address.Hex(),
				Topic0:          topic0,
				ErrorMsg:        err.Error(),
				RawJSON:         string(rawBytes),
			})
			continue
		}

		decodedEvents = append(decodedEvents, *ev)
		if newChild != nil {
			newContracts = append(newContracts, *newChild)
			idx.logger.Info("discovered new child contract from factory",
				"factory", lg.Address.Hex(),
				"child", newChild.Hex(),
				"block", lg.BlockNumber,
				"tx_hash", lg.TxHash.Hex(),
			)
			// Backfill any logs emitted by this newly created child in [lg.BlockNumber..toBlock]
			// that weren't covered by the earlier watched-address filter.
			if len(watched) > 0 {
				childLogs, err := idx.pool.FilterLogsAdaptive(ctx, lg.BlockNumber, toBlock, []common.Address{*newChild})
				if err == nil {
					for _, cl := range childLogs {
						if cev, _, cerr := idx.decoder.Decode(cl, blockTimestamps[cl.BlockNumber]); cerr == nil {
							decodedEvents = append(decodedEvents, *cev)
						}
					}
				}
			}
		}
	}

	// 4. Commit blocks, events, decode errors, new contracts, derived updates & checkpoint atomically.
	// Use context.WithoutCancel so graceful shutdown finishes committing the current batch.
	commitCtx := context.WithoutCancel(ctx)
	lastBlk := blocks[len(blocks)-1]
	if err := idx.store.CommitBatch(
		commitCtx,
		idx.chainID,
		blocks,
		decodedEvents,
		decodeErrors,
		newContracts,
		lastBlk.Number,
		lastBlk.Hash,
		safeConfirmed,
	); err != nil {
		return false, fmt.Errorf("commit batch [%d..%d]: %w", fromBlock, toBlock, err)
	}

	idx.logger.Info("indexed batch",
		"from_block", fromBlock,
		"to_block", toBlock,
		"events", len(decodedEvents),
		"decode_errors", len(decodeErrors),
	)
	return false, nil
}

func (idx *Indexer) handleReorg(ctx context.Context, divergedBlock, safeConfirmed uint64) error {
	idx.metrics.ReorgsDetectedTotal.Add(1)

	var ancestorNum uint64
	var ancestorHash common.Hash

	if divergedBlock > 0 {
		for b := divergedBlock - 1; ; b-- {
			stored, err := idx.store.GetBlockByNumber(ctx, b)
			if err != nil {
				return err
			}
			if stored == nil {
				break
			}
			hdr, err := idx.pool.HeaderByNumber(ctx, b)
			if err != nil {
				return err
			}
			if hdr.Hash() == stored.Hash {
				ancestorNum = b
				ancestorHash = stored.Hash
				break
			}
			if b == 0 || b <= idx.cfg.StartBlock {
				break
			}
		}
	}

	idx.logger.Warn("rolling back to common ancestor",
		"diverged_block", divergedBlock,
		"ancestor_block", ancestorNum,
		"ancestor_hash", ancestorHash.Hex(),
	)

	commitCtx := context.WithoutCancel(ctx)
	return idx.store.RollbackToBlock(commitCtx, idx.chainID, ancestorNum, ancestorHash, safeConfirmed)
}

func (idx *Indexer) runSubscriptions(ctx context.Context, triggerSync func()) {
	backoff := 200 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}

		headCh := make(chan *types.Header, 16)
		headSub, err := idx.pool.SubscribeNewHeads(ctx, headCh)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
				if backoff < 5*time.Second {
					backoff *= 2
				}
				continue
			}
		}

		logCh := make(chan types.Log, 64)
		logSub, logErr := idx.pool.SubscribeLogs(ctx, ethereum.FilterQuery{
			Addresses: idx.decoder.WatchedAddresses(),
		}, logCh)

		backoff = 200 * time.Millisecond
		// Trigger sync immediately on (re)connect to backfill any missed blocks during disconnect.
		triggerSync()

		disconnected := false
		for !disconnected {
			select {
			case <-ctx.Done():
				headSub.Unsubscribe()
				if logSub != nil {
					logSub.Unsubscribe()
				}
				return
			case err := <-headSub.Err():
				idx.logger.Warn("newHeads subscription disconnected, will reconnect", "err", err)
				disconnected = true
			case <-headCh:
				triggerSync()
			case lg := <-logCh:
				if lg.Removed {
					idx.logger.Warn("received Removed=true log via subscription, triggering reorg check",
						"block", lg.BlockNumber,
						"tx_hash", lg.TxHash.Hex(),
					)
				}
				triggerSync()
			}
			if logErr == nil && logSub != nil {
				select {
				case err := <-logSub.Err():
					idx.logger.Warn("logs subscription disconnected", "err", err)
					logSub.Unsubscribe()
					logSub = nil
				default:
				}
			}
		}

		headSub.Unsubscribe()
		if logSub != nil {
			logSub.Unsubscribe()
		}
	}
}
