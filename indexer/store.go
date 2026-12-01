package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	_ "modernc.org/sqlite"
)

// Store manages durable persistence of checkpoints, canonical blocks, raw events,
// decode errors, watched contracts, and derived business tables in SQLite.
type Store struct {
	db      *sql.DB
	metrics *Metrics
}

// OpenStore opens (or creates) a SQLite database at dsn and initializes schema & indexes.
func OpenStore(dsn string, metrics *Metrics) (*Store, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// SQLite handles concurrent readers well in WAL mode with single writer connection.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(`
		PRAGMA journal_mode=WAL;
		PRAGMA synchronous=NORMAL;
		PRAGMA busy_timeout=5000;
		PRAGMA foreign_keys=ON;
	`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("configure sqlite pragmas: %w", err)
	}

	s := &Store{db: db, metrics: metrics}
	if err := s.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) initSchema() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS checkpoints (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			chain_id TEXT NOT NULL,
			last_block INTEGER NOT NULL,
			last_block_hash TEXT NOT NULL,
			updated_at INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS blocks (
			block_number INTEGER PRIMARY KEY,
			block_hash TEXT NOT NULL,
			parent_hash TEXT NOT NULL,
			timestamp INTEGER NOT NULL,
			finalized INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_blocks_hash ON blocks(block_hash);`,

		// Note: uint256 values are stored as base-10 TEXT in SQLite to avoid
		// SQLite NUMERIC affinity converting >15-digit numbers into float64.
		// In PostgreSQL, use NUMERIC(78,0).
		`CREATE TABLE IF NOT EXISTS raw_events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			block_number INTEGER NOT NULL,
			block_hash TEXT NOT NULL,
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			contract_address TEXT NOT NULL,
			event_name TEXT NOT NULL,
			topic0 TEXT NOT NULL,
			topics_json TEXT NOT NULL,
			data_hex TEXT NOT NULL,
			decoded_json TEXT NOT NULL,
			from_address TEXT NOT NULL DEFAULT '',
			to_address TEXT NOT NULL DEFAULT '',
			token_address TEXT NOT NULL DEFAULT '',
			amount TEXT NOT NULL DEFAULT '0',
			removed INTEGER NOT NULL DEFAULT 0,
			confirmed INTEGER NOT NULL DEFAULT 0,
			block_timestamp INTEGER NOT NULL,
			created_at INTEGER NOT NULL,
			UNIQUE(tx_hash, log_index)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_block ON raw_events(block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_contract_block ON raw_events(contract_address, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_name_block ON raw_events(event_name, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_from_block ON raw_events(from_address, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_to_block ON raw_events(to_address, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_time ON raw_events(block_timestamp);`,
		`CREATE INDEX IF NOT EXISTS idx_raw_events_confirmed ON raw_events(confirmed, block_number);`,

		`CREATE TABLE IF NOT EXISTS decode_errors (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			block_number INTEGER NOT NULL,
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			contract_address TEXT NOT NULL,
			topic0 TEXT NOT NULL,
			error_msg TEXT NOT NULL,
			raw_json TEXT NOT NULL,
			created_at INTEGER NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_decode_errors_block ON decode_errors(block_number);`,

		`CREATE TABLE IF NOT EXISTS watched_contracts (
			address TEXT PRIMARY KEY,
			source TEXT NOT NULL,
			created_block INTEGER NOT NULL,
			created_at INTEGER NOT NULL
		);`,

		`CREATE TABLE IF NOT EXISTS account_balances (
			account TEXT NOT NULL,
			token TEXT NOT NULL,
			balance TEXT NOT NULL DEFAULT '0',
			total_deposited TEXT NOT NULL DEFAULT '0',
			total_withdrawn TEXT NOT NULL DEFAULT '0',
			updated_block INTEGER NOT NULL,
			PRIMARY KEY(account, token)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_account_balances_account ON account_balances(account);`,

		`CREATE TABLE IF NOT EXISTS daily_volumes (
			day TEXT NOT NULL,
			token TEXT NOT NULL,
			volume TEXT NOT NULL DEFAULT '0',
			tx_count INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY(day, token)
		);`,

		`CREATE TABLE IF NOT EXISTS withdrawals (
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			account TEXT NOT NULL,
			token TEXT NOT NULL,
			amount TEXT NOT NULL,
			status TEXT NOT NULL,
			block_number INTEGER NOT NULL,
			updated_at INTEGER NOT NULL,
			PRIMARY KEY(tx_hash, log_index)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_withdrawals_account ON withdrawals(account, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_withdrawals_status ON withdrawals(status);`,
	}

	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("init schema: %w", err)
		}
	}
	return nil
}

// GetCheckpoint returns the persisted checkpoint, or Initialized=false if none exists.
func (s *Store) GetCheckpoint(ctx context.Context) (Checkpoint, error) {
	var cp Checkpoint
	err := s.db.QueryRowContext(ctx,
		`SELECT chain_id, last_block, last_block_hash, updated_at FROM checkpoints WHERE id = 1`,
	).Scan(&cp.ChainID, &cp.LastBlock, &cp.LastBlockHash, &cp.UpdatedAt)
	if err == sql.ErrNoRows {
		return Checkpoint{Initialized: false}, nil
	}
	if err != nil {
		return Checkpoint{}, err
	}
	cp.Initialized = true
	return cp, nil
}

// GetBlockByNumber returns the stored canonical block record for blockNum.
func (s *Store) GetBlockByNumber(ctx context.Context, blockNum uint64) (*BlockRecord, error) {
	var b BlockRecord
	var hashHex, parentHex string
	var finalized int
	err := s.db.QueryRowContext(ctx,
		`SELECT block_number, block_hash, parent_hash, timestamp, finalized FROM blocks WHERE block_number = ?`,
		blockNum,
	).Scan(&b.Number, &hashHex, &parentHex, &b.Timestamp, &finalized)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b.Hash = common.HexToHash(hashHex)
	b.ParentHash = common.HexToHash(parentHex)
	b.Finalized = finalized == 1
	return &b, nil
}

// ListWatchedContracts returns all persisted dynamically discovered contract addresses.
func (s *Store) ListWatchedContracts(ctx context.Context) ([]common.Address, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT address FROM watched_contracts`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var addrs []common.Address
	for rows.Next() {
		var hexAddr string
		if err := rows.Scan(&hexAddr); err != nil {
			return nil, err
		}
		addrs = append(addrs, common.HexToAddress(hexAddr))
	}
	return addrs, rows.Err()
}

// CommitBatch atomically persists blocks, decoded events, decode errors, newly discovered
// contracts, confirmation promotions, derived state updates, and the checkpoint in a single transaction.
func (s *Store) CommitBatch(
	ctx context.Context,
	chainID string,
	blocks []BlockRecord,
	events []DecodedEvent,
	decodeErrors []DecodeErrorRecord,
	newContracts []common.Address,
	checkpointBlock uint64,
	checkpointHash common.Hash,
	safeConfirmedBlock uint64,
) error {
	start := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().Unix()

	for _, b := range blocks {
		fin := 0
		if b.Finalized {
			fin = 1
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO blocks (block_number, block_hash, parent_hash, timestamp, finalized)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(block_number) DO UPDATE SET
				block_hash = excluded.block_hash,
				parent_hash = excluded.parent_hash,
				timestamp = excluded.timestamp,
				finalized = excluded.finalized
		`, b.Number, b.Hash.Hex(), b.ParentHash.Hex(), b.Timestamp, fin); err != nil {
			return fmt.Errorf("upsert block %d: %w", b.Number, err)
		}
	}

	for _, cAddr := range newContracts {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO watched_contracts (address, source, created_block, created_at)
			VALUES (?, 'factory', ?, ?)
			ON CONFLICT(address) DO NOTHING
		`, cAddr.Hex(), checkpointBlock, now); err != nil {
			return fmt.Errorf("insert watched contract %s: %w", cAddr.Hex(), err)
		}
	}

	for _, de := range decodeErrors {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO decode_errors (block_number, tx_hash, log_index, contract_address, topic0, error_msg, raw_json, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, de.BlockNumber, de.TxHash, de.LogIndex, de.ContractAddress, de.Topic0, de.ErrorMsg, de.RawJSON, now); err != nil {
			return fmt.Errorf("insert decode error: %w", err)
		}
	}

	for _, ev := range events {
		topicsSlice := make([]string, len(ev.Raw.Topics))
		var topic0 string
		for i, t := range ev.Raw.Topics {
			topicsSlice[i] = t.Hex()
			if i == 0 {
				topic0 = t.Hex()
			}
		}
		topicsJSON, _ := json.Marshal(topicsSlice)
		decodedJSON, _ := json.Marshal(ev.Args)
		amountStr := "0"
		if ev.Amount != nil {
			amountStr = ev.Amount.String()
		}
		removed := 0
		if ev.Raw.Removed {
			removed = 1
		}

		// Idempotent upsert keyed by (tx_hash, log_index).
		// Note: confirmed starts at 0 so the promotion pass below uniformly processes
		// both newly inserted events and older unconfirmed events whose confirmations matured.
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO raw_events (
				block_number, block_hash, tx_hash, log_index, contract_address,
				event_name, topic0, topics_json, data_hex, decoded_json,
				from_address, to_address, token_address, amount,
				removed, confirmed, block_timestamp, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
			ON CONFLICT(tx_hash, log_index) DO UPDATE SET
				block_number = excluded.block_number,
				block_hash = excluded.block_hash,
				contract_address = excluded.contract_address,
				event_name = excluded.event_name,
				decoded_json = excluded.decoded_json,
				from_address = excluded.from_address,
				to_address = excluded.to_address,
				token_address = excluded.token_address,
				amount = excluded.amount,
				removed = excluded.removed,
				block_timestamp = excluded.block_timestamp
		`,
			ev.Raw.BlockNumber,
			ev.Raw.BlockHash.Hex(),
			ev.Raw.TxHash.Hex(),
			ev.Raw.Index,
			ev.ContractAddress.Hex(),
			ev.EventName,
			topic0,
			string(topicsJSON),
			"0x"+common.Bytes2Hex(ev.Raw.Data),
			string(decodedJSON),
			ev.FromAddress,
			ev.ToAddress,
			ev.TokenAddress,
			amountStr,
			removed,
			ev.BlockTimestamp,
			now,
		); err != nil {
			return fmt.Errorf("upsert raw_event %s/%d: %w", ev.Raw.TxHash.Hex(), ev.Raw.Index, err)
		}

		// Track pending withdrawals immediately before confirmation.
		if isWithdrawEvent(ev.EventName) && !ev.Raw.Removed {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
				VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
				ON CONFLICT(tx_hash, log_index) DO NOTHING
			`, ev.Raw.TxHash.Hex(), ev.Raw.Index, ev.FromAddress, ev.TokenAddress, amountStr, ev.Raw.BlockNumber, now); err != nil {
				return fmt.Errorf("insert pending withdrawal: %w", err)
			}
		}
	}

	// Promote unconfirmed events <= safeConfirmedBlock and update derived tables atomically.
	if err := s.promoteAndApplyDerivedTx(ctx, tx, safeConfirmedBlock, now); err != nil {
		return err
	}

	// Advance checkpoint inside the exact same transaction.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO checkpoints (id, chain_id, last_block, last_block_hash, updated_at)
		VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			chain_id = excluded.chain_id,
			last_block = excluded.last_block,
			last_block_hash = excluded.last_block_hash,
			updated_at = excluded.updated_at
	`, chainID, checkpointBlock, checkpointHash.Hex(), now); err != nil {
		return fmt.Errorf("update checkpoint: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	if s.metrics != nil {
		s.metrics.RecordDBWrite(time.Since(start))
		s.metrics.EventsIndexedTotal.Add(uint64(len(events)))
		s.metrics.BlocksProcessed.Add(uint64(len(blocks)))
	}
	return nil
}

// promoteAndApplyDerivedTx finds all confirmed-ready events (confirmed=0 AND block_number<=safeBlock),
// applies derived balances/volumes/withdrawals, and marks them confirmed=1.
func (s *Store) promoteAndApplyDerivedTx(ctx context.Context, tx *sql.Tx, safeConfirmedBlock uint64, now int64) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, block_number, tx_hash, log_index, event_name, from_address, to_address, token_address, amount, block_timestamp
		FROM raw_events
		WHERE confirmed = 0 AND removed = 0 AND block_number <= ?
		ORDER BY block_number ASC, log_index ASC
	`, safeConfirmedBlock)
	if err != nil {
		return fmt.Errorf("query unconfirmed events: %w", err)
	}

	type pendingRow struct {
		id         int64
		blockNum   uint64
		txHash     string
		logIndex   uint
		eventName  string
		fromAddr   string
		toAddr     string
		tokenAddr  string
		amountStr  string
		timestamp  uint64
	}
	var toPromote []pendingRow
	for rows.Next() {
		var r pendingRow
		if err := rows.Scan(&r.id, &r.blockNum, &r.txHash, &r.logIndex, &r.eventName, &r.fromAddr, &r.toAddr, &r.tokenAddr, &r.amountStr, &r.timestamp); err != nil {
			_ = rows.Close()
			return err
		}
		toPromote = append(toPromote, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	for _, r := range toPromote {
		amt, ok := new(big.Int).SetString(r.amountStr, 10)
		if !ok {
			amt = big.NewInt(0)
		}

		switch {
		case isDepositEvent(r.eventName):
			account := r.fromAddr
			if account == "" {
				account = r.toAddr
			}
			if account != "" {
				if err := upsertAccountBalanceTx(ctx, tx, account, r.tokenAddr, amt, true, r.blockNum); err != nil {
					return err
				}
			}
			if err := upsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}

		case isWithdrawEvent(r.eventName):
			account := r.fromAddr
			if account == "" {
				account = r.toAddr
			}
			if account != "" {
				if err := upsertAccountBalanceTx(ctx, tx, account, r.tokenAddr, amt, false, r.blockNum); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
				VALUES (?, ?, ?, ?, ?, 'confirmed', ?, ?)
				ON CONFLICT(tx_hash, log_index) DO UPDATE SET
					status = 'confirmed',
					updated_at = excluded.updated_at
			`, r.txHash, r.logIndex, account, r.tokenAddr, amt.String(), r.blockNum, now); err != nil {
				return fmt.Errorf("confirm withdrawal: %w", err)
			}
			if err := upsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}

		case strings.EqualFold(r.eventName, "Transfer"):
			if err := upsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `UPDATE raw_events SET confirmed = 1 WHERE id = ?`, r.id); err != nil {
			return fmt.Errorf("mark event confirmed: %w", err)
		}
	}
	return nil
}

func upsertAccountBalanceTx(ctx context.Context, tx *sql.Tx, account, token string, delta *big.Int, isDeposit bool, blockNum uint64) error {
	var balStr, depStr, witStr string
	err := tx.QueryRowContext(ctx,
		`SELECT balance, total_deposited, total_withdrawn FROM account_balances WHERE account = ? AND token = ?`,
		account, token,
	).Scan(&balStr, &depStr, &witStr)

	bal := big.NewInt(0)
	dep := big.NewInt(0)
	wit := big.NewInt(0)
	if err == nil {
		if v, ok := new(big.Int).SetString(balStr, 10); ok {
			bal = v
		}
		if v, ok := new(big.Int).SetString(depStr, 10); ok {
			dep = v
		}
		if v, ok := new(big.Int).SetString(witStr, 10); ok {
			wit = v
		}
	} else if err != sql.ErrNoRows {
		return err
	}

	if isDeposit {
		bal.Add(bal, delta)
		dep.Add(dep, delta)
	} else {
		bal.Sub(bal, delta)
		wit.Add(wit, delta)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO account_balances (account, token, balance, total_deposited, total_withdrawn, updated_block)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(account, token) DO UPDATE SET
			balance = excluded.balance,
			total_deposited = excluded.total_deposited,
			total_withdrawn = excluded.total_withdrawn,
			updated_block = excluded.updated_block
	`, account, token, bal.String(), dep.String(), wit.String(), blockNum)
	return err
}

func upsertDailyVolumeTx(ctx context.Context, tx *sql.Tx, ts uint64, token string, delta *big.Int) error {
	day := time.Unix(int64(ts), 0).UTC().Format("2006-01-02")
	var volStr string
	var count int64
	err := tx.QueryRowContext(ctx,
		`SELECT volume, tx_count FROM daily_volumes WHERE day = ? AND token = ?`,
		day, token,
	).Scan(&volStr, &count)

	vol := big.NewInt(0)
	if err == nil {
		if v, ok := new(big.Int).SetString(volStr, 10); ok {
			vol = v
		}
	} else if err != sql.ErrNoRows {
		return err
	}
	vol.Add(vol, delta)
	count++

	_, err = tx.ExecContext(ctx, `
		INSERT INTO daily_volumes (day, token, volume, tx_count)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(day, token) DO UPDATE SET
			volume = excluded.volume,
			tx_count = excluded.tx_count
	`, day, token, vol.String(), count)
	return err
}

// RollbackToBlock deletes blocks and events strictly after ancestorBlock, rewinds the
// checkpoint, and replays derived tables from surviving raw events in one transaction.
func (s *Store) RollbackToBlock(ctx context.Context, chainID string, ancestorBlock uint64, ancestorHash common.Hash, safeConfirmedBlock uint64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM blocks WHERE block_number > ?`, ancestorBlock); err != nil {
		return fmt.Errorf("delete blocks > %d: %w", ancestorBlock, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM raw_events WHERE block_number > ?`, ancestorBlock); err != nil {
		return fmt.Errorf("delete raw_events > %d: %w", ancestorBlock, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM decode_errors WHERE block_number > ?`, ancestorBlock); err != nil {
		return fmt.Errorf("delete decode_errors > %d: %w", ancestorBlock, err)
	}

	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO checkpoints (id, chain_id, last_block, last_block_hash, updated_at)
		VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_block = excluded.last_block,
			last_block_hash = excluded.last_block_hash,
			updated_at = excluded.updated_at
	`, chainID, ancestorBlock, ancestorHash.Hex(), now); err != nil {
		return fmt.Errorf("rewind checkpoint: %w", err)
	}

	if err := s.replayDerivedStateTx(ctx, tx, safeConfirmedBlock, now); err != nil {
		return err
	}

	return tx.Commit()
}

// ReplayDerivedState clears all derived tables and recomputes them from raw_events.
// Useful after business rule changes or manual recovery.
func (s *Store) ReplayDerivedState(ctx context.Context, safeConfirmedBlock uint64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := s.replayDerivedStateTx(ctx, tx, safeConfirmedBlock, time.Now().Unix()); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) replayDerivedStateTx(ctx context.Context, tx *sql.Tx, safeConfirmedBlock uint64, now int64) error {
	for _, table := range []string{"account_balances", "daily_volumes", "withdrawals"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table); err != nil {
			return fmt.Errorf("clear %s: %w", table, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE raw_events SET confirmed = 0`); err != nil {
		return fmt.Errorf("reset raw_events confirmed: %w", err)
	}

	// Re-insert pending withdrawals for unconfirmed withdraw events.
	rows, err := tx.QueryContext(ctx, `
		SELECT tx_hash, log_index, event_name, from_address, token_address, amount, block_number
		FROM raw_events
		WHERE removed = 0 AND block_number > ?
	`, safeConfirmedBlock)
	if err != nil {
		return err
	}
	for rows.Next() {
		var txHash, evName, fromAddr, tokenAddr, amtStr string
		var logIdx uint
		var blkNum uint64
		if err := rows.Scan(&txHash, &logIdx, &evName, &fromAddr, &tokenAddr, &amtStr, &blkNum); err != nil {
			_ = rows.Close()
			return err
		}
		if isWithdrawEvent(evName) {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
				VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
			`, txHash, logIdx, fromAddr, tokenAddr, amtStr, blkNum, now); err != nil {
				_ = rows.Close()
				return err
			}
		}
	}
	_ = rows.Close()

	return s.promoteAndApplyDerivedTx(ctx, tx, safeConfirmedBlock, now)
}

func isDepositEvent(name string) bool {
	return strings.EqualFold(name, "Deposit") || strings.EqualFold(name, "Deposited")
}

func isWithdrawEvent(name string) bool {
	return strings.EqualFold(name, "Withdraw") ||
		strings.EqualFold(name, "Withdrawn") ||
		strings.EqualFold(name, "Withdrawal")
}

// QueryEvents queries indexed raw_events with filtering, sorting, and pagination.
func (s *Store) QueryEvents(ctx context.Context, q EventQuery) (PageResult[RawEventRecord], error) {
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 200 {
		q.PageSize = 200
	}

	var where []string
	var args []any

	where = append(where, "removed = 0")

	if q.Address != "" {
		addr := common.HexToAddress(q.Address).Hex()
		where = append(where, "(from_address = ? OR to_address = ?)")
		args = append(args, addr, addr)
	}
	if q.ContractAddress != "" {
		where = append(where, "contract_address = ?")
		args = append(args, common.HexToAddress(q.ContractAddress).Hex())
	}
	if q.EventName != "" {
		where = append(where, "event_name = ?")
		args = append(args, q.EventName)
	}
	if q.TxHash != "" {
		where = append(where, "tx_hash = ?")
		args = append(args, common.HexToHash(q.TxHash).Hex())
	}
	if q.FromBlock != nil {
		where = append(where, "block_number >= ?")
		args = append(args, *q.FromBlock)
	}
	if q.ToBlock != nil {
		where = append(where, "block_number <= ?")
		args = append(args, *q.ToBlock)
	}
	if q.FromTime != nil {
		where = append(where, "block_timestamp >= ?")
		args = append(args, *q.FromTime)
	}
	if q.ToTime != nil {
		where = append(where, "block_timestamp <= ?")
		args = append(args, *q.ToTime)
	}
	if q.ConfirmedOnly {
		where = append(where, "confirmed = 1")
	}

	whereClause := "WHERE " + strings.Join(where, " AND ")

	var total int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM raw_events `+whereClause, args...).Scan(&total); err != nil {
		return PageResult[RawEventRecord]{}, err
	}

	order := "DESC"
	if q.SortAsc {
		order = "ASC"
	}
	offset := (q.Page - 1) * q.PageSize

	querySQL := fmt.Sprintf(`
		SELECT id, block_number, block_hash, tx_hash, log_index, contract_address,
		       event_name, topic0, topics_json, data_hex, decoded_json,
		       from_address, to_address, amount, removed, confirmed, block_timestamp, created_at
		FROM raw_events %s
		ORDER BY block_number %s, log_index %s
		LIMIT ? OFFSET ?
	`, whereClause, order, order)

	queryArgs := append(append([]any{}, args...), q.PageSize, offset)
	rows, err := s.db.QueryContext(ctx, querySQL, queryArgs...)
	if err != nil {
		return PageResult[RawEventRecord]{}, err
	}
	defer rows.Close()

	var items []RawEventRecord
	for rows.Next() {
		var r RawEventRecord
		var rem, conf int
		if err := rows.Scan(
			&r.ID, &r.BlockNumber, &r.BlockHash, &r.TxHash, &r.LogIndex, &r.ContractAddress,
			&r.EventName, &r.Topic0, &r.TopicsJSON, &r.DataHex, &r.DecodedJSON,
			&r.FromAddress, &r.ToAddress, &r.Amount, &rem, &conf, &r.BlockTimestamp, &r.CreatedAt,
		); err != nil {
			return PageResult[RawEventRecord]{}, err
		}
		r.Removed = rem == 1
		r.Confirmed = conf == 1
		items = append(items, r)
	}
	return PageResult[RawEventRecord]{
		Items:    items,
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
	}, rows.Err()
}

// GetAccountBalances returns derived balances filtered by optional account and token.
func (s *Store) GetAccountBalances(ctx context.Context, account, token string) ([]BalanceRecord, error) {
	var where []string
	var args []any
	if account != "" {
		where = append(where, "account = ?")
		args = append(args, common.HexToAddress(account).Hex())
	}
	if token != "" {
		where = append(where, "token = ?")
		args = append(args, common.HexToAddress(token).Hex())
	}
	q := `SELECT account, token, balance, total_deposited, total_withdrawn, updated_block FROM account_balances`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " ORDER BY account ASC, token ASC"

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []BalanceRecord
	for rows.Next() {
		var b BalanceRecord
		if err := rows.Scan(&b.Account, &b.Token, &b.Balance, &b.TotalDeposited, &b.TotalWithdrawn, &b.UpdatedBlock); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// GetDailyVolumes returns derived daily volumes filtered by optional token and date range.
func (s *Store) GetDailyVolumes(ctx context.Context, token, fromDay, toDay string) ([]DailyVolumeRecord, error) {
	var where []string
	var args []any
	if token != "" {
		where = append(where, "token = ?")
		args = append(args, common.HexToAddress(token).Hex())
	}
	if fromDay != "" {
		where = append(where, "day >= ?")
		args = append(args, fromDay)
	}
	if toDay != "" {
		where = append(where, "day <= ?")
		args = append(args, toDay)
	}
	q := `SELECT day, token, volume, tx_count FROM daily_volumes`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " ORDER BY day DESC, token ASC"

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DailyVolumeRecord
	for rows.Next() {
		var d DailyVolumeRecord
		if err := rows.Scan(&d.Day, &d.Token, &d.Volume, &d.TxCount); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// GetWithdrawals returns derived withdrawal statuses filtered by optional account and status.
func (s *Store) GetWithdrawals(ctx context.Context, account, status string, page, pageSize int) (PageResult[WithdrawalRecord], error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	var where []string
	var args []any
	if account != "" {
		where = append(where, "account = ?")
		args = append(args, common.HexToAddress(account).Hex())
	}
	if status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	whereClause := ""
	if len(where) > 0 {
		whereClause = "WHERE " + strings.Join(where, " AND ")
	}

	var total int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM withdrawals `+whereClause, args...).Scan(&total); err != nil {
		return PageResult[WithdrawalRecord]{}, err
	}

	offset := (page - 1) * pageSize
	queryArgs := append(append([]any{}, args...), pageSize, offset)
	rows, err := s.db.QueryContext(ctx,
		`SELECT tx_hash, log_index, account, token, amount, status, block_number, updated_at
		 FROM withdrawals `+whereClause+` ORDER BY block_number DESC, log_index DESC LIMIT ? OFFSET ?`,
		queryArgs...,
	)
	if err != nil {
		return PageResult[WithdrawalRecord]{}, err
	}
	defer rows.Close()

	var items []WithdrawalRecord
	for rows.Next() {
		var w WithdrawalRecord
		if err := rows.Scan(&w.TxHash, &w.LogIndex, &w.Account, &w.Token, &w.Amount, &w.Status, &w.BlockNumber, &w.UpdatedAt); err != nil {
			return PageResult[WithdrawalRecord]{}, err
		}
		items = append(items, w)
	}
	return PageResult[WithdrawalRecord]{
		Items:    items,
		Total:    total,
		Page:     page,
		PageSize: pageSize,
	}, rows.Err()
}

// GetDecodeErrors returns recorded decode errors for inspection.
func (s *Store) GetDecodeErrors(ctx context.Context) ([]DecodeErrorRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, block_number, tx_hash, log_index, contract_address, topic0, error_msg, raw_json, created_at
		 FROM decode_errors ORDER BY id DESC LIMIT 100`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DecodeErrorRecord
	for rows.Next() {
		var d DecodeErrorRecord
		if err := rows.Scan(&d.ID, &d.BlockNumber, &d.TxHash, &d.LogIndex, &d.ContractAddress, &d.Topic0, &d.ErrorMsg, &d.RawJSON, &d.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
