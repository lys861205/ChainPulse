package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	_ "github.com/lib/pq"
)

var _ Storage = (*PostgresStore)(nil)

func init() {
	RegisterStorage("postgres", func(dsn string, metrics *Metrics) (Storage, error) {
		return OpenPostgresStore(dsn, metrics)
	})
	RegisterStorage("postgresql", func(dsn string, metrics *Metrics) (Storage, error) {
		return OpenPostgresStore(dsn, metrics)
	})
}

// PostgresStore implements Storage backed by PostgreSQL via database/sql.
// Import a PostgreSQL driver such as github.com/jackc/pgx/v5/stdlib ("pgx")
// or github.com/lib/pq ("postgres") in your binary to use OpenPostgresStore.
type PostgresStore struct {
	db      *sql.DB
	metrics *Metrics
}

// OpenPostgresStore opens a PostgreSQL connection using an available registered
// SQL driver ("pgx" or "postgres") and initializes the schema.
func OpenPostgresStore(dsn string, metrics *Metrics) (*PostgresStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres DSN is required")
	}
	driver := detectPostgresDriver()
	if driver == "" {
		return nil, errors.New("no PostgreSQL database/sql driver registered: import _ \"github.com/jackc/pgx/v5/stdlib\" or _ \"github.com/lib/pq\"")
	}

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres (%s): %w", driver, err)
	}
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	return NewPostgresStoreFromDB(db, metrics)
}

// NewPostgresStoreFromDB wraps an existing *sql.DB (useful for custom pools or tests)
// and ensures the PostgreSQL schema is initialized.
func NewPostgresStoreFromDB(db *sql.DB, metrics *Metrics) (*PostgresStore, error) {
	if db == nil {
		return nil, errors.New("postgres db must not be nil")
	}
	s := &PostgresStore{db: db, metrics: metrics}
	if err := s.initSchema(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

func detectPostgresDriver() string {
	registered := sql.Drivers()
	for _, candidate := range []string{"pgx", "postgres"} {
		if slices.Contains(registered, candidate) {
			return candidate
		}
	}
	return ""
}

// Close closes the underlying PostgreSQL connection pool.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func (s *PostgresStore) initSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS checkpoints (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			chain_id TEXT NOT NULL,
			last_block BIGINT NOT NULL,
			last_block_hash TEXT NOT NULL,
			updated_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS blocks (
			block_number BIGINT PRIMARY KEY,
			block_hash TEXT NOT NULL,
			parent_hash TEXT NOT NULL,
			timestamp BIGINT NOT NULL,
			finalized BOOLEAN NOT NULL DEFAULT FALSE
		);`,
		`CREATE INDEX IF NOT EXISTS idx_blocks_hash ON blocks(block_hash);`,
		`CREATE TABLE IF NOT EXISTS raw_events (
			id BIGSERIAL PRIMARY KEY,
			block_number BIGINT NOT NULL,
			block_hash TEXT NOT NULL,
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			contract_address TEXT NOT NULL,
			event_name TEXT NOT NULL,
			topic0 TEXT NOT NULL,
			topics_json JSONB NOT NULL,
			data_hex TEXT NOT NULL,
			decoded_json JSONB NOT NULL,
			from_address TEXT NOT NULL DEFAULT '',
			to_address TEXT NOT NULL DEFAULT '',
			token_address TEXT NOT NULL DEFAULT '',
			amount NUMERIC(78,0) NOT NULL DEFAULT 0,
			removed BOOLEAN NOT NULL DEFAULT FALSE,
			confirmed BOOLEAN NOT NULL DEFAULT FALSE,
			block_timestamp BIGINT NOT NULL,
			created_at BIGINT NOT NULL,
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
			id BIGSERIAL PRIMARY KEY,
			block_number BIGINT NOT NULL,
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			contract_address TEXT NOT NULL,
			topic0 TEXT NOT NULL,
			error_msg TEXT NOT NULL,
			raw_json JSONB NOT NULL,
			created_at BIGINT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_decode_errors_block ON decode_errors(block_number);`,
		`CREATE TABLE IF NOT EXISTS watched_contracts (
			address TEXT PRIMARY KEY,
			source TEXT NOT NULL,
			created_block BIGINT NOT NULL,
			created_at BIGINT NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS account_balances (
			account TEXT NOT NULL,
			token TEXT NOT NULL,
			balance NUMERIC(78,0) NOT NULL DEFAULT 0,
			total_deposited NUMERIC(78,0) NOT NULL DEFAULT 0,
			total_withdrawn NUMERIC(78,0) NOT NULL DEFAULT 0,
			updated_block BIGINT NOT NULL,
			PRIMARY KEY(account, token)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_account_balances_account ON account_balances(account);`,
		`CREATE TABLE IF NOT EXISTS daily_volumes (
			day TEXT NOT NULL,
			token TEXT NOT NULL,
			volume NUMERIC(78,0) NOT NULL DEFAULT 0,
			tx_count BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY(day, token)
		);`,
		`CREATE TABLE IF NOT EXISTS withdrawals (
			tx_hash TEXT NOT NULL,
			log_index INTEGER NOT NULL,
			account TEXT NOT NULL,
			token TEXT NOT NULL,
			amount NUMERIC(78,0) NOT NULL,
			status TEXT NOT NULL,
			block_number BIGINT NOT NULL,
			updated_at BIGINT NOT NULL,
			PRIMARY KEY(tx_hash, log_index)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_withdrawals_account ON withdrawals(account, block_number);`,
		`CREATE INDEX IF NOT EXISTS idx_withdrawals_status ON withdrawals(status);`,
	}

	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init postgres schema: %w", err)
		}
	}
	return nil
}

// GetCheckpoint returns the persisted checkpoint, or Initialized=false if none exists.
func (s *PostgresStore) GetCheckpoint(ctx context.Context) (Checkpoint, error) {
	var cp Checkpoint
	err := s.db.QueryRowContext(ctx,
		`SELECT chain_id, last_block, last_block_hash, updated_at FROM checkpoints WHERE id = 1`,
	).Scan(&cp.ChainID, &cp.LastBlock, &cp.LastBlockHash, &cp.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Checkpoint{Initialized: false}, nil
	}
	if err != nil {
		return Checkpoint{}, err
	}
	cp.Initialized = true
	return cp, nil
}

// GetBlockByNumber returns the stored canonical block record for blockNum.
func (s *PostgresStore) GetBlockByNumber(ctx context.Context, blockNum uint64) (*BlockRecord, error) {
	var b BlockRecord
	var hashHex, parentHex string
	err := s.db.QueryRowContext(ctx,
		`SELECT block_number, block_hash, parent_hash, timestamp, finalized FROM blocks WHERE block_number = $1`,
		blockNum,
	).Scan(&b.Number, &hashHex, &parentHex, &b.Timestamp, &b.Finalized)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b.Hash = common.HexToHash(hashHex)
	b.ParentHash = common.HexToHash(parentHex)
	return &b, nil
}

// ListWatchedContracts returns all dynamically discovered watched contract addresses.
func (s *PostgresStore) ListWatchedContracts(ctx context.Context) ([]common.Address, error) {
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

// CommitBatch atomically persists blocks, events, decode errors, watched contracts,
// derived table updates, and the checkpoint in a single PostgreSQL transaction.
func (s *PostgresStore) CommitBatch(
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
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO blocks (block_number, block_hash, parent_hash, timestamp, finalized)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT(block_number) DO UPDATE SET
				block_hash = EXCLUDED.block_hash,
				parent_hash = EXCLUDED.parent_hash,
				timestamp = EXCLUDED.timestamp,
				finalized = EXCLUDED.finalized
		`, b.Number, b.Hash.Hex(), b.ParentHash.Hex(), b.Timestamp, b.Finalized); err != nil {
			return fmt.Errorf("upsert block %d: %w", b.Number, err)
		}
	}

	for _, ev := range events {
		topics := make([]string, len(ev.Raw.Topics))
		for i, t := range ev.Raw.Topics {
			topics[i] = t.Hex()
		}
		topicsJSON, _ := json.Marshal(topics)
		decodedJSON, _ := json.Marshal(ev.Args)
		var topic0 string
		if len(topics) > 0 {
			topic0 = topics[0]
		}
		amtStr := "0"
		if ev.Amount != nil {
			amtStr = ev.Amount.String()
		}

		if _, err := tx.ExecContext(ctx, `
			INSERT INTO raw_events (
				block_number, block_hash, tx_hash, log_index, contract_address,
				event_name, topic0, topics_json, data_hex, decoded_json,
				from_address, to_address, token_address, amount,
				removed, confirmed, block_timestamp, created_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, FALSE, $16, $17)
			ON CONFLICT(tx_hash, log_index) DO NOTHING
		`,
			ev.Raw.BlockNumber,
			ev.Raw.BlockHash.Hex(),
			ev.Raw.TxHash.Hex(),
			ev.Raw.Index,
			ev.ContractAddress.Hex(),
			ev.EventName,
			topic0,
			string(topicsJSON),
			hexutil.Encode(ev.Raw.Data),
			string(decodedJSON),
			ev.FromAddress,
			ev.ToAddress,
			ev.TokenAddress,
			amtStr,
			ev.Raw.Removed,
			ev.BlockTimestamp,
			now,
		); err != nil {
			return fmt.Errorf("insert raw_event (%s:%d): %w", ev.Raw.TxHash.Hex(), ev.Raw.Index, err)
		}

		if isWithdrawEvent(ev.EventName) && !ev.Raw.Removed {
			account := ev.FromAddress
			if account == "" {
				account = ev.ToAddress
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
				VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7)
				ON CONFLICT(tx_hash, log_index) DO NOTHING
			`, ev.Raw.TxHash.Hex(), ev.Raw.Index, account, ev.TokenAddress, amtStr, ev.Raw.BlockNumber, now); err != nil {
				return fmt.Errorf("insert pending withdrawal: %w", err)
			}
		}
	}

	for _, de := range decodeErrors {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO decode_errors (
				block_number, tx_hash, log_index, contract_address, topic0, error_msg, raw_json, created_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`, de.BlockNumber, de.TxHash, de.LogIndex, de.ContractAddress, de.Topic0, de.ErrorMsg, de.RawJSON, now); err != nil {
			return fmt.Errorf("insert decode_error: %w", err)
		}
	}

	for _, addr := range newContracts {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO watched_contracts (address, source, created_block, created_at)
			VALUES ($1, 'factory', $2, $3)
			ON CONFLICT(address) DO NOTHING
		`, addr.Hex(), checkpointBlock, now); err != nil {
			return fmt.Errorf("insert watched contract: %w", err)
		}
	}

	if err := s.promoteAndApplyDerivedTx(ctx, tx, safeConfirmedBlock, now); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO checkpoints (id, chain_id, last_block, last_block_hash, updated_at)
		VALUES (1, $1, $2, $3, $4)
		ON CONFLICT(id) DO UPDATE SET
			chain_id = EXCLUDED.chain_id,
			last_block = EXCLUDED.last_block,
			last_block_hash = EXCLUDED.last_block_hash,
			updated_at = EXCLUDED.updated_at
	`, chainID, checkpointBlock, checkpointHash.Hex(), now); err != nil {
		return fmt.Errorf("upsert checkpoint: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	if s.metrics != nil {
		s.metrics.RecordDBWrite(time.Since(start))
		s.metrics.BlocksProcessed.Add(uint64(len(blocks)))
		s.metrics.EventsIndexedTotal.Add(uint64(len(events)))
	}
	return nil
}

func (s *PostgresStore) promoteAndApplyDerivedTx(ctx context.Context, tx *sql.Tx, safeConfirmedBlock uint64, now int64) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, block_number, tx_hash, log_index, event_name, from_address, to_address, token_address, amount::TEXT, block_timestamp
		FROM raw_events
		WHERE confirmed = FALSE AND removed = FALSE AND block_number <= $1
		ORDER BY block_number ASC, log_index ASC
	`, safeConfirmedBlock)
	if err != nil {
		return fmt.Errorf("query unconfirmed events: %w", err)
	}

	type pendingRow struct {
		id        int64
		blockNum  uint64
		txHash    string
		logIndex  uint
		eventName string
		fromAddr  string
		toAddr    string
		tokenAddr string
		amountStr string
		timestamp uint64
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
				if err := pgUpsertAccountBalanceTx(ctx, tx, account, r.tokenAddr, amt, true, r.blockNum); err != nil {
					return err
				}
			}
			if err := pgUpsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}

		case isWithdrawEvent(r.eventName):
			account := r.fromAddr
			if account == "" {
				account = r.toAddr
			}
			if account != "" {
				if err := pgUpsertAccountBalanceTx(ctx, tx, account, r.tokenAddr, amt, false, r.blockNum); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
				VALUES ($1, $2, $3, $4, $5, 'confirmed', $6, $7)
				ON CONFLICT(tx_hash, log_index) DO UPDATE SET
					status = 'confirmed',
					updated_at = EXCLUDED.updated_at
			`, r.txHash, r.logIndex, account, r.tokenAddr, amt.String(), r.blockNum, now); err != nil {
				return fmt.Errorf("confirm withdrawal: %w", err)
			}
			if err := pgUpsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}

		case strings.EqualFold(r.eventName, "Transfer"):
			if err := pgUpsertDailyVolumeTx(ctx, tx, r.timestamp, r.tokenAddr, amt); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx, `UPDATE raw_events SET confirmed = TRUE WHERE id = $1`, r.id); err != nil {
			return fmt.Errorf("mark event confirmed: %w", err)
		}
	}
	return nil
}

func pgUpsertAccountBalanceTx(ctx context.Context, tx *sql.Tx, account, token string, delta *big.Int, isDeposit bool, blockNum uint64) error {
	amtStr := delta.String()
	if isDeposit {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO account_balances (account, token, balance, total_deposited, total_withdrawn, updated_block)
			VALUES ($1, $2, $3::NUMERIC(78,0), $3::NUMERIC(78,0), 0, $4)
			ON CONFLICT(account, token) DO UPDATE SET
				balance = account_balances.balance + EXCLUDED.balance,
				total_deposited = account_balances.total_deposited + EXCLUDED.total_deposited,
				updated_block = EXCLUDED.updated_block
		`, account, token, amtStr, blockNum)
		return err
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO account_balances (account, token, balance, total_deposited, total_withdrawn, updated_block)
		VALUES ($1, $2, -($3::NUMERIC(78,0)), 0, $3::NUMERIC(78,0), $4)
		ON CONFLICT(account, token) DO UPDATE SET
			balance = account_balances.balance - EXCLUDED.total_withdrawn,
			total_withdrawn = account_balances.total_withdrawn + EXCLUDED.total_withdrawn,
			updated_block = EXCLUDED.updated_block
	`, account, token, amtStr, blockNum)
	return err
}

func pgUpsertDailyVolumeTx(ctx context.Context, tx *sql.Tx, ts uint64, token string, delta *big.Int) error {
	day := time.Unix(int64(ts), 0).UTC().Format("2006-01-02")
	_, err := tx.ExecContext(ctx, `
		INSERT INTO daily_volumes (day, token, volume, tx_count)
		VALUES ($1, $2, $3::NUMERIC(78,0), 1)
		ON CONFLICT(day, token) DO UPDATE SET
			volume = daily_volumes.volume + EXCLUDED.volume,
			tx_count = daily_volumes.tx_count + 1
	`, day, token, delta.String())
	return err
}

// RollbackToBlock deletes blocks and events strictly after ancestorBlock, rewinds
// the checkpoint, and replays derived tables from surviving raw events.
func (s *PostgresStore) RollbackToBlock(ctx context.Context, chainID string, ancestorBlock uint64, ancestorHash common.Hash, safeConfirmedBlock uint64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `DELETE FROM blocks WHERE block_number > $1`, ancestorBlock); err != nil {
		return fmt.Errorf("delete blocks > %d: %w", ancestorBlock, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM raw_events WHERE block_number > $1`, ancestorBlock); err != nil {
		return fmt.Errorf("delete raw_events > %d: %w", ancestorBlock, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM decode_errors WHERE block_number > $1`, ancestorBlock); err != nil {
		return fmt.Errorf("delete decode_errors > %d: %w", ancestorBlock, err)
	}

	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO checkpoints (id, chain_id, last_block, last_block_hash, updated_at)
		VALUES (1, $1, $2, $3, $4)
		ON CONFLICT(id) DO UPDATE SET
			last_block = EXCLUDED.last_block,
			last_block_hash = EXCLUDED.last_block_hash,
			updated_at = EXCLUDED.updated_at
	`, chainID, ancestorBlock, ancestorHash.Hex(), now); err != nil {
		return fmt.Errorf("rewind checkpoint: %w", err)
	}

	if err := s.replayDerivedStateTx(ctx, tx, safeConfirmedBlock, now); err != nil {
		return err
	}
	return tx.Commit()
}

// ReplayDerivedState clears all derived tables and recomputes them from raw_events.
func (s *PostgresStore) ReplayDerivedState(ctx context.Context, safeConfirmedBlock uint64) error {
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

func (s *PostgresStore) replayDerivedStateTx(ctx context.Context, tx *sql.Tx, safeConfirmedBlock uint64, now int64) error {
	for _, table := range []string{"account_balances", "daily_volumes", "withdrawals"} {
		if _, err := tx.ExecContext(ctx, `TRUNCATE TABLE `+table); err != nil {
			return fmt.Errorf("clear %s: %w", table, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE raw_events SET confirmed = FALSE`); err != nil {
		return fmt.Errorf("reset raw_events confirmed: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO withdrawals (tx_hash, log_index, account, token, amount, status, block_number, updated_at)
		SELECT
			tx_hash,
			log_index,
			CASE WHEN from_address <> '' THEN from_address ELSE to_address END,
			token_address,
			amount,
			'pending',
			block_number,
			$2
		FROM raw_events
		WHERE removed = FALSE
		  AND block_number > $1
		  AND LOWER(event_name) IN ('withdraw', 'withdrawn', 'withdrawal')
	`, safeConfirmedBlock, now); err != nil {
		return fmt.Errorf("reinsert pending withdrawals: %w", err)
	}

	return s.promoteAndApplyDerivedTx(ctx, tx, safeConfirmedBlock, now)
}

// QueryEvents queries indexed raw_events with filtering, sorting, and pagination.
func (s *PostgresStore) QueryEvents(ctx context.Context, q EventQuery) (PageResult[RawEventRecord], error) {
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
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	where = append(where, "removed = FALSE")
	if q.Address != "" {
		p := addArg(common.HexToAddress(q.Address).Hex())
		where = append(where, fmt.Sprintf("(from_address = %s OR to_address = %s)", p, p))
	}
	if q.ContractAddress != "" {
		p := addArg(common.HexToAddress(q.ContractAddress).Hex())
		where = append(where, "contract_address = "+p)
	}
	if q.EventName != "" {
		p := addArg(q.EventName)
		where = append(where, "event_name = "+p)
	}
	if q.TxHash != "" {
		p := addArg(common.HexToHash(q.TxHash).Hex())
		where = append(where, "tx_hash = "+p)
	}
	if q.FromBlock != nil {
		p := addArg(*q.FromBlock)
		where = append(where, "block_number >= "+p)
	}
	if q.ToBlock != nil {
		p := addArg(*q.ToBlock)
		where = append(where, "block_number <= "+p)
	}
	if q.FromTime != nil {
		p := addArg(*q.FromTime)
		where = append(where, "block_timestamp >= "+p)
	}
	if q.ToTime != nil {
		p := addArg(*q.ToTime)
		where = append(where, "block_timestamp <= "+p)
	}
	if q.ConfirmedOnly {
		where = append(where, "confirmed = TRUE")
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
	limitPh := addArg(q.PageSize)
	offsetPh := addArg(offset)

	querySQL := fmt.Sprintf(`
		SELECT id, block_number, block_hash, tx_hash, log_index, contract_address,
		       event_name, topic0, topics_json::TEXT, data_hex, decoded_json::TEXT,
		       from_address, to_address, amount::TEXT, removed, confirmed, block_timestamp, created_at
		FROM raw_events %s
		ORDER BY block_number %s, log_index %s
		LIMIT %s OFFSET %s
	`, whereClause, order, order, limitPh, offsetPh)

	rows, err := s.db.QueryContext(ctx, querySQL, args...)
	if err != nil {
		return PageResult[RawEventRecord]{}, err
	}
	defer rows.Close()

	var items []RawEventRecord
	for rows.Next() {
		var r RawEventRecord
		if err := rows.Scan(
			&r.ID, &r.BlockNumber, &r.BlockHash, &r.TxHash, &r.LogIndex, &r.ContractAddress,
			&r.EventName, &r.Topic0, &r.TopicsJSON, &r.DataHex, &r.DecodedJSON,
			&r.FromAddress, &r.ToAddress, &r.Amount, &r.Removed, &r.Confirmed, &r.BlockTimestamp, &r.CreatedAt,
		); err != nil {
			return PageResult[RawEventRecord]{}, err
		}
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
func (s *PostgresStore) GetAccountBalances(ctx context.Context, account, token string) ([]BalanceRecord, error) {
	var where []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if account != "" {
		where = append(where, "account = "+addArg(common.HexToAddress(account).Hex()))
	}
	if token != "" {
		where = append(where, "token = "+addArg(common.HexToAddress(token).Hex()))
	}
	q := `SELECT account, token, balance::TEXT, total_deposited::TEXT, total_withdrawn::TEXT, updated_block FROM account_balances`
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
		var r BalanceRecord
		if err := rows.Scan(&r.Account, &r.Token, &r.Balance, &r.TotalDeposited, &r.TotalWithdrawn, &r.UpdatedBlock); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// GetDailyVolumes returns derived daily volume records filtered by optional token and day range.
func (s *PostgresStore) GetDailyVolumes(ctx context.Context, token, fromDay, toDay string) ([]DailyVolumeRecord, error) {
	var where []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if token != "" {
		where = append(where, "token = "+addArg(common.HexToAddress(token).Hex()))
	}
	if fromDay != "" {
		where = append(where, "day >= "+addArg(fromDay))
	}
	if toDay != "" {
		where = append(where, "day <= "+addArg(toDay))
	}
	q := `SELECT day, token, volume::TEXT, tx_count FROM daily_volumes`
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
		var r DailyVolumeRecord
		if err := rows.Scan(&r.Day, &r.Token, &r.Volume, &r.TxCount); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// GetWithdrawals returns paginated withdrawal lifecycle records.
func (s *PostgresStore) GetWithdrawals(ctx context.Context, account, status string, page, pageSize int) (PageResult[WithdrawalRecord], error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}

	var where []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if account != "" {
		where = append(where, "account = "+addArg(common.HexToAddress(account).Hex()))
	}
	if status != "" {
		where = append(where, "status = "+addArg(status))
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
	limitPh := addArg(pageSize)
	offsetPh := addArg(offset)
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT tx_hash, log_index, account, token, amount::TEXT, status, block_number, updated_at
		FROM withdrawals %s
		ORDER BY block_number DESC, log_index DESC
		LIMIT %s OFFSET %s
	`, whereClause, limitPh, offsetPh), args...)
	if err != nil {
		return PageResult[WithdrawalRecord]{}, err
	}
	defer rows.Close()

	var items []WithdrawalRecord
	for rows.Next() {
		var r WithdrawalRecord
		if err := rows.Scan(&r.TxHash, &r.LogIndex, &r.Account, &r.Token, &r.Amount, &r.Status, &r.BlockNumber, &r.UpdatedAt); err != nil {
			return PageResult[WithdrawalRecord]{}, err
		}
		items = append(items, r)
	}
	return PageResult[WithdrawalRecord]{
		Items:    items,
		Total:    total,
		Page:     page,
		PageSize: pageSize,
	}, rows.Err()
}

// GetDecodeErrors returns all logged decode errors ordered by ID ascending.
func (s *PostgresStore) GetDecodeErrors(ctx context.Context) ([]DecodeErrorRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, block_number, tx_hash, log_index, contract_address, topic0, error_msg, raw_json::TEXT, created_at
		FROM decode_errors ORDER BY id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DecodeErrorRecord
	for rows.Next() {
		var r DecodeErrorRecord
		if err := rows.Scan(&r.ID, &r.BlockNumber, &r.TxHash, &r.LogIndex, &r.ContractAddress, &r.Topic0, &r.ErrorMsg, &r.RawJSON, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
