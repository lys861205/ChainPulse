package indexer

import (
	"context"
	"encoding/json"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

type memRawEvent struct {
	record       RawEventRecord
	tokenAddress string
}

type memBalanceKey struct {
	account string
	token   string
}

type memDailyVolumeKey struct {
	day   string
	token string
}

type memTxLogKey struct {
	txHash   string
	logIndex uint
}

// MemoryStore is a thread-safe in-memory implementation of Storage.
// Useful for ephemeral instances, dry runs, and unit tests.
type MemoryStore struct {
	mu      sync.RWMutex
	metrics *Metrics

	checkpoint       Checkpoint
	blocks           map[uint64]BlockRecord
	events           []memRawEvent
	eventIndexByKey  map[memTxLogKey]int
	nextEventID      int64
	decodeErrors     []DecodeErrorRecord
	nextErrorID      int64
	watchedContracts map[common.Address]struct{}

	balances    map[memBalanceKey]BalanceRecord
	dailyVols   map[memDailyVolumeKey]DailyVolumeRecord
	withdrawals map[memTxLogKey]WithdrawalRecord
}

// NewMemoryStore constructs an empty in-memory Storage backend.
func NewMemoryStore(metrics *Metrics) *MemoryStore {
	return &MemoryStore{
		metrics:          metrics,
		blocks:           make(map[uint64]BlockRecord),
		eventIndexByKey:  make(map[memTxLogKey]int),
		watchedContracts: make(map[common.Address]struct{}),
		balances:         make(map[memBalanceKey]BalanceRecord),
		dailyVols:        make(map[memDailyVolumeKey]DailyVolumeRecord),
		withdrawals:      make(map[memTxLogKey]WithdrawalRecord),
	}
}

// Close implements Storage.
func (m *MemoryStore) Close() error {
	return nil
}

// GetCheckpoint returns the current checkpoint.
func (m *MemoryStore) GetCheckpoint(ctx context.Context) (Checkpoint, error) {
	if err := ctx.Err(); err != nil {
		return Checkpoint{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.checkpoint, nil
}

// GetBlockByNumber returns the stored canonical block record for blockNum.
func (m *MemoryStore) GetBlockByNumber(ctx context.Context, blockNum uint64) (*BlockRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.blocks[blockNum]
	if !ok {
		return nil, nil
	}
	cp := b
	return &cp, nil
}

// ListWatchedContracts returns all persisted watched contract addresses.
func (m *MemoryStore) ListWatchedContracts(ctx context.Context) ([]common.Address, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]common.Address, 0, len(m.watchedContracts))
	for addr := range m.watchedContracts {
		out = append(out, addr)
	}
	return out, nil
}

// CommitBatch persists blocks, events, decode errors, new contracts, derived updates,
// and the checkpoint atomically in memory.
func (m *MemoryStore) CommitBatch(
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
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().Unix()
	for _, b := range blocks {
		m.blocks[b.Number] = b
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
		txHash := ev.Raw.TxHash.Hex()
		key := memTxLogKey{txHash: txHash, logIndex: ev.Raw.Index}
		if _, exists := m.eventIndexByKey[key]; !exists {
			m.nextEventID++
			rec := RawEventRecord{
				ID:              m.nextEventID,
				BlockNumber:     ev.Raw.BlockNumber,
				BlockHash:       ev.Raw.BlockHash.Hex(),
				TxHash:          txHash,
				LogIndex:        ev.Raw.Index,
				ContractAddress: ev.ContractAddress.Hex(),
				EventName:       ev.EventName,
				Topic0:          topic0,
				TopicsJSON:      string(topicsJSON),
				DataHex:         hexutil.Encode(ev.Raw.Data),
				DecodedJSON:     string(decodedJSON),
				FromAddress:     ev.FromAddress,
				ToAddress:       ev.ToAddress,
				Amount:          amtStr,
				Removed:         ev.Raw.Removed,
				Confirmed:       false,
				BlockTimestamp:  ev.BlockTimestamp,
				CreatedAt:       now,
			}
			m.eventIndexByKey[key] = len(m.events)
			m.events = append(m.events, memRawEvent{
				record:       rec,
				tokenAddress: ev.TokenAddress,
			})
		}

		if isWithdrawEvent(ev.EventName) && !ev.Raw.Removed {
			account := ev.FromAddress
			if account == "" {
				account = ev.ToAddress
			}
			if _, exists := m.withdrawals[key]; !exists {
				m.withdrawals[key] = WithdrawalRecord{
					TxHash:      txHash,
					LogIndex:    ev.Raw.Index,
					Account:     account,
					Token:       ev.TokenAddress,
					Amount:      amtStr,
					Status:      "pending",
					BlockNumber: ev.Raw.BlockNumber,
					UpdatedAt:   now,
				}
			}
		}
	}

	for _, de := range decodeErrors {
		m.nextErrorID++
		de.ID = m.nextErrorID
		if de.CreatedAt == 0 {
			de.CreatedAt = now
		}
		m.decodeErrors = append(m.decodeErrors, de)
	}

	for _, addr := range newContracts {
		m.watchedContracts[addr] = struct{}{}
	}

	m.promoteAndApplyDerivedLocked(safeConfirmedBlock, now)

	m.checkpoint = Checkpoint{
		ChainID:       chainID,
		LastBlock:     checkpointBlock,
		LastBlockHash: checkpointHash.Hex(),
		Initialized:   true,
		UpdatedAt:     now,
	}

	if m.metrics != nil {
		m.metrics.RecordDBWrite(time.Since(start))
		m.metrics.BlocksProcessed.Add(uint64(len(blocks)))
		m.metrics.EventsIndexedTotal.Add(uint64(len(events)))
	}
	return nil
}

// RollbackToBlock deletes blocks and events strictly after ancestorBlock, rewinds
// the checkpoint, and replays derived tables from surviving raw events.
func (m *MemoryStore) RollbackToBlock(ctx context.Context, chainID string, ancestorBlock uint64, ancestorHash common.Hash, safeConfirmedBlock uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	for num := range m.blocks {
		if num > ancestorBlock {
			delete(m.blocks, num)
		}
	}

	keptEvents := make([]memRawEvent, 0, len(m.events))
	newIndex := make(map[memTxLogKey]int, len(m.events))
	for _, ev := range m.events {
		if ev.record.BlockNumber <= ancestorBlock {
			key := memTxLogKey{txHash: ev.record.TxHash, logIndex: ev.record.LogIndex}
			newIndex[key] = len(keptEvents)
			keptEvents = append(keptEvents, ev)
		}
	}
	m.events = keptEvents
	m.eventIndexByKey = newIndex

	keptErrs := make([]DecodeErrorRecord, 0, len(m.decodeErrors))
	for _, de := range m.decodeErrors {
		if de.BlockNumber <= ancestorBlock {
			keptErrs = append(keptErrs, de)
		}
	}
	m.decodeErrors = keptErrs

	now := time.Now().Unix()
	m.checkpoint = Checkpoint{
		ChainID:       chainID,
		LastBlock:     ancestorBlock,
		LastBlockHash: ancestorHash.Hex(),
		Initialized:   true,
		UpdatedAt:     now,
	}

	m.replayDerivedStateLocked(safeConfirmedBlock, now)
	return nil
}

// ReplayDerivedState clears all derived maps and recomputes them from surviving events.
func (m *MemoryStore) ReplayDerivedState(ctx context.Context, safeConfirmedBlock uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.replayDerivedStateLocked(safeConfirmedBlock, time.Now().Unix())
	return nil
}

func (m *MemoryStore) replayDerivedStateLocked(safeConfirmedBlock uint64, now int64) {
	m.balances = make(map[memBalanceKey]BalanceRecord)
	m.dailyVols = make(map[memDailyVolumeKey]DailyVolumeRecord)
	m.withdrawals = make(map[memTxLogKey]WithdrawalRecord)

	for i := range m.events {
		m.events[i].record.Confirmed = false
		ev := m.events[i]
		if !ev.record.Removed && ev.record.BlockNumber > safeConfirmedBlock && isWithdrawEvent(ev.record.EventName) {
			account := ev.record.FromAddress
			if account == "" {
				account = ev.record.ToAddress
			}
			key := memTxLogKey{txHash: ev.record.TxHash, logIndex: ev.record.LogIndex}
			m.withdrawals[key] = WithdrawalRecord{
				TxHash:      ev.record.TxHash,
				LogIndex:    ev.record.LogIndex,
				Account:     account,
				Token:       ev.tokenAddress,
				Amount:      ev.record.Amount,
				Status:      "pending",
				BlockNumber: ev.record.BlockNumber,
				UpdatedAt:   now,
			}
		}
	}

	m.promoteAndApplyDerivedLocked(safeConfirmedBlock, now)
}

func (m *MemoryStore) promoteAndApplyDerivedLocked(safeConfirmedBlock uint64, now int64) {
	var indices []int
	for i := range m.events {
		r := m.events[i].record
		if !r.Confirmed && !r.Removed && r.BlockNumber <= safeConfirmedBlock {
			indices = append(indices, i)
		}
	}

	sort.Slice(indices, func(a, b int) bool {
		ra := m.events[indices[a]].record
		rb := m.events[indices[b]].record
		if ra.BlockNumber != rb.BlockNumber {
			return ra.BlockNumber < rb.BlockNumber
		}
		return ra.LogIndex < rb.LogIndex
	})

	for _, idx := range indices {
		ev := &m.events[idx]
		r := &ev.record
		amt, ok := new(big.Int).SetString(r.Amount, 10)
		if !ok {
			amt = big.NewInt(0)
		}

		switch {
		case isDepositEvent(r.EventName):
			account := r.FromAddress
			if account == "" {
				account = r.ToAddress
			}
			if account != "" {
				m.upsertBalanceLocked(account, ev.tokenAddress, amt, true, r.BlockNumber)
			}
			m.upsertDailyVolumeLocked(r.BlockTimestamp, ev.tokenAddress, amt)

		case isWithdrawEvent(r.EventName):
			account := r.FromAddress
			if account == "" {
				account = r.ToAddress
			}
			if account != "" {
				m.upsertBalanceLocked(account, ev.tokenAddress, amt, false, r.BlockNumber)
			}
			key := memTxLogKey{txHash: r.TxHash, logIndex: r.LogIndex}
			m.withdrawals[key] = WithdrawalRecord{
				TxHash:      r.TxHash,
				LogIndex:    r.LogIndex,
				Account:     account,
				Token:       ev.tokenAddress,
				Amount:      amt.String(),
				Status:      "confirmed",
				BlockNumber: r.BlockNumber,
				UpdatedAt:   now,
			}
			m.upsertDailyVolumeLocked(r.BlockTimestamp, ev.tokenAddress, amt)

		case strings.EqualFold(r.EventName, "Transfer"):
			m.upsertDailyVolumeLocked(r.BlockTimestamp, ev.tokenAddress, amt)
		}

		r.Confirmed = true
	}
}

func (m *MemoryStore) upsertBalanceLocked(account, token string, delta *big.Int, isDeposit bool, blockNum uint64) {
	key := memBalanceKey{account: account, token: token}
	cur, exists := m.balances[key]

	bal := big.NewInt(0)
	dep := big.NewInt(0)
	wit := big.NewInt(0)
	if exists {
		if v, ok := new(big.Int).SetString(cur.Balance, 10); ok {
			bal = v
		}
		if v, ok := new(big.Int).SetString(cur.TotalDeposited, 10); ok {
			dep = v
		}
		if v, ok := new(big.Int).SetString(cur.TotalWithdrawn, 10); ok {
			wit = v
		}
	}

	if isDeposit {
		bal.Add(bal, delta)
		dep.Add(dep, delta)
	} else {
		bal.Sub(bal, delta)
		wit.Add(wit, delta)
	}

	m.balances[key] = BalanceRecord{
		Account:        account,
		Token:          token,
		Balance:        bal.String(),
		TotalDeposited: dep.String(),
		TotalWithdrawn: wit.String(),
		UpdatedBlock:   blockNum,
	}
}

func (m *MemoryStore) upsertDailyVolumeLocked(ts uint64, token string, delta *big.Int) {
	day := time.Unix(int64(ts), 0).UTC().Format("2006-01-02")
	key := memDailyVolumeKey{day: day, token: token}
	cur, exists := m.dailyVols[key]

	vol := big.NewInt(0)
	var count int64
	if exists {
		if v, ok := new(big.Int).SetString(cur.Volume, 10); ok {
			vol = v
		}
		count = cur.TxCount
	}
	vol.Add(vol, delta)
	count++

	m.dailyVols[key] = DailyVolumeRecord{
		Day:     day,
		Token:   token,
		Volume:  vol.String(),
		TxCount: count,
	}
}

// QueryEvents queries indexed raw events with filtering, sorting, and pagination.
func (m *MemoryStore) QueryEvents(ctx context.Context, q EventQuery) (PageResult[RawEventRecord], error) {
	if err := ctx.Err(); err != nil {
		return PageResult[RawEventRecord]{}, err
	}
	if q.Page <= 0 {
		q.Page = 1
	}
	if q.PageSize <= 0 {
		q.PageSize = 20
	}
	if q.PageSize > 200 {
		q.PageSize = 200
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	var addrFilter, contractFilter, txFilter string
	if q.Address != "" {
		addrFilter = common.HexToAddress(q.Address).Hex()
	}
	if q.ContractAddress != "" {
		contractFilter = common.HexToAddress(q.ContractAddress).Hex()
	}
	if q.TxHash != "" {
		txFilter = common.HexToHash(q.TxHash).Hex()
	}

	var matched []RawEventRecord
	for _, ev := range m.events {
		r := ev.record
		if r.Removed {
			continue
		}
		if addrFilter != "" && r.FromAddress != addrFilter && r.ToAddress != addrFilter {
			continue
		}
		if contractFilter != "" && r.ContractAddress != contractFilter {
			continue
		}
		if q.EventName != "" && r.EventName != q.EventName {
			continue
		}
		if txFilter != "" && r.TxHash != txFilter {
			continue
		}
		if q.FromBlock != nil && r.BlockNumber < *q.FromBlock {
			continue
		}
		if q.ToBlock != nil && r.BlockNumber > *q.ToBlock {
			continue
		}
		if q.FromTime != nil && r.BlockTimestamp < *q.FromTime {
			continue
		}
		if q.ToTime != nil && r.BlockTimestamp > *q.ToTime {
			continue
		}
		if q.ConfirmedOnly && !r.Confirmed {
			continue
		}
		matched = append(matched, r)
	}

	sort.Slice(matched, func(i, j int) bool {
		if q.SortAsc {
			if matched[i].BlockNumber != matched[j].BlockNumber {
				return matched[i].BlockNumber < matched[j].BlockNumber
			}
			return matched[i].LogIndex < matched[j].LogIndex
		}
		if matched[i].BlockNumber != matched[j].BlockNumber {
			return matched[i].BlockNumber > matched[j].BlockNumber
		}
		return matched[i].LogIndex > matched[j].LogIndex
	})

	total := int64(len(matched))
	start := (q.Page - 1) * q.PageSize
	if start >= len(matched) {
		return PageResult[RawEventRecord]{Total: total, Page: q.Page, PageSize: q.PageSize}, nil
	}
	end := start + q.PageSize
	if end > len(matched) {
		end = len(matched)
	}

	return PageResult[RawEventRecord]{
		Items:    matched[start:end],
		Total:    total,
		Page:     q.Page,
		PageSize: q.PageSize,
	}, nil
}

// GetAccountBalances returns derived balances filtered by optional account and token.
func (m *MemoryStore) GetAccountBalances(ctx context.Context, account, token string) ([]BalanceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var accFilter, tokFilter string
	if account != "" {
		accFilter = common.HexToAddress(account).Hex()
	}
	if token != "" {
		tokFilter = common.HexToAddress(token).Hex()
	}

	var out []BalanceRecord
	for _, b := range m.balances {
		if accFilter != "" && b.Account != accFilter {
			continue
		}
		if tokFilter != "" && b.Token != tokFilter {
			continue
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Account != out[j].Account {
			return out[i].Account < out[j].Account
		}
		return out[i].Token < out[j].Token
	})
	return out, nil
}

// GetDailyVolumes returns derived daily volume records filtered by optional token and day range.
func (m *MemoryStore) GetDailyVolumes(ctx context.Context, token, fromDay, toDay string) ([]DailyVolumeRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	var tokFilter string
	if token != "" {
		tokFilter = common.HexToAddress(token).Hex()
	}

	var out []DailyVolumeRecord
	for _, dv := range m.dailyVols {
		if tokFilter != "" && dv.Token != tokFilter {
			continue
		}
		if fromDay != "" && dv.Day < fromDay {
			continue
		}
		if toDay != "" && dv.Day > toDay {
			continue
		}
		out = append(out, dv)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Day != out[j].Day {
			return out[i].Day > out[j].Day
		}
		return out[i].Token < out[j].Token
	})
	return out, nil
}

// GetWithdrawals returns paginated withdrawal lifecycle records.
func (m *MemoryStore) GetWithdrawals(ctx context.Context, account, status string, page, pageSize int) (PageResult[WithdrawalRecord], error) {
	if err := ctx.Err(); err != nil {
		return PageResult[WithdrawalRecord]{}, err
	}
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 200 {
		pageSize = 200
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	var accFilter string
	if account != "" {
		accFilter = common.HexToAddress(account).Hex()
	}

	var matched []WithdrawalRecord
	for _, w := range m.withdrawals {
		if accFilter != "" && w.Account != accFilter {
			continue
		}
		if status != "" && w.Status != status {
			continue
		}
		matched = append(matched, w)
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].BlockNumber != matched[j].BlockNumber {
			return matched[i].BlockNumber > matched[j].BlockNumber
		}
		return matched[i].LogIndex > matched[j].LogIndex
	})

	total := int64(len(matched))
	start := (page - 1) * pageSize
	if start >= len(matched) {
		return PageResult[WithdrawalRecord]{Total: total, Page: page, PageSize: pageSize}, nil
	}
	end := start + pageSize
	if end > len(matched) {
		end = len(matched)
	}

	return PageResult[WithdrawalRecord]{
		Items:    matched[start:end],
		Total:    total,
		Page:     page,
		PageSize: pageSize,
	}, nil
}

// GetDecodeErrors returns all logged decode errors ordered by ID ascending.
func (m *MemoryStore) GetDecodeErrors(ctx context.Context) ([]DecodeErrorRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]DecodeErrorRecord, len(m.decodeErrors))
	copy(out, m.decodeErrors)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}
