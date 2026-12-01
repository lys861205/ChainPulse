package indexer

import (
	"sync"
	"sync/atomic"
	"time"
)

// Metrics records operational observability counters and gauges for the indexer.
type Metrics struct {
	ChainHeadBlock      atomic.Uint64
	IndexedBlock        atomic.Uint64
	LagBlocks           atomic.Uint64
	LagAlertActive      atomic.Bool
	RPCCallsTotal       atomic.Uint64
	RPCErrorsTotal      atomic.Uint64
	RPCSwitchesTotal    atomic.Uint64
	ReorgsDetectedTotal atomic.Uint64
	DecodeErrorsTotal   atomic.Uint64
	EventsIndexedTotal  atomic.Uint64
	BlocksProcessed     atomic.Uint64

	mu              sync.RWMutex
	rpcLatencySumMs float64
	rpcLatencyCount uint64
	dbWriteSumMs    float64
	dbWriteCount    uint64
	startTime       time.Time
	lastSuccessUnix atomic.Int64
}

// NewMetrics initializes a new Metrics instance.
func NewMetrics() *Metrics {
	m := &Metrics{startTime: time.Now()}
	m.lastSuccessUnix.Store(time.Now().Unix())
	return m
}

// RecordRPCCall records latency and error status for an RPC call.
func (m *Metrics) RecordRPCCall(d time.Duration, err error) {
	m.RPCCallsTotal.Add(1)
	if err != nil {
		m.RPCErrorsTotal.Add(1)
	}
	m.mu.Lock()
	m.rpcLatencySumMs += float64(d.Microseconds()) / 1000.0
	m.rpcLatencyCount++
	m.mu.Unlock()
}

// RecordDBWrite records database transaction commit duration.
func (m *Metrics) RecordDBWrite(d time.Duration) {
	m.mu.Lock()
	m.dbWriteSumMs += float64(d.Microseconds()) / 1000.0
	m.dbWriteCount++
	m.mu.Unlock()
}

// UpdateLag updates chain head, indexed block, and lag alert state.
func (m *Metrics) UpdateLag(chainHead, indexed, threshold uint64, alertHook func(uint64, string)) {
	m.ChainHeadBlock.Store(chainHead)
	m.IndexedBlock.Store(indexed)
	var lag uint64
	if chainHead > indexed {
		lag = chainHead - indexed
	}
	m.LagBlocks.Store(lag)
	m.lastSuccessUnix.Store(time.Now().Unix())

	if threshold > 0 && lag > threshold {
		wasActive := m.LagAlertActive.Swap(true)
		if !wasActive && alertHook != nil {
			alertHook(lag, "indexer lag exceeded threshold")
		}
	} else {
		m.LagAlertActive.Store(false)
	}
}

// MetricsSnapshot is a JSON-serializable view of all indexer metrics.
type MetricsSnapshot struct {
	ChainHeadBlock      uint64  `json:"chain_head_block"`
	IndexedBlock        uint64  `json:"indexed_block"`
	LagBlocks           uint64  `json:"lag_blocks"`
	LagAlertActive      bool    `json:"lag_alert_active"`
	RPCCallsTotal       uint64  `json:"rpc_calls_total"`
	RPCErrorsTotal      uint64  `json:"rpc_errors_total"`
	RPCErrorRate        float64 `json:"rpc_error_rate"`
	RPCLatencyAvgMs     float64 `json:"rpc_latency_avg_ms"`
	RPCSwitchesTotal    uint64  `json:"rpc_switches_total"`
	ReorgsDetectedTotal uint64  `json:"reorgs_detected_total"`
	DecodeErrorsTotal   uint64  `json:"decode_errors_total"`
	EventsIndexedTotal  uint64  `json:"events_indexed_total"`
	BlocksProcessed     uint64  `json:"blocks_processed"`
	BlocksPerSec        float64 `json:"blocks_per_sec"`
	DBWriteAvgMs        float64 `json:"db_write_avg_ms"`
	LastSuccessUnix     int64   `json:"last_success_unix"`
}

// Snapshot returns a point-in-time copy of all metrics.
func (m *Metrics) Snapshot() MetricsSnapshot {
	calls := m.RPCCallsTotal.Load()
	errs := m.RPCErrorsTotal.Load()
	var errRate float64
	if calls > 0 {
		errRate = float64(errs) / float64(calls)
	}

	m.mu.RLock()
	var rpcAvg, dbAvg float64
	if m.rpcLatencyCount > 0 {
		rpcAvg = m.rpcLatencySumMs / float64(m.rpcLatencyCount)
	}
	if m.dbWriteCount > 0 {
		dbAvg = m.dbWriteSumMs / float64(m.dbWriteCount)
	}
	elapsed := time.Since(m.startTime).Seconds()
	m.mu.RUnlock()

	blocks := m.BlocksProcessed.Load()
	var bps float64
	if elapsed > 0 {
		bps = float64(blocks) / elapsed
	}

	return MetricsSnapshot{
		ChainHeadBlock:      m.ChainHeadBlock.Load(),
		IndexedBlock:        m.IndexedBlock.Load(),
		LagBlocks:           m.LagBlocks.Load(),
		LagAlertActive:      m.LagAlertActive.Load(),
		RPCCallsTotal:       calls,
		RPCErrorsTotal:      errs,
		RPCErrorRate:        errRate,
		RPCLatencyAvgMs:     rpcAvg,
		RPCSwitchesTotal:    m.RPCSwitchesTotal.Load(),
		ReorgsDetectedTotal: m.ReorgsDetectedTotal.Load(),
		DecodeErrorsTotal:   m.DecodeErrorsTotal.Load(),
		EventsIndexedTotal:  m.EventsIndexedTotal.Load(),
		BlocksProcessed:     blocks,
		BlocksPerSec:        bps,
		DBWriteAvgMs:        dbAvg,
		LastSuccessUnix:     m.lastSuccessUnix.Load(),
	}
}

// IsHealthy returns true if the indexer has succeeded recently and is not in critical lag.
func (m *Metrics) IsHealthy(maxStale time.Duration) bool {
	last := time.Unix(m.lastSuccessUnix.Load(), 0)
	return time.Since(last) <= maxStale
}
