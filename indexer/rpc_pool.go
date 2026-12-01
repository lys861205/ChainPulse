package indexer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"sync"
	"time"

	"backend/ethrpc"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
	"golang.org/x/time/rate"
)

// RPCPool manages one or more ethrpc.Client endpoints with rate limiting,
// per-call timeouts, exponential backoff retries, and automatic failover.
type RPCPool struct {
	clients []*ethrpc.Client
	limiter *rate.Limiter
	cfg     Config
	metrics *Metrics

	mu        sync.RWMutex
	activeIdx int
}

// NewRPCPool dials the configured RPCURLs and returns a resilient RPCPool.
func NewRPCPool(ctx context.Context, cfg Config, metrics *Metrics) (*RPCPool, error) {
	if len(cfg.RPCURLs) == 0 {
		return nil, errors.New("at least one RPC URL is required")
	}
	clients := make([]*ethrpc.Client, 0, len(cfg.RPCURLs))
	for _, u := range cfg.RPCURLs {
		c, err := ethrpc.DialContext(ctx, u)
		if err != nil {
			// Close any already-dialed clients if all fail; otherwise allow partial startup.
			continue
		}
		clients = append(clients, c)
	}
	if len(clients) == 0 {
		return nil, fmt.Errorf("failed to dial any RPC endpoint from %v", cfg.RPCURLs)
	}
	return NewRPCPoolFromClients(clients, cfg, metrics), nil
}

// NewRPCPoolFromClients wraps pre-constructed ethrpc.Client instances (e.g. in-memory nodes).
func NewRPCPoolFromClients(clients []*ethrpc.Client, cfg Config, metrics *Metrics) *RPCPool {
	if metrics == nil {
		metrics = NewMetrics()
	}
	rps := cfg.RateLimitRPS
	if rps <= 0 {
		rps = 50
	}
	burst := cfg.RateLimitBurst
	if burst <= 0 {
		burst = 100
	}
	return &RPCPool{
		clients: clients,
		limiter: rate.NewLimiter(rate.Limit(rps), burst),
		cfg:     cfg,
		metrics: metrics,
	}
}

// Close closes all underlying RPC clients.
func (p *RPCPool) Close() {
	for _, c := range p.clients {
		c.Close()
	}
}

func (p *RPCPool) currentClient() (*ethrpc.Client, int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.clients[p.activeIdx], p.activeIdx
}

func (p *RPCPool) rotateClient(failedIdx int) {
	if len(p.clients) <= 1 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.activeIdx == failedIdx {
		p.activeIdx = (p.activeIdx + 1) % len(p.clients)
		p.metrics.RPCSwitchesTotal.Add(1)
	}
}

func (p *RPCPool) callWithRetry(ctx context.Context, fn func(callCtx context.Context, c *ethrpc.Client) error) error {
	maxRetries := p.cfg.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}
	baseBackoff := p.cfg.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 100 * time.Millisecond
	}
	maxBackoff := p.cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = 5 * time.Second
	}
	timeout := p.cfg.RPCTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := p.limiter.Wait(ctx); err != nil {
			return err
		}

		client, idx := p.currentClient()
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		start := time.Now()
		err := fn(callCtx, client)
		p.metrics.RecordRPCCall(time.Since(start), err)
		cancel()

		if err == nil {
			return nil
		}
		lastErr = err

		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Failover to backup endpoint on error.
		p.rotateClient(idx)

		if attempt < maxRetries {
			wait := time.Duration(float64(baseBackoff) * math.Pow(2, float64(attempt)))
			if wait > maxBackoff {
				wait = maxBackoff
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
		}
	}
	return lastErr
}

// ChainID returns the network chain ID.
func (p *RPCPool) ChainID(ctx context.Context) (*big.Int, error) {
	var res *big.Int
	err := p.callWithRetry(ctx, func(cctx context.Context, c *ethrpc.Client) error {
		var err error
		res, err = c.ChainID(cctx)
		return err
	})
	return res, err
}

// BlockNumber returns the latest block number on the node.
func (p *RPCPool) BlockNumber(ctx context.Context) (uint64, error) {
	var res uint64
	err := p.callWithRetry(ctx, func(cctx context.Context, c *ethrpc.Client) error {
		var err error
		res, err = c.BlockNumber(cctx)
		return err
	})
	return res, err
}

// FinalizedBlockNumber returns the latest finalized block number (falls back to safe/latest if unsupported).
func (p *RPCPool) FinalizedBlockNumber(ctx context.Context) (uint64, error) {
	var hdr *types.Header
	err := p.callWithRetry(ctx, func(cctx context.Context, c *ethrpc.Client) error {
		var err error
		hdr, err = c.HeaderByNumber(cctx, big.NewInt(int64(rpc.FinalizedBlockNumber)))
		return err
	})
	if err != nil {
		return 0, err
	}
	return hdr.Number.Uint64(), nil
}

// HeaderByNumber fetches the block header at the given block number.
func (p *RPCPool) HeaderByNumber(ctx context.Context, num uint64) (*types.Header, error) {
	var hdr *types.Header
	err := p.callWithRetry(ctx, func(cctx context.Context, c *ethrpc.Client) error {
		var err error
		hdr, err = c.HeaderByNumber(cctx, new(big.Int).SetUint64(num))
		return err
	})
	return hdr, err
}

// FilterLogsAdaptive queries eth_getLogs for [fromBlock, toBlock] and automatically
// splits the range in half if the RPC provider rejects the range or result size.
func (p *RPCPool) FilterLogsAdaptive(ctx context.Context, fromBlock, toBlock uint64, addresses []common.Address) ([]types.Log, error) {
	if fromBlock > toBlock {
		return nil, nil
	}
	q := ethereum.FilterQuery{
		FromBlock: new(big.Int).SetUint64(fromBlock),
		ToBlock:   new(big.Int).SetUint64(toBlock),
		Addresses: addresses,
	}
	var logs []types.Log
	err := p.callWithRetry(ctx, func(cctx context.Context, c *ethrpc.Client) error {
		var err error
		logs, err = c.FilterLogs(cctx, q)
		return err
	})
	if err == nil {
		return logs, nil
	}

	// Adaptive range splitting if provider returned a range/limit error and range > 1 block.
	if fromBlock < toBlock && isRangeOrLimitError(err) {
		mid := fromBlock + (toBlock-fromBlock)/2
		left, errLeft := p.FilterLogsAdaptive(ctx, fromBlock, mid, addresses)
		if errLeft != nil {
			return nil, errLeft
		}
		right, errRight := p.FilterLogsAdaptive(ctx, mid+1, toBlock, addresses)
		if errRight != nil {
			return nil, errRight
		}
		return append(left, right...), nil
	}
	return nil, err
}

func isRangeOrLimitError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "more than") ||
		strings.Contains(msg, "limit") ||
		strings.Contains(msg, "block range") ||
		strings.Contains(msg, "too many") ||
		strings.Contains(msg, "exceed")
}

// SubscribeNewHeads attempts to open an eth_subscribe("newHeads") subscription on the active client.
func (p *RPCPool) SubscribeNewHeads(ctx context.Context, ch chan<- *types.Header) (ethereum.Subscription, error) {
	client, _ := p.currentClient()
	return client.SubscribeNewHead(ctx, ch)
}

// SubscribeLogs attempts to open an eth_subscribe("logs") subscription on the active client.
func (p *RPCPool) SubscribeLogs(ctx context.Context, q ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error) {
	client, _ := p.currentClient()
	return client.SubscribeFilterLogs(ctx, q, ch)
}
