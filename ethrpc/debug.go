package ethrpc

import (
	"context"
	"math/big"
	"runtime"
	"runtime/debug"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/stateless"
	"github.com/ethereum/go-ethereum/eth/tracers"
	"github.com/ethereum/go-ethereum/p2p/discover"
	"github.com/ethereum/go-ethereum/rpc"
)

// TraceTransaction calls debug_traceTransaction and returns the raw trace result.
func (c *Client) TraceTransaction(ctx context.Context, hash common.Hash, config *tracers.TraceConfig) (any, error) {
	return c.geth.TraceTransaction(ctx, hash, config)
}

// TraceTransactionWithCallTracer calls debug_traceTransaction using the callTracer and returns a typed CallFrame.
func (c *Client) TraceTransactionWithCallTracer(ctx context.Context, txHash common.Hash, config *CallTracerConfig) (*CallFrame, error) {
	return c.geth.TraceTransactionWithCallTracer(ctx, txHash, config)
}

// TraceCall calls debug_traceCall on a message call and returns the raw trace result.
func (c *Client) TraceCall(ctx context.Context, msg ethereum.CallMsg, blockNrOrHash rpc.BlockNumberOrHash, config *TraceCallConfig) (any, error) {
	var res any
	if err := c.rpc.CallContext(ctx, &res, "debug_traceCall", toCallArg(msg), blockNrOrHash, config); err != nil {
		return nil, err
	}
	return res, nil
}

// TraceCallWithCallTracer calls debug_traceCall using the callTracer and returns a typed CallFrame.
func (c *Client) TraceCallWithCallTracer(ctx context.Context, msg ethereum.CallMsg, blockNrOrHash rpc.BlockNumberOrHash, overrides map[common.Address]OverrideAccount, blockOverrides *BlockOverrides, config *CallTracerConfig) (*CallFrame, error) {
	return c.geth.TraceCallWithCallTracer(ctx, msg, blockNrOrHash, overrides, blockOverrides, config)
}

// TraceBlockByHash calls debug_traceBlockByHash and returns the raw trace array.
func (c *Client) TraceBlockByHash(ctx context.Context, hash common.Hash, config *tracers.TraceConfig) (any, error) {
	return c.geth.TraceBlock(ctx, hash, config)
}

// TraceBlockByNumber calls debug_traceBlockByNumber and returns per-transaction trace results.
func (c *Client) TraceBlockByNumber(ctx context.Context, blockNr rpc.BlockNumber, config *tracers.TraceConfig) ([]*TxTraceResult, error) {
	var res []*TxTraceResult
	err := c.rpc.CallContext(ctx, &res, "debug_traceBlockByNumber", blockNr, config)
	return res, err
}

// TraceBlockRaw calls debug_traceBlock on an RLP-encoded block.
func (c *Client) TraceBlockRaw(ctx context.Context, rlpBlock []byte, config *tracers.TraceConfig) ([]*TxTraceResult, error) {
	var res []*TxTraceResult
	err := c.rpc.CallContext(ctx, &res, "debug_traceBlock", hexutil.Bytes(rlpBlock), config)
	return res, err
}

// TraceBlockFromFile calls debug_traceBlockFromFile on a server-side RLP block file.
func (c *Client) TraceBlockFromFile(ctx context.Context, file string, config *tracers.TraceConfig) ([]*TxTraceResult, error) {
	var res []*TxTraceResult
	err := c.rpc.CallContext(ctx, &res, "debug_traceBlockFromFile", file, config)
	return res, err
}

// TraceBadBlock calls debug_traceBadBlock to trace a rejected block by hash.
func (c *Client) TraceBadBlock(ctx context.Context, hash common.Hash, config *tracers.TraceConfig) ([]*TxTraceResult, error) {
	var res []*TxTraceResult
	err := c.rpc.CallContext(ctx, &res, "debug_traceBadBlock", hash, config)
	return res, err
}

// SubscribeTraceChain subscribes to debug_traceChain via debug_subscribe.
func (c *Client) SubscribeTraceChain(ctx context.Context, start, end rpc.BlockNumber, config *tracers.TraceConfig, ch chan<- *BlockTraceResult) (*rpc.ClientSubscription, error) {
	return c.rpc.Subscribe(ctx, "debug", ch, "traceChain", start, end, config)
}

// StandardTraceBlockToFile calls debug_standardTraceBlockToFile and returns written file paths.
func (c *Client) StandardTraceBlockToFile(ctx context.Context, hash common.Hash, config *StdTraceConfig) ([]string, error) {
	var res []string
	err := c.rpc.CallContext(ctx, &res, "debug_standardTraceBlockToFile", hash, config)
	return res, err
}

// StandardTraceBadBlockToFile calls debug_standardTraceBadBlockToFile and returns written file paths.
func (c *Client) StandardTraceBadBlockToFile(ctx context.Context, hash common.Hash, config *StdTraceConfig) ([]string, error) {
	var res []string
	err := c.rpc.CallContext(ctx, &res, "debug_standardTraceBadBlockToFile", hash, config)
	return res, err
}

// IntermediateRoots calls debug_intermediateRoots and returns intermediate state roots of a block.
func (c *Client) IntermediateRoots(ctx context.Context, hash common.Hash, config *tracers.TraceConfig) ([]common.Hash, error) {
	var res []common.Hash
	err := c.rpc.CallContext(ctx, &res, "debug_intermediateRoots", hash, config)
	return res, err
}

// GetRawHeader calls debug_getRawHeader and returns the RLP-encoded block header.
func (c *Client) GetRawHeader(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_getRawHeader", blockNrOrHash)
	return res, err
}

// GetRawBlock calls debug_getRawBlock and returns the RLP-encoded block.
func (c *Client) GetRawBlock(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_getRawBlock", blockNrOrHash)
	return res, err
}

// GetRawReceipts calls debug_getRawReceipts and returns RLP-encoded receipts of a block.
func (c *Client) GetRawReceipts(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([][]byte, error) {
	var raw []hexutil.Bytes
	if err := c.rpc.CallContext(ctx, &raw, "debug_getRawReceipts", blockNrOrHash); err != nil {
		return nil, err
	}
	res := make([][]byte, len(raw))
	for i, r := range raw {
		res[i] = r
	}
	return res, nil
}

// GetRawTransaction calls debug_getRawTransaction and returns the RLP-encoded transaction.
func (c *Client) GetRawTransaction(ctx context.Context, hash common.Hash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_getRawTransaction", hash)
	return res, err
}

// PrintBlock calls debug_printBlock and returns a human-readable representation of the block.
func (c *Client) PrintBlock(ctx context.Context, number uint64) (string, error) {
	var res string
	err := c.rpc.CallContext(ctx, &res, "debug_printBlock", number)
	return res, err
}

// DumpBlock calls debug_dumpBlock and returns the full state dump at blockNr.
func (c *Client) DumpBlock(ctx context.Context, blockNr rpc.BlockNumber) (*state.Dump, error) {
	var res state.Dump
	if err := c.rpc.CallContext(ctx, &res, "debug_dumpBlock", blockNr); err != nil {
		return nil, err
	}
	return &res, nil
}

// AccountRange calls debug_accountRange to paginate through accounts in a block's state trie.
func (c *Client) AccountRange(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, start []byte, maxResults int, noCode, noStorage, incompletes bool) (*state.Dump, error) {
	var res state.Dump
	if err := c.rpc.CallContext(ctx, &res, "debug_accountRange", blockNrOrHash, hexutil.Bytes(start), maxResults, noCode, noStorage, incompletes); err != nil {
		return nil, err
	}
	return &res, nil
}

// StorageRangeAt calls debug_storageRangeAt to inspect contract storage slots at a given block and tx index.
func (c *Client) StorageRangeAt(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, txIndex int, contractAddr common.Address, keyStart []byte, maxResult int) (*StorageRangeResult, error) {
	var res StorageRangeResult
	if err := c.rpc.CallContext(ctx, &res, "debug_storageRangeAt", blockNrOrHash, txIndex, contractAddr, hexutil.Bytes(keyStart), maxResult); err != nil {
		return nil, err
	}
	return &res, nil
}

// GetModifiedAccountsByNumber calls debug_getModifiedAccountsByNumber.
func (c *Client) GetModifiedAccountsByNumber(ctx context.Context, startNum uint64, endNum *uint64) ([]common.Address, error) {
	var res []common.Address
	err := c.rpc.CallContext(ctx, &res, "debug_getModifiedAccountsByNumber", startNum, endNum)
	return res, err
}

// GetModifiedAccountsByHash calls debug_getModifiedAccountsByHash.
func (c *Client) GetModifiedAccountsByHash(ctx context.Context, startHash common.Hash, endHash *common.Hash) ([]common.Address, error) {
	var res []common.Address
	err := c.rpc.CallContext(ctx, &res, "debug_getModifiedAccountsByHash", startHash, endHash)
	return res, err
}

// GetAccessibleState calls debug_getAccessibleState.
func (c *Client) GetAccessibleState(ctx context.Context, from, to rpc.BlockNumber) (uint64, error) {
	var res uint64
	err := c.rpc.CallContext(ctx, &res, "debug_getAccessibleState", from, to)
	return res, err
}

// GetBadBlocks calls debug_getBadBlocks.
func (c *Client) GetBadBlocks(ctx context.Context, file *string) ([]*BadBlockArgs, error) {
	var res []*BadBlockArgs
	err := c.rpc.CallContext(ctx, &res, "debug_getBadBlocks", file)
	return res, err
}

// ExecutionWitness calls debug_executionWitness and returns the stateless execution witness for a block.
func (c *Client) ExecutionWitness(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (*stateless.ExtWitness, error) {
	var res stateless.ExtWitness
	if err := c.rpc.CallContext(ctx, &res, "debug_executionWitness", blockNrOrHash); err != nil {
		return nil, err
	}
	return &res, nil
}

// Preimage calls debug_preimage and returns the SHA3 preimage for hash if stored.
func (c *Client) Preimage(ctx context.Context, hash common.Hash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_preimage", hash)
	return res, err
}

// SetHead calls debug_setHead to rewind the local chain to block number.
func (c *Client) SetHead(ctx context.Context, number *big.Int) error {
	return c.geth.SetHead(ctx, number)
}

// ChaindbProperty calls debug_chaindbProperty.
func (c *Client) ChaindbProperty(ctx context.Context) (string, error) {
	var res string
	err := c.rpc.CallContext(ctx, &res, "debug_chaindbProperty")
	return res, err
}

// ChaindbCompact calls debug_chaindbCompact.
func (c *Client) ChaindbCompact(ctx context.Context) error {
	return c.rpc.CallContext(ctx, nil, "debug_chaindbCompact")
}

// DbGet calls debug_dbGet to read a raw key from the node's chain database.
func (c *Client) DbGet(ctx context.Context, key string) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_dbGet", key)
	return res, err
}

// DbAncient calls debug_dbAncient to read an item from the ancient freezer database.
func (c *Client) DbAncient(ctx context.Context, kind string, number uint64) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "debug_dbAncient", kind, number)
	return res, err
}

// DbAncients calls debug_dbAncients and returns the number of ancient items.
func (c *Client) DbAncients(ctx context.Context) (uint64, error) {
	var res uint64
	err := c.rpc.CallContext(ctx, &res, "debug_dbAncients")
	return res, err
}

// SetTrieFlushInterval calls debug_setTrieFlushInterval.
func (c *Client) SetTrieFlushInterval(ctx context.Context, interval string) error {
	return c.rpc.CallContext(ctx, nil, "debug_setTrieFlushInterval", interval)
}

// GetTrieFlushInterval calls debug_getTrieFlushInterval.
func (c *Client) GetTrieFlushInterval(ctx context.Context) (string, error) {
	var res string
	err := c.rpc.CallContext(ctx, &res, "debug_getTrieFlushInterval")
	return res, err
}

// ClearTxpool calls debug_clearTxpool.
func (c *Client) ClearTxpool(ctx context.Context) error {
	return c.rpc.CallContext(ctx, nil, "debug_clearTxpool")
}

// DebugSync calls debug_sync to trigger sync towards a target block hash.
func (c *Client) DebugSync(ctx context.Context, target common.Hash) error {
	return c.rpc.CallContext(ctx, nil, "debug_sync", target)
}

// GCStats calls debug_gcStats and returns the node's Go garbage collection stats.
func (c *Client) GCStats(ctx context.Context) (*debug.GCStats, error) {
	return c.geth.GCStats(ctx)
}

// MemStats calls debug_memStats and returns the node's Go runtime memory stats.
func (c *Client) MemStats(ctx context.Context) (*runtime.MemStats, error) {
	return c.geth.MemStats(ctx)
}

// FreeOSMemory calls debug_freeOSMemory.
func (c *Client) FreeOSMemory(ctx context.Context) error {
	return c.rpc.CallContext(ctx, nil, "debug_freeOSMemory")
}

// SetGCPercent calls debug_setGCPercent.
func (c *Client) SetGCPercent(ctx context.Context, v int) (int, error) {
	var res int
	err := c.rpc.CallContext(ctx, &res, "debug_setGCPercent", v)
	return res, err
}

// SetMemoryLimit calls debug_setMemoryLimit.
func (c *Client) SetMemoryLimit(ctx context.Context, limit int64) (int64, error) {
	var res int64
	err := c.rpc.CallContext(ctx, &res, "debug_setMemoryLimit", limit)
	return res, err
}

// Stacks calls debug_stacks and returns the node's goroutine stack traces.
func (c *Client) Stacks(ctx context.Context, filter *string) (string, error) {
	var res string
	err := c.rpc.CallContext(ctx, &res, "debug_stacks", filter)
	return res, err
}

// Verbosity calls debug_verbosity.
func (c *Client) Verbosity(ctx context.Context, level int) error {
	return c.rpc.CallContext(ctx, nil, "debug_verbosity", level)
}

// Vmodule calls debug_vmodule.
func (c *Client) Vmodule(ctx context.Context, pattern string) error {
	return c.rpc.CallContext(ctx, nil, "debug_vmodule", pattern)
}

// CPUProfile calls debug_cpuProfile.
func (c *Client) CPUProfile(ctx context.Context, file string, nsec uint) error {
	return c.rpc.CallContext(ctx, nil, "debug_cpuProfile", file, nsec)
}

// StartCPUProfile calls debug_startCPUProfile.
func (c *Client) StartCPUProfile(ctx context.Context, file string) error {
	return c.rpc.CallContext(ctx, nil, "debug_startCPUProfile", file)
}

// StopCPUProfile calls debug_stopCPUProfile.
func (c *Client) StopCPUProfile(ctx context.Context) error {
	return c.rpc.CallContext(ctx, nil, "debug_stopCPUProfile")
}

// GoTrace calls debug_goTrace.
func (c *Client) GoTrace(ctx context.Context, file string, nsec uint) error {
	return c.rpc.CallContext(ctx, nil, "debug_goTrace", file, nsec)
}

// BlockProfile calls debug_blockProfile.
func (c *Client) BlockProfile(ctx context.Context, file string, nsec uint) error {
	return c.rpc.CallContext(ctx, nil, "debug_blockProfile", file, nsec)
}

// SetBlockProfileRate calls debug_setBlockProfileRate.
func (c *Client) SetBlockProfileRate(ctx context.Context, rate int) error {
	return c.rpc.CallContext(ctx, nil, "debug_setBlockProfileRate", rate)
}

// WriteBlockProfile calls debug_writeBlockProfile.
func (c *Client) WriteBlockProfile(ctx context.Context, file string) error {
	return c.rpc.CallContext(ctx, nil, "debug_writeBlockProfile", file)
}

// MutexProfile calls debug_mutexProfile.
func (c *Client) MutexProfile(ctx context.Context, file string, nsec uint) error {
	return c.rpc.CallContext(ctx, nil, "debug_mutexProfile", file, nsec)
}

// SetMutexProfileFraction calls debug_setMutexProfileFraction.
func (c *Client) SetMutexProfileFraction(ctx context.Context, rate int) error {
	return c.rpc.CallContext(ctx, nil, "debug_setMutexProfileFraction", rate)
}

// WriteMutexProfile calls debug_writeMutexProfile.
func (c *Client) WriteMutexProfile(ctx context.Context, file string) error {
	return c.rpc.CallContext(ctx, nil, "debug_writeMutexProfile", file)
}

// WriteMemProfile calls debug_writeMemProfile.
func (c *Client) WriteMemProfile(ctx context.Context, file string) error {
	return c.rpc.CallContext(ctx, nil, "debug_writeMemProfile", file)
}

// DiscoveryV4Table calls debug_discoveryV4Table.
func (c *Client) DiscoveryV4Table(ctx context.Context) ([][]discover.BucketNode, error) {
	var res [][]discover.BucketNode
	err := c.rpc.CallContext(ctx, &res, "debug_discoveryV4Table")
	return res, err
}
