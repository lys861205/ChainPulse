package ethrpc

import (
	"context"
	"encoding/json"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// ChainID calls eth_chainId and returns the current chain ID.
func (c *Client) ChainID(ctx context.Context) (*big.Int, error) {
	return c.eth.ChainID(ctx)
}

// BlockNumber calls eth_blockNumber and returns the most recent block number.
func (c *Client) BlockNumber(ctx context.Context) (uint64, error) {
	return c.eth.BlockNumber(ctx)
}

// SyncProgress calls eth_syncing and returns sync progress, or nil when not syncing.
func (c *Client) SyncProgress(ctx context.Context) (*ethereum.SyncProgress, error) {
	return c.eth.SyncProgress(ctx)
}

// Config calls eth_config (EIP-7910) and returns the node's current/next/last fork configuration.
func (c *Client) Config(ctx context.Context) (*ConfigResponse, error) {
	var res ConfigResponse
	if err := c.rpc.CallContext(ctx, &res, "eth_config"); err != nil {
		return nil, err
	}
	return &res, nil
}

// HeaderByHash calls eth_getBlockByHash (fullTx=false) and returns the block header.
func (c *Client) HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error) {
	return c.eth.HeaderByHash(ctx, hash)
}

// HeaderByNumber calls eth_getBlockByNumber (fullTx=false) and returns the block header.
// If number is nil, the latest header is returned.
func (c *Client) HeaderByNumber(ctx context.Context, number *big.Int) (*types.Header, error) {
	return c.eth.HeaderByNumber(ctx, number)
}

// HeaderByTag calls eth_getBlockByNumber (fullTx=false) using an rpc.BlockNumber tag
// such as rpc.LatestBlockNumber, rpc.SafeBlockNumber, rpc.FinalizedBlockNumber, or rpc.EarliestBlockNumber.
func (c *Client) HeaderByTag(ctx context.Context, tag rpc.BlockNumber) (*types.Header, error) {
	return c.eth.HeaderByNumber(ctx, big.NewInt(tag.Int64()))
}

// BlockByHash calls eth_getBlockByHash (fullTx=true) and returns the full block.
func (c *Client) BlockByHash(ctx context.Context, hash common.Hash) (*types.Block, error) {
	return c.eth.BlockByHash(ctx, hash)
}

// BlockByNumber calls eth_getBlockByNumber (fullTx=true) and returns the full block.
// If number is nil, the latest block is returned.
func (c *Client) BlockByNumber(ctx context.Context, number *big.Int) (*types.Block, error) {
	return c.eth.BlockByNumber(ctx, number)
}

// BlockByTag calls eth_getBlockByNumber (fullTx=true) using an rpc.BlockNumber tag.
func (c *Client) BlockByTag(ctx context.Context, tag rpc.BlockNumber) (*types.Block, error) {
	return c.eth.BlockByNumber(ctx, big.NewInt(tag.Int64()))
}

// RawBlockJSONByHash calls eth_getBlockByHash and returns the raw JSON response.
func (c *Client) RawBlockJSONByHash(ctx context.Context, hash common.Hash, fullTx bool) (json.RawMessage, error) {
	var raw json.RawMessage
	err := c.rpc.CallContext(ctx, &raw, "eth_getBlockByHash", hash, fullTx)
	if err == nil && (len(raw) == 0 || string(raw) == "null") {
		return nil, ethereum.NotFound
	}
	return raw, err
}

// RawBlockJSONByNumber calls eth_getBlockByNumber and returns the raw JSON response.
func (c *Client) RawBlockJSONByNumber(ctx context.Context, tag rpc.BlockNumber, fullTx bool) (json.RawMessage, error) {
	var raw json.RawMessage
	err := c.rpc.CallContext(ctx, &raw, "eth_getBlockByNumber", tag, fullTx)
	if err == nil && (len(raw) == 0 || string(raw) == "null") {
		return nil, ethereum.NotFound
	}
	return raw, err
}

// BlockReceipts calls eth_getBlockReceipts and returns all receipts in the specified block.
func (c *Client) BlockReceipts(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) ([]*types.Receipt, error) {
	return c.eth.BlockReceipts(ctx, blockNrOrHash)
}

// BlockTransactionCountByHash calls eth_getBlockTransactionCountByHash.
func (c *Client) BlockTransactionCountByHash(ctx context.Context, blockHash common.Hash) (uint, error) {
	return c.eth.TransactionCount(ctx, blockHash)
}

// BlockTransactionCountByNumber calls eth_getBlockTransactionCountByNumber.
func (c *Client) BlockTransactionCountByNumber(ctx context.Context, blockNr rpc.BlockNumber) (uint, error) {
	res, err := callNotFound[hexutil.Uint](ctx, c.rpc, "eth_getBlockTransactionCountByNumber", blockNr)
	if err != nil {
		return 0, err
	}
	return uint(*res), nil
}

// UncleCountByBlockHash calls eth_getUncleCountByBlockHash.
func (c *Client) UncleCountByBlockHash(ctx context.Context, blockHash common.Hash) (uint, error) {
	res, err := callNotFound[hexutil.Uint](ctx, c.rpc, "eth_getUncleCountByBlockHash", blockHash)
	if err != nil {
		return 0, err
	}
	return uint(*res), nil
}

// UncleCountByBlockNumber calls eth_getUncleCountByBlockNumber.
func (c *Client) UncleCountByBlockNumber(ctx context.Context, blockNr rpc.BlockNumber) (uint, error) {
	res, err := callNotFound[hexutil.Uint](ctx, c.rpc, "eth_getUncleCountByBlockNumber", blockNr)
	if err != nil {
		return 0, err
	}
	return uint(*res), nil
}

// UncleByBlockHashAndIndex calls eth_getUncleByBlockHashAndIndex.
func (c *Client) UncleByBlockHashAndIndex(ctx context.Context, blockHash common.Hash, index uint) (*types.Header, error) {
	return callNotFound[types.Header](ctx, c.rpc, "eth_getUncleByBlockHashAndIndex", blockHash, hexutil.Uint(index))
}

// UncleByBlockNumberAndIndex calls eth_getUncleByBlockNumberAndIndex.
func (c *Client) UncleByBlockNumberAndIndex(ctx context.Context, blockNr rpc.BlockNumber, index uint) (*types.Header, error) {
	return callNotFound[types.Header](ctx, c.rpc, "eth_getUncleByBlockNumberAndIndex", blockNr, hexutil.Uint(index))
}
