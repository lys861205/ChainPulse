package ethrpc

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// CallContract calls eth_call at the given block number (nil for latest).
func (c *Client) CallContract(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) ([]byte, error) {
	return c.eth.CallContract(ctx, msg, blockNumber)
}

// CallContractAtHash calls eth_call at the given block hash.
func (c *Client) CallContractAtHash(ctx context.Context, msg ethereum.CallMsg, blockHash common.Hash) ([]byte, error) {
	return c.eth.CallContractAtHash(ctx, msg, blockHash)
}

// CallContractAtBlock calls eth_call using a BlockNumberOrHash selector.
func (c *Client) CallContractAtBlock(ctx context.Context, msg ethereum.CallMsg, blockNrOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	var res hexutil.Bytes
	if err := c.rpc.CallContext(ctx, &res, "eth_call", toCallArg(msg), blockNrOrHash); err != nil {
		return nil, err
	}
	return res, nil
}

// PendingCallContract calls eth_call against the pending state.
func (c *Client) PendingCallContract(ctx context.Context, msg ethereum.CallMsg) ([]byte, error) {
	return c.eth.PendingCallContract(ctx, msg)
}

// CallContractWithOverrides calls eth_call with state overrides.
func (c *Client) CallContractWithOverrides(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int, overrides map[common.Address]OverrideAccount) ([]byte, error) {
	var ptr *map[common.Address]OverrideAccount
	if overrides != nil {
		ptr = &overrides
	}
	return c.geth.CallContract(ctx, msg, blockNumber, ptr)
}

// CallContractWithBlockOverrides calls eth_call with both state and block header overrides.
func (c *Client) CallContractWithBlockOverrides(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int, overrides map[common.Address]OverrideAccount, blockOverrides BlockOverrides) ([]byte, error) {
	var ptr *map[common.Address]OverrideAccount
	if overrides != nil {
		ptr = &overrides
	}
	return c.geth.CallContractWithBlockOverrides(ctx, msg, blockNumber, ptr, blockOverrides)
}

// EstimateGas calls eth_estimateGas on the default block state.
func (c *Client) EstimateGas(ctx context.Context, msg ethereum.CallMsg) (uint64, error) {
	return c.eth.EstimateGas(ctx, msg)
}

// EstimateGasAtBlock calls eth_estimateGas at the given block number.
func (c *Client) EstimateGasAtBlock(ctx context.Context, msg ethereum.CallMsg, blockNumber *big.Int) (uint64, error) {
	return c.eth.EstimateGasAtBlock(ctx, msg, blockNumber)
}

// EstimateGasAtBlockHash calls eth_estimateGas at the given block hash.
func (c *Client) EstimateGasAtBlockHash(ctx context.Context, msg ethereum.CallMsg, blockHash common.Hash) (uint64, error) {
	return c.eth.EstimateGasAtBlockHash(ctx, msg, blockHash)
}

// EstimateGasWithOverrides calls eth_estimateGas with optional block selector, state overrides, and block overrides.
func (c *Client) EstimateGasWithOverrides(ctx context.Context, msg ethereum.CallMsg, blockNrOrHash *rpc.BlockNumberOrHash, overrides map[common.Address]OverrideAccount, blockOverrides *BlockOverrides) (uint64, error) {
	var res hexutil.Uint64
	args := []any{toCallArg(msg), blockNrOrHash}
	if overrides != nil || blockOverrides != nil {
		args = append(args, overrides)
		if blockOverrides != nil {
			args = append(args, blockOverrides)
		}
	}
	if err := c.rpc.CallContext(ctx, &res, "eth_estimateGas", args...); err != nil {
		return 0, err
	}
	return uint64(res), nil
}

// CreateAccessList calls eth_createAccessList on the pending state.
func (c *Client) CreateAccessList(ctx context.Context, msg ethereum.CallMsg) (*types.AccessList, uint64, string, error) {
	return c.geth.CreateAccessList(ctx, msg)
}

// CreateAccessListAtBlock calls eth_createAccessList with optional block selector and state overrides.
func (c *Client) CreateAccessListAtBlock(ctx context.Context, msg ethereum.CallMsg, blockNrOrHash *rpc.BlockNumberOrHash, overrides map[common.Address]OverrideAccount) (*types.AccessList, uint64, string, error) {
	type accessListResult struct {
		AccessList *types.AccessList `json:"accessList"`
		Error      string            `json:"error,omitempty"`
		GasUsed    hexutil.Uint64    `json:"gasUsed"`
	}
	var res accessListResult
	args := []any{toCallArg(msg)}
	if blockNrOrHash != nil || overrides != nil {
		args = append(args, blockNrOrHash)
		if overrides != nil {
			args = append(args, overrides)
		}
	}
	if err := c.rpc.CallContext(ctx, &res, "eth_createAccessList", args...); err != nil {
		return nil, 0, "", err
	}
	return res.AccessList, uint64(res.GasUsed), res.Error, nil
}

// SimulateV1 calls eth_simulateV1 to simulate multi-block transaction sequences.
func (c *Client) SimulateV1(ctx context.Context, opts SimulateOptions, blockNrOrHash *rpc.BlockNumberOrHash) ([]SimulateBlockResult, error) {
	return c.eth.SimulateV1(ctx, opts, blockNrOrHash)
}

// SuggestGasPrice calls eth_gasPrice and returns the suggested legacy gas price in wei.
func (c *Client) SuggestGasPrice(ctx context.Context) (*big.Int, error) {
	return c.eth.SuggestGasPrice(ctx)
}

// SuggestGasTipCap calls eth_maxPriorityFeePerGas and returns the suggested EIP-1559 priority fee.
func (c *Client) SuggestGasTipCap(ctx context.Context) (*big.Int, error) {
	return c.eth.SuggestGasTipCap(ctx)
}

// BlobBaseFee calls eth_blobBaseFee and returns the current EIP-4844 blob base fee.
func (c *Client) BlobBaseFee(ctx context.Context) (*big.Int, error) {
	return c.eth.BlobBaseFee(ctx)
}

// BaseFee calls eth_baseFee and returns the base fee for the next block.
func (c *Client) BaseFee(ctx context.Context) (*big.Int, error) {
	var res hexutil.Big
	if err := c.rpc.CallContext(ctx, &res, "eth_baseFee"); err != nil {
		return nil, err
	}
	return (*big.Int)(&res), nil
}

// FeeHistory calls eth_feeHistory to retrieve historical gas fee market data.
func (c *Client) FeeHistory(ctx context.Context, blockCount uint64, lastBlock *big.Int, rewardPercentiles []float64) (*ethereum.FeeHistory, error) {
	return c.eth.FeeHistory(ctx, blockCount, lastBlock, rewardPercentiles)
}
