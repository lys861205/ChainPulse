package ethrpc

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient/gethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// Accounts calls eth_accounts and returns the addresses managed by the node.
func (c *Client) Accounts(ctx context.Context) ([]common.Address, error) {
	var res []common.Address
	err := c.rpc.CallContext(ctx, &res, "eth_accounts")
	return res, err
}

// BalanceAt calls eth_getBalance at the given block number (nil for latest).
func (c *Client) BalanceAt(ctx context.Context, account common.Address, blockNumber *big.Int) (*big.Int, error) {
	return c.eth.BalanceAt(ctx, account, blockNumber)
}

// BalanceAtHash calls eth_getBalance at the given block hash.
func (c *Client) BalanceAtHash(ctx context.Context, account common.Address, blockHash common.Hash) (*big.Int, error) {
	return c.eth.BalanceAtHash(ctx, account, blockHash)
}

// BalanceAtBlock calls eth_getBalance using a BlockNumberOrHash selector.
func (c *Client) BalanceAtBlock(ctx context.Context, account common.Address, blockNrOrHash rpc.BlockNumberOrHash) (*big.Int, error) {
	var res hexutil.Big
	err := c.rpc.CallContext(ctx, &res, "eth_getBalance", account, blockNrOrHash)
	return (*big.Int)(&res), err
}

// PendingBalanceAt calls eth_getBalance for the pending block.
func (c *Client) PendingBalanceAt(ctx context.Context, account common.Address) (*big.Int, error) {
	return c.eth.PendingBalanceAt(ctx, account)
}

// CodeAt calls eth_getCode at the given block number (nil for latest).
func (c *Client) CodeAt(ctx context.Context, account common.Address, blockNumber *big.Int) ([]byte, error) {
	return c.eth.CodeAt(ctx, account, blockNumber)
}

// CodeAtHash calls eth_getCode at the given block hash.
func (c *Client) CodeAtHash(ctx context.Context, account common.Address, blockHash common.Hash) ([]byte, error) {
	return c.eth.CodeAtHash(ctx, account, blockHash)
}

// CodeAtBlock calls eth_getCode using a BlockNumberOrHash selector.
func (c *Client) CodeAtBlock(ctx context.Context, account common.Address, blockNrOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "eth_getCode", account, blockNrOrHash)
	return res, err
}

// PendingCodeAt calls eth_getCode for the pending block.
func (c *Client) PendingCodeAt(ctx context.Context, account common.Address) ([]byte, error) {
	return c.eth.PendingCodeAt(ctx, account)
}

// StorageAt calls eth_getStorageAt at the given block number (nil for latest).
func (c *Client) StorageAt(ctx context.Context, account common.Address, key common.Hash, blockNumber *big.Int) ([]byte, error) {
	return c.eth.StorageAt(ctx, account, key, blockNumber)
}

// StorageAtHash calls eth_getStorageAt at the given block hash.
func (c *Client) StorageAtHash(ctx context.Context, account common.Address, key common.Hash, blockHash common.Hash) ([]byte, error) {
	return c.eth.StorageAtHash(ctx, account, key, blockHash)
}

// StorageAtBlock calls eth_getStorageAt using a BlockNumberOrHash selector.
func (c *Client) StorageAtBlock(ctx context.Context, account common.Address, key common.Hash, blockNrOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	var res hexutil.Bytes
	err := c.rpc.CallContext(ctx, &res, "eth_getStorageAt", account, key, blockNrOrHash)
	return res, err
}

// PendingStorageAt calls eth_getStorageAt for the pending block.
func (c *Client) PendingStorageAt(ctx context.Context, account common.Address, key common.Hash) ([]byte, error) {
	return c.eth.PendingStorageAt(ctx, account, key)
}

// StorageValues calls eth_getStorageValues to fetch multiple storage slots across multiple accounts.
func (c *Client) StorageValues(ctx context.Context, requests map[common.Address][]common.Hash, blockNrOrHash *rpc.BlockNumberOrHash) (map[common.Address][][]byte, error) {
	var raw map[common.Address][]hexutil.Bytes
	if err := c.rpc.CallContext(ctx, &raw, "eth_getStorageValues", requests, blockNrOrHash); err != nil {
		return nil, err
	}
	res := make(map[common.Address][][]byte, len(raw))
	for addr, vals := range raw {
		slots := make([][]byte, len(vals))
		for i, v := range vals {
			slots[i] = v
		}
		res[addr] = slots
	}
	return res, nil
}

// NonceAt calls eth_getTransactionCount at the given block number (nil for latest).
func (c *Client) NonceAt(ctx context.Context, account common.Address, blockNumber *big.Int) (uint64, error) {
	return c.eth.NonceAt(ctx, account, blockNumber)
}

// NonceAtHash calls eth_getTransactionCount at the given block hash.
func (c *Client) NonceAtHash(ctx context.Context, account common.Address, blockHash common.Hash) (uint64, error) {
	return c.eth.NonceAtHash(ctx, account, blockHash)
}

// NonceAtBlock calls eth_getTransactionCount using a BlockNumberOrHash selector.
func (c *Client) NonceAtBlock(ctx context.Context, account common.Address, blockNrOrHash rpc.BlockNumberOrHash) (uint64, error) {
	var res hexutil.Uint64
	err := c.rpc.CallContext(ctx, &res, "eth_getTransactionCount", account, blockNrOrHash)
	return uint64(res), err
}

// PendingNonceAt calls eth_getTransactionCount for the pending block.
func (c *Client) PendingNonceAt(ctx context.Context, account common.Address) (uint64, error) {
	return c.eth.PendingNonceAt(ctx, account)
}

// GetProof calls eth_getProof and returns the account and storage Merkle proofs.
func (c *Client) GetProof(ctx context.Context, account common.Address, keys []string, blockNumber *big.Int) (*gethclient.AccountResult, error) {
	return c.geth.GetProof(ctx, account, keys, blockNumber)
}

// GetProofAtBlock calls eth_getProof using a BlockNumberOrHash selector (nil defaults to latest).
func (c *Client) GetProofAtBlock(ctx context.Context, account common.Address, keys []string, blockNrOrHash *rpc.BlockNumberOrHash) (*gethclient.AccountResult, error) {
	if keys == nil {
		keys = []string{}
	}
	type storageResult struct {
		Key   string       `json:"key"`
		Value *hexutil.Big `json:"value"`
		Proof []string     `json:"proof"`
	}
	type accountResult struct {
		Address      common.Address  `json:"address"`
		AccountProof []string        `json:"accountProof"`
		Balance      *hexutil.Big    `json:"balance"`
		CodeHash     common.Hash     `json:"codeHash"`
		Nonce        hexutil.Uint64  `json:"nonce"`
		StorageHash  common.Hash     `json:"storageHash"`
		StorageProof []storageResult `json:"storageProof"`
	}
	var raw accountResult
	if err := c.rpc.CallContext(ctx, &raw, "eth_getProof", account, keys, blockNrOrHash); err != nil {
		return nil, err
	}
	storageProofs := make([]gethclient.StorageResult, len(raw.StorageProof))
	for i, st := range raw.StorageProof {
		storageProofs[i] = gethclient.StorageResult{
			Key:   st.Key,
			Value: st.Value.ToInt(),
			Proof: st.Proof,
		}
	}
	return &gethclient.AccountResult{
		Address:      raw.Address,
		AccountProof: raw.AccountProof,
		Balance:      raw.Balance.ToInt(),
		CodeHash:     raw.CodeHash,
		Nonce:        uint64(raw.Nonce),
		StorageHash:  raw.StorageHash,
		StorageProof: storageProofs,
	}, nil
}
