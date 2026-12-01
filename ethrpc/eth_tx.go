package ethrpc

import (
	"context"
	"errors"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// TransactionByHash calls eth_getTransactionByHash and returns the typed transaction and pending status.
func (c *Client) TransactionByHash(ctx context.Context, hash common.Hash) (tx *types.Transaction, isPending bool, err error) {
	return c.eth.TransactionByHash(ctx, hash)
}

// RPCTransactionByHash calls eth_getTransactionByHash and returns the full RPCTransaction metadata.
func (c *Client) RPCTransactionByHash(ctx context.Context, hash common.Hash) (*RPCTransaction, error) {
	return callNotFound[RPCTransaction](ctx, c.rpc, "eth_getTransactionByHash", hash)
}

// RawTransactionByHash calls eth_getRawTransactionByHash and returns the RLP/EIP-2718 encoded transaction bytes.
func (c *Client) RawTransactionByHash(ctx context.Context, hash common.Hash) ([]byte, error) {
	res, err := callNotFound[hexutil.Bytes](ctx, c.rpc, "eth_getRawTransactionByHash", hash)
	if err != nil {
		return nil, err
	}
	if len(*res) == 0 {
		return nil, ethereum.NotFound
	}
	return *res, nil
}

// TransactionInBlock calls eth_getTransactionByBlockHashAndIndex.
func (c *Client) TransactionInBlock(ctx context.Context, blockHash common.Hash, index uint) (*types.Transaction, error) {
	return c.eth.TransactionInBlock(ctx, blockHash, index)
}

// TransactionByBlockNumberAndIndex calls eth_getTransactionByBlockNumberAndIndex.
func (c *Client) TransactionByBlockNumberAndIndex(ctx context.Context, blockNr rpc.BlockNumber, index uint) (*types.Transaction, error) {
	w, err := callNotFound[rpcTxWrapper](ctx, c.rpc, "eth_getTransactionByBlockNumberAndIndex", blockNr, hexutil.Uint(index))
	if err != nil {
		return nil, err
	}
	if w.tx == nil {
		return nil, ethereum.NotFound
	}
	if _, r, _ := w.tx.RawSignatureValues(); r == nil {
		return nil, errors.New("server returned transaction without signature")
	}
	return w.tx, nil
}

// RawTransactionByBlockHashAndIndex calls eth_getRawTransactionByBlockHashAndIndex.
func (c *Client) RawTransactionByBlockHashAndIndex(ctx context.Context, blockHash common.Hash, index uint) ([]byte, error) {
	res, err := callNotFound[hexutil.Bytes](ctx, c.rpc, "eth_getRawTransactionByBlockHashAndIndex", blockHash, hexutil.Uint(index))
	if err != nil {
		return nil, err
	}
	if len(*res) == 0 {
		return nil, ethereum.NotFound
	}
	return *res, nil
}

// RawTransactionByBlockNumberAndIndex calls eth_getRawTransactionByBlockNumberAndIndex.
func (c *Client) RawTransactionByBlockNumberAndIndex(ctx context.Context, blockNr rpc.BlockNumber, index uint) ([]byte, error) {
	res, err := callNotFound[hexutil.Bytes](ctx, c.rpc, "eth_getRawTransactionByBlockNumberAndIndex", blockNr, hexutil.Uint(index))
	if err != nil {
		return nil, err
	}
	if len(*res) == 0 {
		return nil, ethereum.NotFound
	}
	return *res, nil
}

// TransactionSender retrieves the sender address of a mined transaction.
func (c *Client) TransactionSender(ctx context.Context, tx *types.Transaction, block common.Hash, index uint) (common.Address, error) {
	return c.eth.TransactionSender(ctx, tx, block, index)
}

// TransactionReceipt calls eth_getTransactionReceipt.
func (c *Client) TransactionReceipt(ctx context.Context, txHash common.Hash) (*types.Receipt, error) {
	return c.eth.TransactionReceipt(ctx, txHash)
}

// PendingTransactions calls eth_pendingTransactions and returns transactions currently in the pending pool.
func (c *Client) PendingTransactions(ctx context.Context) ([]*RPCTransaction, error) {
	var res []*RPCTransaction
	err := c.rpc.CallContext(ctx, &res, "eth_pendingTransactions")
	return res, err
}

// PendingTransactionCount calls eth_getBlockTransactionCountByNumber with "pending".
func (c *Client) PendingTransactionCount(ctx context.Context) (uint, error) {
	return c.eth.PendingTransactionCount(ctx)
}

// SendTransaction calls eth_sendRawTransaction to broadcast a signed transaction.
func (c *Client) SendTransaction(ctx context.Context, tx *types.Transaction) error {
	return c.eth.SendTransaction(ctx, tx)
}

// SendSignedTransaction calls eth_sendRawTransaction and returns the transaction hash reported by the node.
func (c *Client) SendSignedTransaction(ctx context.Context, tx *types.Transaction) (common.Hash, error) {
	data, err := tx.MarshalBinary()
	if err != nil {
		return common.Hash{}, err
	}
	return c.SendRawTransaction(ctx, data)
}

// SendRawTransaction calls eth_sendRawTransaction with raw RLP/EIP-2718 bytes and returns the transaction hash.
func (c *Client) SendRawTransaction(ctx context.Context, rawTx []byte) (common.Hash, error) {
	var hash common.Hash
	err := c.rpc.CallContext(ctx, &hash, "eth_sendRawTransaction", hexutil.Encode(rawTx))
	return hash, err
}

// SendTransactionSync calls eth_sendRawTransactionSync (EIP-7966) and waits for the receipt.
func (c *Client) SendTransactionSync(ctx context.Context, tx *types.Transaction, timeout *time.Duration) (*types.Receipt, error) {
	return c.eth.SendTransactionSync(ctx, tx, timeout)
}

// SendRawTransactionSync calls eth_sendRawTransactionSync (EIP-7966) with raw signed transaction bytes.
func (c *Client) SendRawTransactionSync(ctx context.Context, rawTx []byte, timeout *time.Duration) (*types.Receipt, error) {
	return c.eth.SendRawTransactionSync(ctx, rawTx, timeout)
}

// SendTransactionArgs calls eth_sendTransaction using a node-managed unlocked account.
func (c *Client) SendTransactionArgs(ctx context.Context, args TransactionArgs) (common.Hash, error) {
	var hash common.Hash
	err := c.rpc.CallContext(ctx, &hash, "eth_sendTransaction", args)
	return hash, err
}

// FillTransaction calls eth_fillTransaction to populate missing defaults on an unsigned transaction.
func (c *Client) FillTransaction(ctx context.Context, args TransactionArgs) (*SignTransactionResult, error) {
	var res SignTransactionResult
	if err := c.rpc.CallContext(ctx, &res, "eth_fillTransaction", args); err != nil {
		return nil, err
	}
	return &res, nil
}

// Sign calls eth_sign to sign data with a node-managed account.
func (c *Client) Sign(ctx context.Context, addr common.Address, data []byte) ([]byte, error) {
	var sig hexutil.Bytes
	err := c.rpc.CallContext(ctx, &sig, "eth_sign", addr, hexutil.Bytes(data))
	return sig, err
}

// SignTransaction calls eth_signTransaction to sign a transaction with a node-managed account.
func (c *Client) SignTransaction(ctx context.Context, args TransactionArgs) (*SignTransactionResult, error) {
	var res SignTransactionResult
	if err := c.rpc.CallContext(ctx, &res, "eth_signTransaction", args); err != nil {
		return nil, err
	}
	return &res, nil
}

// Resend calls eth_resend to re-submit a pending transaction with updated gas price and/or gas limit.
func (c *Client) Resend(ctx context.Context, sendArgs TransactionArgs, gasPrice *big.Int, gasLimit *uint64) (common.Hash, error) {
	var gp *hexutil.Big
	if gasPrice != nil {
		gp = (*hexutil.Big)(gasPrice)
	}
	var gl *hexutil.Uint64
	if gasLimit != nil {
		v := hexutil.Uint64(*gasLimit)
		gl = &v
	}
	var hash common.Hash
	err := c.rpc.CallContext(ctx, &hash, "eth_resend", sendArgs, gp, gl)
	return hash, err
}
