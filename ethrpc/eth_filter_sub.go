package ethrpc

import (
	"context"
	"encoding/json"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// FilterLogs calls eth_getLogs for the given filter query.
func (c *Client) FilterLogs(ctx context.Context, q ethereum.FilterQuery) ([]types.Log, error) {
	return c.eth.FilterLogs(ctx, q)
}

// NewFilter calls eth_newFilter to install a stateful log filter on the node.
func (c *Client) NewFilter(ctx context.Context, q ethereum.FilterQuery) (rpc.ID, error) {
	arg, err := toFilterArg(q)
	if err != nil {
		return "", err
	}
	var id rpc.ID
	err = c.rpc.CallContext(ctx, &id, "eth_newFilter", arg)
	return id, err
}

// NewBlockFilter calls eth_newBlockFilter to install a new-block notification filter.
func (c *Client) NewBlockFilter(ctx context.Context) (rpc.ID, error) {
	var id rpc.ID
	err := c.rpc.CallContext(ctx, &id, "eth_newBlockFilter")
	return id, err
}

// NewPendingTransactionFilter calls eth_newPendingTransactionFilter.
// If fullTx is non-nil and true, GetFilterChanges returns full transaction objects instead of hashes.
func (c *Client) NewPendingTransactionFilter(ctx context.Context, fullTx *bool) (rpc.ID, error) {
	var id rpc.ID
	var err error
	if fullTx != nil {
		err = c.rpc.CallContext(ctx, &id, "eth_newPendingTransactionFilter", fullTx)
	} else {
		err = c.rpc.CallContext(ctx, &id, "eth_newPendingTransactionFilter")
	}
	return id, err
}

// UninstallFilter calls eth_uninstallFilter to remove a previously installed filter.
func (c *Client) UninstallFilter(ctx context.Context, id rpc.ID) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "eth_uninstallFilter", id)
	return ok, err
}

// GetFilterChanges calls eth_getFilterChanges and returns the raw JSON array of changes.
func (c *Client) GetFilterChanges(ctx context.Context, id rpc.ID) (json.RawMessage, error) {
	var raw json.RawMessage
	err := c.rpc.CallContext(ctx, &raw, "eth_getFilterChanges", id)
	return raw, err
}

// GetFilterLogChanges calls eth_getFilterChanges and decodes log entries (for eth_newFilter).
func (c *Client) GetFilterLogChanges(ctx context.Context, id rpc.ID) ([]types.Log, error) {
	var logs []types.Log
	err := c.rpc.CallContext(ctx, &logs, "eth_getFilterChanges", id)
	return logs, err
}

// GetFilterHashChanges calls eth_getFilterChanges and decodes hashes (for eth_newBlockFilter or hash pending tx filters).
func (c *Client) GetFilterHashChanges(ctx context.Context, id rpc.ID) ([]common.Hash, error) {
	var hashes []common.Hash
	err := c.rpc.CallContext(ctx, &hashes, "eth_getFilterChanges", id)
	return hashes, err
}

// GetFilterTransactionChanges calls eth_getFilterChanges and decodes full transactions (for fullTx=true pending tx filters).
func (c *Client) GetFilterTransactionChanges(ctx context.Context, id rpc.ID) ([]*RPCTransaction, error) {
	var txs []*RPCTransaction
	err := c.rpc.CallContext(ctx, &txs, "eth_getFilterChanges", id)
	return txs, err
}

// GetFilterLogs calls eth_getFilterLogs to retrieve all logs matching an installed filter.
func (c *Client) GetFilterLogs(ctx context.Context, id rpc.ID) ([]types.Log, error) {
	var logs []types.Log
	err := c.rpc.CallContext(ctx, &logs, "eth_getFilterLogs", id)
	return logs, err
}

// SubscribeNewHead subscribes to newHeads via eth_subscribe.
func (c *Client) SubscribeNewHead(ctx context.Context, ch chan<- *types.Header) (ethereum.Subscription, error) {
	return c.eth.SubscribeNewHead(ctx, ch)
}

// SubscribeFilterLogs subscribes to contract logs via eth_subscribe.
func (c *Client) SubscribeFilterLogs(ctx context.Context, q ethereum.FilterQuery, ch chan<- types.Log) (ethereum.Subscription, error) {
	return c.eth.SubscribeFilterLogs(ctx, q, ch)
}

// SubscribePendingTransactions subscribes to new pending transaction hashes via eth_subscribe.
func (c *Client) SubscribePendingTransactions(ctx context.Context, ch chan<- common.Hash) (*rpc.ClientSubscription, error) {
	return c.geth.SubscribePendingTransactions(ctx, ch)
}

// SubscribeFullPendingTransactions subscribes to full pending transactions via eth_subscribe.
func (c *Client) SubscribeFullPendingTransactions(ctx context.Context, ch chan<- *types.Transaction) (*rpc.ClientSubscription, error) {
	return c.geth.SubscribeFullPendingTransactions(ctx, ch)
}

// SubscribeTransactionReceipts subscribes to transactionReceipts via eth_subscribe.
func (c *Client) SubscribeTransactionReceipts(ctx context.Context, q *ethereum.TransactionReceiptsQuery, ch chan<- []*types.Receipt) (ethereum.Subscription, error) {
	return c.eth.SubscribeTransactionReceipts(ctx, q, ch)
}

// SubscribeSyncing subscribes to node sync status updates via eth_subscribe("syncing").
// Messages are either JSON `false` or a sync status object.
func (c *Client) SubscribeSyncing(ctx context.Context, ch chan<- json.RawMessage) (*rpc.ClientSubscription, error) {
	return c.rpc.EthSubscribe(ctx, ch, "syncing")
}
