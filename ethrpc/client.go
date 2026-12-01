// Package ethrpc provides a single, unified Go client wrapper over go-ethereum
// covering standard Ethereum JSON-RPC namespaces (eth, web3, net) as well as
// Geth management and debugging namespaces (txpool, debug, admin, miner) and
// raw/batch/subscription RPC calls.
package ethrpc

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/ethclient/gethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// Client wraps go-ethereum's rpc.Client, ethclient.Client, and gethclient.Client
// into a single unified entry point for all Ethereum JSON-RPC calls.
type Client struct {
	rpc  *rpc.Client
	eth  *ethclient.Client
	geth *gethclient.Client
}

// Dial connects to an Ethereum JSON-RPC endpoint (HTTP, WebSocket, or IPC).
func Dial(rawURL string) (*Client, error) {
	return DialContext(context.Background(), rawURL)
}

// DialContext connects to an Ethereum JSON-RPC endpoint with the given context.
func DialContext(ctx context.Context, rawURL string) (*Client, error) {
	c, err := rpc.DialContext(ctx, rawURL)
	if err != nil {
		return nil, err
	}
	return New(c), nil
}

// DialOptions connects to an Ethereum JSON-RPC endpoint with custom rpc.ClientOption values.
func DialOptions(ctx context.Context, rawURL string, options ...rpc.ClientOption) (*Client, error) {
	c, err := rpc.DialOptions(ctx, rawURL, options...)
	if err != nil {
		return nil, err
	}
	return New(c), nil
}

// New constructs a Client from an existing *rpc.Client.
func New(rpcClient *rpc.Client) *Client {
	return &Client{
		rpc:  rpcClient,
		eth:  ethclient.NewClient(rpcClient),
		geth: gethclient.New(rpcClient),
	}
}

// NewInProc constructs an in-process Client attached directly to an *rpc.Server.
func NewInProc(srv *rpc.Server) *Client {
	return New(rpc.DialInProc(srv))
}

// Close closes the underlying RPC connection.
func (c *Client) Close() {
	c.eth.Close()
}

// RPC returns the underlying *rpc.Client.
func (c *Client) RPC() *rpc.Client {
	return c.rpc
}

// Eth returns the underlying *ethclient.Client.
func (c *Client) Eth() *ethclient.Client {
	return c.eth
}

// Geth returns the underlying *gethclient.Client.
func (c *Client) Geth() *gethclient.Client {
	return c.geth
}

// SupportedModules invokes rpc_modules and returns the map of enabled RPC namespaces and versions.
func (c *Client) SupportedModules() (map[string]string, error) {
	return c.rpc.SupportedModules()
}

// Call executes an arbitrary JSON-RPC method call and decodes the response into result.
func (c *Client) Call(ctx context.Context, result any, method string, args ...any) error {
	return c.rpc.CallContext(ctx, result, method, args...)
}

// BatchCall executes multiple JSON-RPC calls in a single batch request.
func (c *Client) BatchCall(ctx context.Context, elems []rpc.BatchElem) error {
	return c.rpc.BatchCallContext(ctx, elems)
}

// Subscribe creates a pub/sub subscription under the specified RPC namespace (e.g. "eth", "admin", "debug").
func (c *Client) Subscribe(ctx context.Context, namespace string, channel any, args ...any) (*rpc.ClientSubscription, error) {
	return c.rpc.Subscribe(ctx, namespace, channel, args...)
}

// EthSubscribe creates a subscription under the "eth" namespace (eth_subscribe).
func (c *Client) EthSubscribe(ctx context.Context, channel any, args ...any) (*rpc.ClientSubscription, error) {
	return c.rpc.EthSubscribe(ctx, channel, args...)
}

// RevertErrorData extracts the ABI-encoded revert payload returned by eth_call or eth_estimateGas.
func RevertErrorData(err error) ([]byte, bool) {
	return ethclient.RevertErrorData(err)
}

func toBlockNumArg(number *big.Int) string {
	if number == nil {
		return "latest"
	}
	if number.Sign() >= 0 {
		return hexutil.EncodeBig(number)
	}
	if number.IsInt64() {
		return rpc.BlockNumber(number.Int64()).String()
	}
	return fmt.Sprintf("<invalid %d>", number)
}

func toCallArg(msg ethereum.CallMsg) map[string]any {
	arg := map[string]any{
		"from": msg.From,
		"to":   msg.To,
	}
	if len(msg.Data) > 0 {
		arg["input"] = hexutil.Bytes(msg.Data)
	}
	if msg.Value != nil {
		arg["value"] = (*hexutil.Big)(msg.Value)
	}
	if msg.Gas != 0 {
		arg["gas"] = hexutil.Uint64(msg.Gas)
	}
	if msg.GasPrice != nil {
		arg["gasPrice"] = (*hexutil.Big)(msg.GasPrice)
	}
	if msg.GasFeeCap != nil {
		arg["maxFeePerGas"] = (*hexutil.Big)(msg.GasFeeCap)
	}
	if msg.GasTipCap != nil {
		arg["maxPriorityFeePerGas"] = (*hexutil.Big)(msg.GasTipCap)
	}
	if msg.AccessList != nil {
		arg["accessList"] = msg.AccessList
	}
	if msg.BlobGasFeeCap != nil {
		arg["maxFeePerBlobGas"] = (*hexutil.Big)(msg.BlobGasFeeCap)
	}
	if msg.BlobHashes != nil {
		arg["blobVersionedHashes"] = msg.BlobHashes
	}
	if msg.AuthorizationList != nil {
		arg["authorizationList"] = msg.AuthorizationList
	}
	return arg
}

func toFilterArg(q ethereum.FilterQuery) (map[string]any, error) {
	arg := map[string]any{}
	if len(q.Addresses) > 0 {
		arg["address"] = q.Addresses
	}
	if q.Topics != nil {
		arg["topics"] = q.Topics
	}
	if q.BlockHash != nil {
		arg["blockHash"] = *q.BlockHash
		if q.FromBlock != nil || q.ToBlock != nil {
			return nil, errors.New("cannot specify both BlockHash and FromBlock/ToBlock")
		}
	} else {
		if q.FromBlock == nil {
			arg["fromBlock"] = "0x0"
		} else {
			arg["fromBlock"] = toBlockNumArg(q.FromBlock)
		}
		arg["toBlock"] = toBlockNumArg(q.ToBlock)
	}
	return arg, nil
}

// callNotFound calls an RPC method returning a pointer value and converts a JSON null response
// into ethereum.NotFound.
func callNotFound[T any](ctx context.Context, c *rpc.Client, method string, args ...any) (*T, error) {
	var res *T
	err := c.CallContext(ctx, &res, method, args...)
	if err == nil && res == nil {
		return nil, ethereum.NotFound
	}
	return res, err
}
