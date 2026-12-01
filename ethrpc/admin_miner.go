package ethrpc

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/rpc"
)

// GetNodeInfo calls admin_nodeInfo and returns information about the node.
func (c *Client) GetNodeInfo(ctx context.Context) (*p2p.NodeInfo, error) {
	return c.geth.GetNodeInfo(ctx)
}

// Peers calls admin_peers and returns connected P2P peers.
func (c *Client) Peers(ctx context.Context) ([]*p2p.PeerInfo, error) {
	var res []*p2p.PeerInfo
	err := c.rpc.CallContext(ctx, &res, "admin_peers")
	return res, err
}

// Datadir calls admin_datadir and returns the node's data directory path.
func (c *Client) Datadir(ctx context.Context) (string, error) {
	var res string
	err := c.rpc.CallContext(ctx, &res, "admin_datadir")
	return res, err
}

// AddPeer calls admin_addPeer to connect to a remote enode URL.
func (c *Client) AddPeer(ctx context.Context, url string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_addPeer", url)
	return ok, err
}

// RemovePeer calls admin_removePeer to disconnect from a remote enode URL.
func (c *Client) RemovePeer(ctx context.Context, url string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_removePeer", url)
	return ok, err
}

// AddTrustedPeer calls admin_addTrustedPeer.
func (c *Client) AddTrustedPeer(ctx context.Context, url string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_addTrustedPeer", url)
	return ok, err
}

// RemoveTrustedPeer calls admin_removeTrustedPeer.
func (c *Client) RemoveTrustedPeer(ctx context.Context, url string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_removeTrustedPeer", url)
	return ok, err
}

// SubscribePeerEvents subscribes to P2P peer events via admin_subscribe("peerEvents").
func (c *Client) SubscribePeerEvents(ctx context.Context, ch chan<- *p2p.PeerEvent) (*rpc.ClientSubscription, error) {
	return c.rpc.Subscribe(ctx, "admin", ch, "peerEvents")
}

// StartHTTP calls admin_startHTTP.
func (c *Client) StartHTTP(ctx context.Context, host *string, port *int, cors, apis, vhosts *string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_startHTTP", host, port, cors, apis, vhosts)
	return ok, err
}

// StopHTTP calls admin_stopHTTP.
func (c *Client) StopHTTP(ctx context.Context) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_stopHTTP")
	return ok, err
}

// StartRPC calls admin_startRPC.
func (c *Client) StartRPC(ctx context.Context, host *string, port *int, cors, apis, vhosts *string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_startRPC", host, port, cors, apis, vhosts)
	return ok, err
}

// StopRPC calls admin_stopRPC.
func (c *Client) StopRPC(ctx context.Context) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_stopRPC")
	return ok, err
}

// StartWS calls admin_startWS.
func (c *Client) StartWS(ctx context.Context, host *string, port *int, allowedOrigins, apis *string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_startWS", host, port, allowedOrigins, apis)
	return ok, err
}

// StopWS calls admin_stopWS.
func (c *Client) StopWS(ctx context.Context) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_stopWS")
	return ok, err
}

// ExportChain calls admin_exportChain.
func (c *Client) ExportChain(ctx context.Context, file string, first, last *uint64) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_exportChain", file, first, last)
	return ok, err
}

// ImportChain calls admin_importChain.
func (c *Client) ImportChain(ctx context.Context, file string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "admin_importChain", file)
	return ok, err
}

// SetExtra calls miner_setExtra.
func (c *Client) SetExtra(ctx context.Context, extra string) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "miner_setExtra", extra)
	return ok, err
}

// SetGasPrice calls miner_setGasPrice.
func (c *Client) SetGasPrice(ctx context.Context, gasPrice *big.Int) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "miner_setGasPrice", (*hexutil.Big)(gasPrice))
	return ok, err
}

// SetGasLimit calls miner_setGasLimit.
func (c *Client) SetGasLimit(ctx context.Context, gasLimit uint64) (bool, error) {
	var ok bool
	err := c.rpc.CallContext(ctx, &ok, "miner_setGasLimit", hexutil.Uint64(gasLimit))
	return ok, err
}
