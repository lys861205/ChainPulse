package ethrpc

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

// ClientVersion calls web3_clientVersion and returns the node's client version string.
func (c *Client) ClientVersion(ctx context.Context) (string, error) {
	var ver string
	err := c.rpc.CallContext(ctx, &ver, "web3_clientVersion")
	return ver, err
}

// Web3Sha3 calls web3_sha3 and returns the Keccak-256 hash of data computed by the node.
func (c *Client) Web3Sha3(ctx context.Context, data []byte) ([]byte, error) {
	var hash hexutil.Bytes
	err := c.rpc.CallContext(ctx, &hash, "web3_sha3", hexutil.Bytes(data))
	return hash, err
}

// NetVersion calls net_version and returns the raw network ID string.
func (c *Client) NetVersion(ctx context.Context) (string, error) {
	var ver string
	err := c.rpc.CallContext(ctx, &ver, "net_version")
	return ver, err
}

// NetworkID calls net_version and parses the network ID as *big.Int.
func (c *Client) NetworkID(ctx context.Context) (*big.Int, error) {
	return c.eth.NetworkID(ctx)
}

// NetListening calls net_listening and returns whether the node is actively listening for connections.
func (c *Client) NetListening(ctx context.Context) (bool, error) {
	var listening bool
	err := c.rpc.CallContext(ctx, &listening, "net_listening")
	return listening, err
}

// PeerCount calls net_peerCount and returns the number of connected peers.
func (c *Client) PeerCount(ctx context.Context) (uint64, error) {
	return c.eth.PeerCount(ctx)
}

// TxPoolStatus calls txpool_status and returns the count of pending and queued transactions.
func (c *Client) TxPoolStatus(ctx context.Context) (*TxPoolStatus, error) {
	var status TxPoolStatus
	if err := c.rpc.CallContext(ctx, &status, "txpool_status"); err != nil {
		return nil, err
	}
	return &status, nil
}

// TxPoolContent calls txpool_content and returns all pending and queued transactions in the pool.
func (c *Client) TxPoolContent(ctx context.Context) (*TxPoolContent, error) {
	var content TxPoolContent
	if err := c.rpc.CallContext(ctx, &content, "txpool_content"); err != nil {
		return nil, err
	}
	return &content, nil
}

// TxPoolContentFrom calls txpool_contentFrom and returns pooled transactions for a specific address.
func (c *Client) TxPoolContentFrom(ctx context.Context, addr common.Address) (*TxPoolContentFrom, error) {
	var content TxPoolContentFrom
	if err := c.rpc.CallContext(ctx, &content, "txpool_contentFrom", addr); err != nil {
		return nil, err
	}
	return &content, nil
}

// TxPoolInspect calls txpool_inspect and returns a textual summary of pooled transactions.
func (c *Client) TxPoolInspect(ctx context.Context) (*TxPoolInspect, error) {
	var inspect TxPoolInspect
	if err := c.rpc.CallContext(ctx, &inspect, "txpool_inspect"); err != nil {
		return nil, err
	}
	return &inspect, nil
}
