package ethrpc

import (
	"encoding/json"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto/kzg4844"
	"github.com/ethereum/go-ethereum/eth/tracers"
	"github.com/ethereum/go-ethereum/eth/tracers/logger"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/ethclient/gethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rpc"
)

// Type aliases re-exported from go-ethereum for caller convenience.
type (
	SimulateOptions     = ethclient.SimulateOptions
	SimulateBlock       = ethclient.SimulateBlock
	SimulateCallResult  = ethclient.SimulateCallResult
	SimulateBlockResult = ethclient.SimulateBlockResult
	CallError           = ethclient.CallError
	AccountProofResult  = gethclient.AccountResult
	StorageProofResult  = gethclient.StorageResult
	CallTracerConfig    = gethclient.CallTracerConfig
	CallFrame           = gethclient.CallFrame
	CallLog             = gethclient.CallLog
	OverrideAccount     = ethereum.OverrideAccount
	BlockOverrides      = ethereum.BlockOverrides
)

// BlockNumberOrHashByNumber creates a BlockNumberOrHash targeting a block number or tag.
func BlockNumberOrHashByNumber(nr rpc.BlockNumber) rpc.BlockNumberOrHash {
	return rpc.BlockNumberOrHashWithNumber(nr)
}

// BlockNumberOrHashByBigInt creates a BlockNumberOrHash from a *big.Int (nil means latest).
func BlockNumberOrHashByBigInt(nr *big.Int) rpc.BlockNumberOrHash {
	if nr == nil {
		return rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	}
	return rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(nr.Int64()))
}

// BlockNumberOrHashByHash creates a BlockNumberOrHash targeting a block hash.
func BlockNumberOrHashByHash(hash common.Hash, requireCanonical bool) rpc.BlockNumberOrHash {
	return rpc.BlockNumberOrHashWithHash(hash, requireCanonical)
}

// RPCTransaction represents a transaction formatted as returned by Ethereum JSON-RPC endpoints.
type RPCTransaction struct {
	BlockHash           *common.Hash                 `json:"blockHash"`
	BlockNumber         *hexutil.Big                 `json:"blockNumber"`
	BlockTimestamp      *hexutil.Uint64              `json:"blockTimestamp"`
	From                common.Address               `json:"from"`
	Gas                 hexutil.Uint64               `json:"gas"`
	GasPrice            *hexutil.Big                 `json:"gasPrice"`
	GasFeeCap           *hexutil.Big                 `json:"maxFeePerGas,omitempty"`
	GasTipCap           *hexutil.Big                 `json:"maxPriorityFeePerGas,omitempty"`
	MaxFeePerBlobGas    *hexutil.Big                 `json:"maxFeePerBlobGas,omitempty"`
	Hash                common.Hash                  `json:"hash"`
	Input               hexutil.Bytes                `json:"input"`
	Nonce               hexutil.Uint64               `json:"nonce"`
	To                  *common.Address              `json:"to"`
	TransactionIndex    *hexutil.Uint64              `json:"transactionIndex"`
	Value               *hexutil.Big                 `json:"value"`
	Type                hexutil.Uint64               `json:"type"`
	Accesses            *types.AccessList            `json:"accessList,omitempty"`
	ChainID             *hexutil.Big                 `json:"chainId,omitempty"`
	BlobVersionedHashes []common.Hash                `json:"blobVersionedHashes,omitempty"`
	AuthorizationList   []types.SetCodeAuthorization `json:"authorizationList,omitempty"`
	V                   *hexutil.Big                 `json:"v"`
	R                   *hexutil.Big                 `json:"r"`
	S                   *hexutil.Big                 `json:"s"`
	YParity             *hexutil.Uint64              `json:"yParity,omitempty"`
}

// TransactionArgs represents the arguments for eth_sendTransaction, eth_fillTransaction,
// eth_signTransaction, and eth_resend.
type TransactionArgs struct {
	From                 *common.Address              `json:"from,omitempty"`
	To                   *common.Address              `json:"to,omitempty"`
	Gas                  *hexutil.Uint64              `json:"gas,omitempty"`
	GasPrice             *hexutil.Big                 `json:"gasPrice,omitempty"`
	MaxFeePerGas         *hexutil.Big                 `json:"maxFeePerGas,omitempty"`
	MaxPriorityFeePerGas *hexutil.Big                 `json:"maxPriorityFeePerGas,omitempty"`
	Value                *hexutil.Big                 `json:"value,omitempty"`
	Nonce                *hexutil.Uint64              `json:"nonce,omitempty"`
	Data                 *hexutil.Bytes               `json:"data,omitempty"`
	Input                *hexutil.Bytes               `json:"input,omitempty"`
	AccessList           *types.AccessList            `json:"accessList,omitempty"`
	ChainID              *hexutil.Big                 `json:"chainId,omitempty"`
	BlobFeeCap           *hexutil.Big                 `json:"maxFeePerBlobGas,omitempty"`
	BlobHashes           []common.Hash                `json:"blobVersionedHashes,omitempty"`
	Blobs                []kzg4844.Blob               `json:"blobs,omitempty"`
	Commitments          []kzg4844.Commitment         `json:"commitments,omitempty"`
	Proofs               []kzg4844.Proof              `json:"proofs,omitempty"`
	AuthorizationList    []types.SetCodeAuthorization `json:"authorizationList,omitempty"`
}

// SignTransactionResult represents the result returned by eth_fillTransaction and eth_signTransaction.
type SignTransactionResult struct {
	Raw hexutil.Bytes      `json:"raw"`
	Tx  *types.Transaction `json:"tx"`
}

// ForkConfig describes a single fork entry returned by eth_config (EIP-7910).
type ForkConfig struct {
	ActivationTime  uint64                    `json:"activationTime"`
	BlobSchedule    *params.BlobConfig        `json:"blobSchedule"`
	ChainID         *hexutil.Big              `json:"chainId"`
	ForkID          hexutil.Bytes             `json:"forkId"`
	Precompiles     map[string]common.Address `json:"precompiles"`
	SystemContracts map[string]common.Address `json:"systemContracts"`
}

// ConfigResponse represents the response returned by eth_config (EIP-7910).
type ConfigResponse struct {
	Current *ForkConfig `json:"current"`
	Next    *ForkConfig `json:"next"`
	Last    *ForkConfig `json:"last"`
}

// TxPoolStatus represents the response of txpool_status.
type TxPoolStatus struct {
	Pending hexutil.Uint `json:"pending"`
	Queued  hexutil.Uint `json:"queued"`
}

// TxPoolContent represents the response of txpool_content.
type TxPoolContent struct {
	Pending map[string]map[string]*RPCTransaction `json:"pending"`
	Queued  map[string]map[string]*RPCTransaction `json:"queued"`
}

// TxPoolContentFrom represents the response of txpool_contentFrom.
type TxPoolContentFrom struct {
	Pending map[string]*RPCTransaction `json:"pending"`
	Queued  map[string]*RPCTransaction `json:"queued"`
}

// TxPoolInspect represents the response of txpool_inspect.
type TxPoolInspect struct {
	Pending map[string]map[string]string `json:"pending"`
	Queued  map[string]map[string]string `json:"queued"`
}

// TraceCallConfig configures debug_traceCall with optional state/block overrides and tx index.
type TraceCallConfig struct {
	tracers.TraceConfig
	StateOverrides map[common.Address]OverrideAccount `json:"stateOverrides,omitempty"`
	BlockOverrides *BlockOverrides                    `json:"blockOverrides,omitempty"`
	TxIndex        *hexutil.Uint                      `json:"txIndex,omitempty"`
}

// StdTraceConfig configures debug_standardTraceBlockToFile and debug_standardTraceBadBlockToFile.
type StdTraceConfig struct {
	logger.Config
	TxHash common.Hash `json:"txHash,omitempty"`
}

// TxTraceResult represents a single transaction trace result inside block trace responses.
type TxTraceResult struct {
	TxHash common.Hash `json:"txHash"`
	Result any         `json:"result,omitempty"`
	Error  string      `json:"error,omitempty"`
}

// BlockTraceResult represents a single block trace emitted by debug_subscribe("traceChain", ...).
type BlockTraceResult struct {
	Block  hexutil.Uint64   `json:"block"`
	Hash   common.Hash      `json:"hash"`
	Traces []*TxTraceResult `json:"traces"`
}

// BadBlockArgs represents an entry returned by debug_getBadBlocks.
type BadBlockArgs struct {
	Hash   common.Hash    `json:"hash"`
	Block  map[string]any `json:"block"`
	RLP    string         `json:"rlp"`
	Detail string         `json:"detail,omitempty"`
}

// StorageEntry represents a storage slot entry returned by debug_storageRangeAt.
type StorageEntry struct {
	Key   *common.Hash `json:"key"`
	Value common.Hash  `json:"value"`
}

// StorageRangeResult represents the response returned by debug_storageRangeAt.
type StorageRangeResult struct {
	Storage map[common.Hash]StorageEntry `json:"storage"`
	NextKey *common.Hash                 `json:"nextKey"`
}

// rpcTxWrapper decodes a *types.Transaction alongside its RPC metadata.
type rpcTxWrapper struct {
	tx          *types.Transaction
	BlockNumber *string `json:"blockNumber,omitempty"`
}

func (w *rpcTxWrapper) UnmarshalJSON(msg []byte) error {
	if err := json.Unmarshal(msg, &w.tx); err != nil {
		return err
	}
	type extra struct {
		BlockNumber *string `json:"blockNumber,omitempty"`
	}
	var e extra
	if err := json.Unmarshal(msg, &e); err != nil {
		return err
	}
	w.BlockNumber = e.BlockNumber
	return nil
}
