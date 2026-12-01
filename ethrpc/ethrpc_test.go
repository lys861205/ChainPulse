package ethrpc_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"backend/ethrpc"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth"
	"github.com/ethereum/go-ethereum/eth/catalyst"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/eth/filters"
	"github.com/ethereum/go-ethereum/eth/tracers"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rpc"
)

// simChain wraps an in-memory Geth node + simulated beacon + ethrpc.Client.
type simChain struct {
	node   *node.Node
	beacon *catalyst.SimulatedBeacon
	client *ethrpc.Client
	key1   *ecdsa.PrivateKey
	addr1  common.Address
	key2   *ecdsa.PrivateKey
	addr2  common.Address
}

func newSimChain(t *testing.T) *simChain {
	t.Helper()

	key1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key1: %v", err)
	}
	key2, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key2: %v", err)
	}
	addr1 := crypto.PubkeyToAddress(key1.PublicKey)
	addr2 := crypto.PubkeyToAddress(key2.PublicKey)

	alloc := core.SystemContractAllocs()
	hundredEth := new(big.Int).Mul(big.NewInt(100), big.NewInt(params.Ether))
	maps.Copy(alloc, types.GenesisAlloc{
		addr1: {Balance: hundredEth},
		addr2: {Balance: hundredEth},
	})

	nodeConf := node.DefaultConfig
	nodeConf.DataDir = ""
	nodeConf.P2P = p2p.Config{NoDiscovery: true}

	ethConf := ethconfig.Defaults
	ethConf.Genesis = &core.Genesis{
		Config:   params.AllDevChainProtocolChanges,
		GasLimit: ethconfig.Defaults.Miner.GasCeil,
		Alloc:    alloc,
	}
	ethConf.SyncMode = ethconfig.FullSync
	ethConf.TxPool.NoLocals = true
	ethConf.LogNoHistory = true

	stack, err := node.New(&nodeConf)
	if err != nil {
		t.Fatalf("node.New: %v", err)
	}

	backend, err := eth.New(stack, &ethConf)
	if err != nil {
		t.Fatalf("eth.New: %v", err)
	}

	filterSystem := filters.NewFilterSystem(backend.APIBackend, filters.Config{})
	stack.RegisterAPIs([]rpc.API{{
		Namespace: "eth",
		Service:   filters.NewFilterAPI(filterSystem),
	}})
	// Register the tracers package debug APIs (debug_traceTransaction, debug_traceBlock, etc.)
	stack.RegisterAPIs(tracers.APIs(backend.APIBackend))

	if err := stack.Start(); err != nil {
		t.Fatalf("stack.Start: %v", err)
	}

	beacon, err := catalyst.NewSimulatedBeacon(0, common.Address{}, backend)
	if err != nil {
		_ = stack.Close()
		t.Fatalf("NewSimulatedBeacon: %v", err)
	}
	if err := beacon.Fork(backend.BlockChain().GetCanonicalHash(0)); err != nil {
		_ = beacon.Stop()
		_ = stack.Close()
		t.Fatalf("beacon.Fork: %v", err)
	}

	client := ethrpc.New(stack.Attach())
	t.Cleanup(func() {
		client.Close()
		_ = beacon.Stop()
		_ = stack.Close()
	})

	return &simChain{
		node:   stack,
		beacon: beacon,
		client: client,
		key1:   key1,
		addr1:  addr1,
		key2:   key2,
		addr2:  addr2,
	}
}

func (s *simChain) signTx(t *testing.T, key *ecdsa.PrivateKey, tx *types.Transaction) *types.Transaction {
	t.Helper()
	signer := types.LatestSignerForChainID(params.AllDevChainProtocolChanges.ChainID)
	signed, err := types.SignTx(tx, signer, key)
	if err != nil {
		t.Fatalf("sign tx: %v", err)
	}
	return signed
}

// buildTestContractInitCode returns EVM initcode that:
//   - On deploy: writes 0x1234 to storage slot 0 and returns runtime code.
//   - On call with empty data: returns slot 0 (32 bytes).
//   - On call with 0x01 || <32-byte value>: sets slot 0 = value, emits LOG1(topic=0xaa..aa), returns value.
//   - On call with 0x02: reverts with 0xdeadbeef.
func buildTestContractInitCode() ([]byte, common.Hash) {
	topic := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	runtimeHex := "3615605a5760003560001a806001146023575063deadbeef60e01b60005260046000fd5b50600135806000556000527f" +
		hex.EncodeToString(topic.Bytes()) +
		"60206000a160206000f35b60005460005260206000f3"
	initHex := "6112346000556066601260003960666000f3" + runtimeHex
	code, err := hex.DecodeString(initHex)
	if err != nil {
		panic(err)
	}
	return code, topic
}

func TestAllBlockchainRPCMethods(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sim := newSimChain(t)
	c := sim.client

	// 1. SupportedModules & underlying accessors
	mods, err := c.SupportedModules()
	if err != nil {
		t.Fatalf("SupportedModules: %v", err)
	}
	if _, ok := mods["eth"]; !ok {
		t.Fatalf("expected eth module in %v", mods)
	}
	if c.RPC() == nil || c.Eth() == nil || c.Geth() == nil {
		t.Fatal("expected non-nil underlying clients")
	}

	// 2. web3_*
	ver, err := c.ClientVersion(ctx)
	if err != nil || ver == "" {
		t.Fatalf("ClientVersion: ver=%q err=%v", ver, err)
	}
	sha, err := c.Web3Sha3(ctx, []byte("hello"))
	if err != nil || !bytes.Equal(sha, crypto.Keccak256([]byte("hello"))) {
		t.Fatalf("Web3Sha3 mismatch: got %x err=%v", sha, err)
	}

	// 3. net_*
	netVer, err := c.NetVersion(ctx)
	if err != nil || netVer != "1337" {
		t.Fatalf("NetVersion: got %q err=%v", netVer, err)
	}
	netID, err := c.NetworkID(ctx)
	if err != nil || netID.Cmp(big.NewInt(1337)) != 0 {
		t.Fatalf("NetworkID: got %v err=%v", netID, err)
	}
	listening, err := c.NetListening(ctx)
	if err != nil || !listening {
		t.Fatalf("NetListening: got %v err=%v", listening, err)
	}
	peers, err := c.PeerCount(ctx)
	if err != nil {
		t.Fatalf("PeerCount: %v", err)
	}
	_ = peers

	// 4. Generic Call & BatchCall
	var rawChainID hexutil.Big
	if err := c.Call(ctx, &rawChainID, "eth_chainId"); err != nil {
		t.Fatalf("Call eth_chainId: %v", err)
	}
	var batchChainID hexutil.Big
	var batchBlockNum hexutil.Uint64
	if err := c.BatchCall(ctx, []rpc.BatchElem{
		{Method: "eth_chainId", Result: &batchChainID},
		{Method: "eth_blockNumber", Result: &batchBlockNum},
	}); err != nil {
		t.Fatalf("BatchCall: %v", err)
	}

	// 5. eth_* chain & fee market basics
	chainID, err := c.ChainID(ctx)
	if err != nil || chainID.Cmp(big.NewInt(1337)) != 0 {
		t.Fatalf("ChainID: got %v err=%v", chainID, err)
	}
	blockNum, err := c.BlockNumber(ctx)
	if err != nil {
		t.Fatalf("BlockNumber: %v", err)
	}
	syncProg, err := c.SyncProgress(ctx)
	if err != nil {
		t.Fatalf("SyncProgress: err=%v", err)
	}
	_ = syncProg
	cfgResp, err := c.Config(ctx)
	if err != nil || cfgResp == nil || cfgResp.Current == nil {
		t.Fatalf("Config: got %+v err=%v", cfgResp, err)
	}
	gasPrice, err := c.SuggestGasPrice(ctx)
	if err != nil || gasPrice.Sign() <= 0 {
		t.Fatalf("SuggestGasPrice: got %v err=%v", gasPrice, err)
	}
	tipCap, err := c.SuggestGasTipCap(ctx)
	if err != nil || tipCap.Sign() < 0 {
		t.Fatalf("SuggestGasTipCap: got %v err=%v", tipCap, err)
	}
	blobBaseFee, err := c.BlobBaseFee(ctx)
	if err != nil || blobBaseFee.Sign() <= 0 {
		t.Fatalf("BlobBaseFee: got %v err=%v", blobBaseFee, err)
	}
	baseFee, err := c.BaseFee(ctx)
	if err != nil || baseFee.Sign() <= 0 {
		t.Fatalf("BaseFee: got %v err=%v", baseFee, err)
	}

	// 6. Subscriptions (eth_subscribe) & filters setup before mining
	headCh := make(chan *types.Header, 8)
	headSub, err := c.SubscribeNewHead(ctx, headCh)
	if err != nil {
		t.Fatalf("SubscribeNewHead: %v", err)
	}
	defer headSub.Unsubscribe()

	pendingHashCh := make(chan common.Hash, 16)
	pendingHashSub, err := c.SubscribePendingTransactions(ctx, pendingHashCh)
	if err != nil {
		t.Fatalf("SubscribePendingTransactions: %v", err)
	}
	defer pendingHashSub.Unsubscribe()

	pendingFullCh := make(chan *types.Transaction, 16)
	pendingFullSub, err := c.SubscribeFullPendingTransactions(ctx, pendingFullCh)
	if err != nil {
		t.Fatalf("SubscribeFullPendingTransactions: %v", err)
	}
	defer pendingFullSub.Unsubscribe()

	receiptSubCh := make(chan []*types.Receipt, 16)
	receiptSub, err := c.SubscribeTransactionReceipts(ctx, nil, receiptSubCh)
	if err != nil {
		t.Fatalf("SubscribeTransactionReceipts: %v", err)
	}
	defer receiptSub.Unsubscribe()

	syncCh := make(chan json.RawMessage, 4)
	syncSub, err := c.SubscribeSyncing(ctx, syncCh)
	if err != nil {
		t.Fatalf("SubscribeSyncing: %v", err)
	}
	defer syncSub.Unsubscribe()

	blockFilterID, err := c.NewBlockFilter(ctx)
	if err != nil {
		t.Fatalf("NewBlockFilter: %v", err)
	}
	fullFalse := false
	pendingFilterID, err := c.NewPendingTransactionFilter(ctx, &fullFalse)
	if err != nil {
		t.Fatalf("NewPendingTransactionFilter: %v", err)
	}
	fullTrue := true
	pendingFullFilterID, err := c.NewPendingTransactionFilter(ctx, &fullTrue)
	if err != nil {
		t.Fatalf("NewPendingTransactionFilter(fullTx=true): %v", err)
	}

	// 7. Deploy test contract and send a transfer tx
	initCode, logTopic := buildTestContractInitCode()
	nonce0, err := c.NonceAt(ctx, sim.addr1, nil)
	if err != nil {
		t.Fatalf("NonceAt: %v", err)
	}
	deployTx := sim.signTx(t, sim.key1, types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce0,
		GasTipCap: big.NewInt(1e9),
		GasFeeCap: new(big.Int).Mul(baseFee, big.NewInt(4)),
		Gas:       500_000,
		Data:      initCode,
	}))
	deployHash, err := c.SendSignedTransaction(ctx, deployTx)
	if err != nil {
		t.Fatalf("SendSignedTransaction(deploy): %v", err)
	}

	// Check pending state / txpool while deployTx is in the pool
	pendingNonce, err := c.PendingNonceAt(ctx, sim.addr1)
	if err != nil || pendingNonce != nonce0+1 {
		t.Fatalf("PendingNonceAt: got %d want %d err=%v", pendingNonce, nonce0+1, err)
	}
	pendingCount, err := c.PendingTransactionCount(ctx)
	if err != nil || pendingCount < 1 {
		t.Fatalf("PendingTransactionCount: got %d err=%v", pendingCount, err)
	}
	pendingTxs, err := c.PendingTransactions(ctx)
	if err != nil {
		t.Fatalf("PendingTransactions: err=%v", err)
	}
	_ = pendingTxs

	// txpool_* checks
	poolStatus, err := c.TxPoolStatus(ctx)
	if err != nil || uint(poolStatus.Pending) < 1 {
		t.Fatalf("TxPoolStatus: got %+v err=%v", poolStatus, err)
	}
	poolContent, err := c.TxPoolContent(ctx)
	if err != nil || len(poolContent.Pending) < 1 {
		t.Fatalf("TxPoolContent: got %+v err=%v", poolContent, err)
	}
	poolFrom, err := c.TxPoolContentFrom(ctx, sim.addr1)
	if err != nil || len(poolFrom.Pending) < 1 {
		t.Fatalf("TxPoolContentFrom: got %+v err=%v", poolFrom, err)
	}
	poolInspect, err := c.TxPoolInspect(ctx)
	if err != nil || len(poolInspect.Pending) < 1 {
		t.Fatalf("TxPoolInspect: got %+v err=%v", poolInspect, err)
	}

	// Check pending filters & pending subscriptions
	select {
	case h := <-pendingHashCh:
		if h != deployHash {
			t.Fatalf("pending hash sub got %s want %s", h, deployHash)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pending tx hash subscription")
	}
	select {
	case ptx := <-pendingFullCh:
		if ptx.Hash() != deployHash {
			t.Fatalf("pending full tx sub got %s want %s", ptx.Hash(), deployHash)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pending full tx subscription")
	}
	if hashes, err := c.GetFilterHashChanges(ctx, pendingFilterID); err != nil || len(hashes) == 0 {
		t.Fatalf("GetFilterHashChanges(pending): got %v err=%v", hashes, err)
	}
	if ftxs, err := c.GetFilterTransactionChanges(ctx, pendingFullFilterID); err != nil || len(ftxs) == 0 {
		t.Fatalf("GetFilterTransactionChanges(pending): got %v err=%v", ftxs, err)
	}

	// Mine deploy block
	deployBlockHash := sim.beacon.Commit()
	deployReceipt, err := c.TransactionReceipt(ctx, deployHash)
	if err != nil || deployReceipt.Status != types.ReceiptStatusSuccessful {
		t.Fatalf("TransactionReceipt(deploy): receipt=%+v err=%v", deployReceipt, err)
	}
	contractAddr := deployReceipt.ContractAddress

	// Check newHeads & transactionReceipts subscriptions & block filter
	select {
	case hdr := <-headCh:
		if hdr.Hash() != deployBlockHash {
			t.Fatalf("newHeads got %s want %s", hdr.Hash(), deployBlockHash)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for newHeads")
	}
	select {
	case recs := <-receiptSubCh:
		if len(recs) == 0 {
			t.Fatal("expected receipts in subscription")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for transactionReceipts")
	}
	if bHashes, err := c.GetFilterHashChanges(ctx, blockFilterID); err != nil || len(bHashes) == 0 {
		t.Fatalf("GetFilterHashChanges(block): got %v err=%v", bHashes, err)
	}

	// Install log filter & log subscription on contractAddr
	logFilterID, err := c.NewFilter(ctx, ethereum.FilterQuery{
		Addresses: []common.Address{contractAddr},
		Topics:    [][]common.Hash{{logTopic}},
	})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	logCh := make(chan types.Log, 8)
	logSub, err := c.SubscribeFilterLogs(ctx, ethereum.FilterQuery{
		Addresses: []common.Address{contractAddr},
	}, logCh)
	if err != nil {
		t.Fatalf("SubscribeFilterLogs: %v", err)
	}
	defer logSub.Unsubscribe()

	// 8. Call contract write (0x01 || 0x...cafe) & ETH transfer
	newVal := common.HexToHash("0x000000000000000000000000000000000000000000000000000000000000cafe")
	calldata := append([]byte{0x01}, newVal.Bytes()...)
	writeTx := sim.signTx(t, sim.key1, types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce0 + 1,
		To:        &contractAddr,
		GasTipCap: big.NewInt(1e9),
		GasFeeCap: new(big.Int).Mul(baseFee, big.NewInt(4)),
		Gas:       100_000,
		Data:      calldata,
	}))
	if err := c.SendTransaction(ctx, writeTx); err != nil {
		t.Fatalf("SendTransaction(write): %v", err)
	}
	// Also test SendRawTransactionSync in background commit or SendRawTransaction
	transferTx := sim.signTx(t, sim.key1, types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce0 + 2,
		To:        &sim.addr2,
		Value:     big.NewInt(1e15),
		GasTipCap: big.NewInt(1e9),
		GasFeeCap: new(big.Int).Mul(baseFee, big.NewInt(4)),
		Gas:       21_000,
	}))
	rawTransfer, err := transferTx.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		sim.beacon.Commit()
	}()
	syncTimeout := 5 * time.Second
	transferReceipt, err := c.SendRawTransactionSync(ctx, rawTransfer, &syncTimeout)
	if err != nil || transferReceipt.Status != types.ReceiptStatusSuccessful {
		t.Fatalf("SendRawTransactionSync: receipt=%+v err=%v", transferReceipt, err)
	}

	// Test SendTransactionSync as well
	transferTx2 := sim.signTx(t, sim.key1, types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce0 + 3,
		To:        &sim.addr2,
		Value:     big.NewInt(1e15),
		GasTipCap: big.NewInt(1e9),
		GasFeeCap: new(big.Int).Mul(baseFee, big.NewInt(4)),
		Gas:       21_000,
	}))
	go func() {
		time.Sleep(100 * time.Millisecond)
		sim.beacon.Commit()
	}()
	syncRec2, err := c.SendTransactionSync(ctx, transferTx2, &syncTimeout)
	if err != nil || syncRec2.Status != types.ReceiptStatusSuccessful {
		t.Fatalf("SendTransactionSync: receipt=%+v err=%v", syncRec2, err)
	}

	writeHash := writeTx.Hash()
	writeReceipt, err := c.TransactionReceipt(ctx, writeHash)
	if err != nil || len(writeReceipt.Logs) != 1 {
		t.Fatalf("writeReceipt: %+v err=%v", writeReceipt, err)
	}
	writeBlockNum := writeReceipt.BlockNumber
	writeBlockHash := writeReceipt.BlockHash

	// 9. Verify block & header & uncle & receipt queries
	latestNum, err := c.BlockNumber(ctx)
	if err != nil || latestNum <= blockNum {
		t.Fatalf("BlockNumber: got %d initial=%d err=%v", latestNum, blockNum, err)
	}
	if _, err := c.HeaderByNumber(ctx, writeBlockNum); err != nil {
		t.Fatalf("HeaderByNumber: %v", err)
	}
	if _, err := c.HeaderByHash(ctx, writeBlockHash); err != nil {
		t.Fatalf("HeaderByHash: %v", err)
	}
	if _, err := c.HeaderByTag(ctx, rpc.LatestBlockNumber); err != nil {
		t.Fatalf("HeaderByTag: %v", err)
	}
	blk, err := c.BlockByNumber(ctx, writeBlockNum)
	if err != nil || len(blk.Transactions()) == 0 {
		t.Fatalf("BlockByNumber: blk=%v err=%v", blk, err)
	}
	if _, err := c.BlockByHash(ctx, writeBlockHash); err != nil {
		t.Fatalf("BlockByHash: %v", err)
	}
	if _, err := c.BlockByTag(ctx, rpc.LatestBlockNumber); err != nil {
		t.Fatalf("BlockByTag: %v", err)
	}
	if rawJSON, err := c.RawBlockJSONByHash(ctx, writeBlockHash, false); err != nil || len(rawJSON) == 0 {
		t.Fatalf("RawBlockJSONByHash: err=%v", err)
	}
	if rawJSON, err := c.RawBlockJSONByNumber(ctx, rpc.LatestBlockNumber, false); err != nil || len(rawJSON) == 0 {
		t.Fatalf("RawBlockJSONByNumber: err=%v", err)
	}
	if recs, err := c.BlockReceipts(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false)); err != nil || len(recs) == 0 {
		t.Fatalf("BlockReceipts: err=%v", err)
	}
	if cnt, err := c.BlockTransactionCountByHash(ctx, writeBlockHash); err != nil || cnt == 0 {
		t.Fatalf("BlockTransactionCountByHash: cnt=%d err=%v", cnt, err)
	}
	if cnt, err := c.BlockTransactionCountByNumber(ctx, rpc.BlockNumber(writeBlockNum.Int64())); err != nil || cnt == 0 {
		t.Fatalf("BlockTransactionCountByNumber: cnt=%d err=%v", cnt, err)
	}
	if uCnt, err := c.UncleCountByBlockHash(ctx, writeBlockHash); err != nil || uCnt != 0 {
		t.Fatalf("UncleCountByBlockHash: cnt=%d err=%v", uCnt, err)
	}
	if uCnt, err := c.UncleCountByBlockNumber(ctx, rpc.BlockNumber(writeBlockNum.Int64())); err != nil || uCnt != 0 {
		t.Fatalf("UncleCountByBlockNumber: cnt=%d err=%v", uCnt, err)
	}
	if _, err := c.UncleByBlockHashAndIndex(ctx, writeBlockHash, 0); !errors.Is(err, ethereum.NotFound) {
		t.Fatalf("UncleByBlockHashAndIndex: expected NotFound got %v", err)
	}
	if _, err := c.UncleByBlockNumberAndIndex(ctx, rpc.BlockNumber(writeBlockNum.Int64()), 0); !errors.Is(err, ethereum.NotFound) {
		t.Fatalf("UncleByBlockNumberAndIndex: expected NotFound got %v", err)
	}

	// 10. Verify state & proof queries
	if accts, err := c.Accounts(ctx); err != nil {
		t.Fatalf("Accounts: %v", err)
	} else {
		_ = accts
	}
	if bal, err := c.BalanceAt(ctx, sim.addr2, nil); err != nil || bal.Sign() <= 0 {
		t.Fatalf("BalanceAt: %v %v", bal, err)
	}
	if _, err := c.BalanceAtHash(ctx, sim.addr2, writeBlockHash); err != nil {
		t.Fatalf("BalanceAtHash: %v", err)
	}
	if _, err := c.BalanceAtBlock(ctx, sim.addr2, ethrpc.BlockNumberOrHashByNumber(rpc.LatestBlockNumber)); err != nil {
		t.Fatalf("BalanceAtBlock: %v", err)
	}
	if _, err := c.PendingBalanceAt(ctx, sim.addr2); err != nil {
		t.Fatalf("PendingBalanceAt: %v", err)
	}
	if code, err := c.CodeAt(ctx, contractAddr, nil); err != nil || len(code) == 0 {
		t.Fatalf("CodeAt: len=%d err=%v", len(code), err)
	}
	if code, err := c.CodeAtHash(ctx, contractAddr, writeBlockHash); err != nil || len(code) == 0 {
		t.Fatalf("CodeAtHash: len=%d err=%v", len(code), err)
	}
	if code, err := c.CodeAtBlock(ctx, contractAddr, ethrpc.BlockNumberOrHashByNumber(rpc.LatestBlockNumber)); err != nil || len(code) == 0 {
		t.Fatalf("CodeAtBlock: len=%d err=%v", len(code), err)
	}
	if code, err := c.PendingCodeAt(ctx, contractAddr); err != nil || len(code) == 0 {
		t.Fatalf("PendingCodeAt: len=%d err=%v", len(code), err)
	}
	slot0 := common.Hash{}
	if st, err := c.StorageAt(ctx, contractAddr, slot0, nil); err != nil || !bytes.Equal(st, newVal.Bytes()) {
		t.Fatalf("StorageAt: got %x want %x err=%v", st, newVal.Bytes(), err)
	}
	if st, err := c.StorageAtHash(ctx, contractAddr, slot0, deployBlockHash); err != nil || big.NewInt(0).SetBytes(st).Uint64() != 0x1234 {
		t.Fatalf("StorageAtHash(deploy): got %x err=%v", st, err)
	}
	if _, err := c.StorageAtBlock(ctx, contractAddr, slot0, ethrpc.BlockNumberOrHashByNumber(rpc.LatestBlockNumber)); err != nil {
		t.Fatalf("StorageAtBlock: %v", err)
	}
	if _, err := c.PendingStorageAt(ctx, contractAddr, slot0); err != nil {
		t.Fatalf("PendingStorageAt: %v", err)
	}
	if vals, err := c.StorageValues(ctx, map[common.Address][]common.Hash{contractAddr: {slot0}}, nil); err != nil || !bytes.Equal(vals[contractAddr][0], newVal.Bytes()) {
		t.Fatalf("StorageValues: got %v err=%v", vals, err)
	}
	if _, err := c.NonceAtHash(ctx, sim.addr1, writeBlockHash); err != nil {
		t.Fatalf("NonceAtHash: %v", err)
	}
	if _, err := c.NonceAtBlock(ctx, sim.addr1, ethrpc.BlockNumberOrHashByNumber(rpc.LatestBlockNumber)); err != nil {
		t.Fatalf("NonceAtBlock: %v", err)
	}
	if proof, err := c.GetProof(ctx, contractAddr, []string{slot0.Hex()}, nil); err != nil || proof.Balance == nil {
		t.Fatalf("GetProof: %+v err=%v", proof, err)
	}
	if proof, err := c.GetProofAtBlock(ctx, contractAddr, []string{slot0.Hex()}, nil); err != nil || len(proof.StorageProof) != 1 {
		t.Fatalf("GetProofAtBlock: %+v err=%v", proof, err)
	}

	// 11. Verify transaction lookup methods
	txObj, isPending, err := c.TransactionByHash(ctx, writeHash)
	if err != nil || isPending || txObj.Hash() != writeHash {
		t.Fatalf("TransactionByHash: tx=%v pending=%v err=%v", txObj, isPending, err)
	}
	if rpcTx, err := c.RPCTransactionByHash(ctx, writeHash); err != nil || rpcTx.From != sim.addr1 {
		t.Fatalf("RPCTransactionByHash: %+v err=%v", rpcTx, err)
	}
	if rawTx, err := c.RawTransactionByHash(ctx, writeHash); err != nil || len(rawTx) == 0 {
		t.Fatalf("RawTransactionByHash: len=%d err=%v", len(rawTx), err)
	}
	if txInBlk, err := c.TransactionInBlock(ctx, writeBlockHash, 0); err != nil || txInBlk == nil {
		t.Fatalf("TransactionInBlock: %v", err)
	}
	if txByNum, err := c.TransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(writeBlockNum.Int64()), 0); err != nil || txByNum == nil {
		t.Fatalf("TransactionByBlockNumberAndIndex: %v", err)
	}
	if rawInBlk, err := c.RawTransactionByBlockHashAndIndex(ctx, writeBlockHash, 0); err != nil || len(rawInBlk) == 0 {
		t.Fatalf("RawTransactionByBlockHashAndIndex: %v", err)
	}
	if rawByNum, err := c.RawTransactionByBlockNumberAndIndex(ctx, rpc.BlockNumber(writeBlockNum.Int64()), 0); err != nil || len(rawByNum) == 0 {
		t.Fatalf("RawTransactionByBlockNumberAndIndex: %v", err)
	}
	if sender, err := c.TransactionSender(ctx, txObj, writeBlockHash, uint(writeReceipt.TransactionIndex)); err != nil || sender != sim.addr1 {
		t.Fatalf("TransactionSender: got %s err=%v", sender, err)
	}
	if filled, err := c.FillTransaction(ctx, ethrpc.TransactionArgs{
		From: &sim.addr1,
		To:   &sim.addr2,
	}); err != nil || len(filled.Raw) == 0 {
		t.Fatalf("FillTransaction: %+v err=%v", filled, err)
	}

	// 12. Verify EVM call, revert, gas estimation, access list, simulation & fee history
	readMsg := ethereum.CallMsg{From: sim.addr1, To: &contractAddr}
	out, err := c.CallContract(ctx, readMsg, nil)
	if err != nil || !bytes.Equal(out, newVal.Bytes()) {
		t.Fatalf("CallContract: got %x want %x err=%v", out, newVal.Bytes(), err)
	}
	if out, err := c.CallContractAtHash(ctx, readMsg, deployBlockHash); err != nil || big.NewInt(0).SetBytes(out).Uint64() != 0x1234 {
		t.Fatalf("CallContractAtHash: got %x err=%v", out, err)
	}
	if _, err := c.CallContractAtBlock(ctx, readMsg, ethrpc.BlockNumberOrHashByBigInt(nil)); err != nil {
		t.Fatalf("CallContractAtBlock: %v", err)
	}
	if _, err := c.PendingCallContract(ctx, readMsg); err != nil {
		t.Fatalf("PendingCallContract: %v", err)
	}
	overrideVal := common.HexToHash("0x000000000000000000000000000000000000000000000000000000000000beef")
	if out, err := c.CallContractWithOverrides(ctx, readMsg, nil, map[common.Address]ethrpc.OverrideAccount{
		contractAddr: {StateDiff: map[common.Hash]common.Hash{slot0: overrideVal}},
	}); err != nil || !bytes.Equal(out, overrideVal.Bytes()) {
		t.Fatalf("CallContractWithOverrides: got %x err=%v", out, err)
	}
	if out, err := c.CallContractWithBlockOverrides(ctx, readMsg, nil, map[common.Address]ethrpc.OverrideAccount{
		contractAddr: {StateDiff: map[common.Hash]common.Hash{slot0: overrideVal}},
	}, ethrpc.BlockOverrides{GasLimit: 30_000_000}); err != nil || !bytes.Equal(out, overrideVal.Bytes()) {
		t.Fatalf("CallContractWithBlockOverrides: got %x err=%v", out, err)
	}
	_, revErr := c.CallContract(ctx, ethereum.CallMsg{From: sim.addr1, To: &contractAddr, Data: []byte{0x02}}, nil)
	if revData, ok := ethrpc.RevertErrorData(revErr); !ok || !bytes.Equal(revData, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("RevertErrorData: ok=%v data=%x err=%v", ok, revData, revErr)
	}

	writeMsg := ethereum.CallMsg{From: sim.addr1, To: &contractAddr, Data: calldata}
	if est, err := c.EstimateGas(ctx, writeMsg); err != nil || est == 0 {
		t.Fatalf("EstimateGas: est=%d err=%v", est, err)
	}
	if est, err := c.EstimateGasAtBlock(ctx, writeMsg, writeBlockNum); err != nil || est == 0 {
		t.Fatalf("EstimateGasAtBlock: est=%d err=%v", est, err)
	}
	if est, err := c.EstimateGasAtBlockHash(ctx, writeMsg, writeBlockHash); err != nil || est == 0 {
		t.Fatalf("EstimateGasAtBlockHash: est=%d err=%v", est, err)
	}
	latestBnh := ethrpc.BlockNumberOrHashByNumber(rpc.LatestBlockNumber)
	if est, err := c.EstimateGasWithOverrides(ctx, readMsg, &latestBnh, nil, nil); err != nil || est == 0 {
		t.Fatalf("EstimateGasWithOverrides: est=%d err=%v", est, err)
	}
	if acl, gasUsed, vmErr, err := c.CreateAccessList(ctx, writeMsg); err != nil || vmErr != "" || gasUsed == 0 || acl == nil {
		t.Fatalf("CreateAccessList: acl=%v gas=%d vmErr=%q err=%v", acl, gasUsed, vmErr, err)
	}
	if acl, gasUsed, vmErr, err := c.CreateAccessListAtBlock(ctx, writeMsg, &latestBnh, nil); err != nil || vmErr != "" || gasUsed == 0 || acl == nil {
		t.Fatalf("CreateAccessListAtBlock: acl=%v gas=%d vmErr=%q err=%v", acl, gasUsed, vmErr, err)
	}
	simRes, err := c.SimulateV1(ctx, ethrpc.SimulateOptions{
		BlockStateCalls: []ethrpc.SimulateBlock{{
			Calls: []ethereum.CallMsg{writeMsg, readMsg},
		}},
		TraceTransfers: true,
		Validation:     false,
	}, nil)
	if err != nil || len(simRes) != 1 || len(simRes[0].Calls) != 2 || !bytes.Equal(simRes[0].Calls[1].ReturnValue, newVal.Bytes()) {
		t.Fatalf("SimulateV1: res=%+v err=%v", simRes, err)
	}
	fh, err := c.FeeHistory(ctx, 2, nil, []float64{25, 75})
	if err != nil || len(fh.BaseFee) == 0 {
		t.Fatalf("FeeHistory: %+v err=%v", fh, err)
	}

	// 13. Verify log queries, filters & log subscription
	logs, err := c.FilterLogs(ctx, ethereum.FilterQuery{
		FromBlock: writeBlockNum,
		ToBlock:   writeBlockNum,
		Addresses: []common.Address{contractAddr},
	})
	if err != nil || len(logs) != 1 {
		t.Fatalf("FilterLogs: len=%d err=%v", len(logs), err)
	}
	if fLogs, err := c.GetFilterLogs(ctx, logFilterID); err != nil || len(fLogs) == 0 {
		t.Fatalf("GetFilterLogs: len=%d err=%v", len(fLogs), err)
	}
	if rawChanges, err := c.GetFilterChanges(ctx, logFilterID); err != nil || len(rawChanges) == 0 {
		t.Fatalf("GetFilterChanges: %s err=%v", rawChanges, err)
	}
	// Trigger one more log to exercise GetFilterLogChanges and SubscribeFilterLogs
	writeTx2 := sim.signTx(t, sim.key1, types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce0 + 4,
		To:        &contractAddr,
		GasTipCap: big.NewInt(1e9),
		GasFeeCap: new(big.Int).Mul(baseFee, big.NewInt(4)),
		Gas:       100_000,
		Data:      calldata,
	}))
	if err := c.SendTransaction(ctx, writeTx2); err != nil {
		t.Fatalf("SendTransaction(write2): %v", err)
	}
	sim.beacon.Commit()
	select {
	case l := <-logCh:
		if l.Address != contractAddr {
			t.Fatalf("SubscribeFilterLogs got addr %s want %s", l.Address, contractAddr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for log subscription")
	}
	// Poll GetFilterLogChanges with retries – the filter system may need a moment
	// after Commit() to process the new block even though the subscription already fired.
	var chLogs []types.Log
	for attempt := 0; attempt < 10; attempt++ {
		chLogs, err = c.GetFilterLogChanges(ctx, logFilterID)
		if err != nil {
			t.Fatalf("GetFilterLogChanges: attempt=%d err=%v", attempt, err)
		}
		if len(chLogs) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(chLogs) == 0 {
		t.Fatalf("GetFilterLogChanges: got 0 logs after retries (err=nil)")
	}
	for _, id := range []rpc.ID{logFilterID, blockFilterID, pendingFilterID, pendingFullFilterID} {
		if ok, err := c.UninstallFilter(ctx, id); err != nil || !ok {
			t.Fatalf("UninstallFilter(%s): ok=%v err=%v", id, ok, err)
		}
	}

	// 14. debug_* methods against real Geth node
	if _, err := c.TraceTransaction(ctx, writeHash, nil); err != nil {
		t.Fatalf("TraceTransaction: %v", err)
	}
	if cf, err := c.TraceTransactionWithCallTracer(ctx, writeHash, &ethrpc.CallTracerConfig{WithLog: true}); err != nil || cf.From != sim.addr1 {
		t.Fatalf("TraceTransactionWithCallTracer: %+v err=%v", cf, err)
	}
	if _, err := c.TraceCall(ctx, readMsg, latestBnh, nil); err != nil {
		t.Fatalf("TraceCall: %v", err)
	}
	if cf, err := c.TraceCallWithCallTracer(ctx, readMsg, latestBnh, nil, nil, nil); err != nil || !bytes.Equal(cf.Output, newVal.Bytes()) {
		t.Fatalf("TraceCallWithCallTracer: %+v err=%v", cf, err)
	}
	if _, err := c.TraceBlockByHash(ctx, writeBlockHash, nil); err != nil {
		t.Fatalf("TraceBlockByHash: %v", err)
	}
	if res, err := c.TraceBlockByNumber(ctx, rpc.BlockNumber(writeBlockNum.Int64()), nil); err != nil || len(res) == 0 {
		t.Fatalf("TraceBlockByNumber: %v", err)
	}
	rawBlk, err := c.GetRawBlock(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false))
	if err != nil || len(rawBlk) == 0 {
		t.Fatalf("GetRawBlock: %v", err)
	}
	if res, err := c.TraceBlockRaw(ctx, rawBlk, nil); err != nil || len(res) == 0 {
		t.Fatalf("TraceBlockRaw: %v", err)
	}
	if roots, err := c.IntermediateRoots(ctx, writeBlockHash, nil); err != nil || len(roots) == 0 {
		t.Fatalf("IntermediateRoots: %v", err)
	}
	if rawHdr, err := c.GetRawHeader(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false)); err != nil || len(rawHdr) == 0 {
		t.Fatalf("GetRawHeader: %v", err)
	}
	if rawRecs, err := c.GetRawReceipts(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false)); err != nil || len(rawRecs) == 0 {
		t.Fatalf("GetRawReceipts: %v", err)
	}
	if rawTxDbg, err := c.GetRawTransaction(ctx, writeHash); err != nil || len(rawTxDbg) == 0 {
		t.Fatalf("GetRawTransaction: %v", err)
	}
	if printed, err := c.PrintBlock(ctx, writeBlockNum.Uint64()); err != nil || printed == "" {
		t.Fatalf("PrintBlock: %v", err)
	}
	if dump, err := c.DumpBlock(ctx, rpc.LatestBlockNumber); err != nil || len(dump.Accounts) == 0 {
		t.Fatalf("DumpBlock: %v", err)
	}
	if accRange, err := c.AccountRange(ctx, latestBnh, nil, 10, false, false, false); err != nil || len(accRange.Accounts) == 0 {
		t.Fatalf("AccountRange: %v", err)
	}
	if stRange, err := c.StorageRangeAt(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false), int(writeReceipt.TransactionIndex), contractAddr, nil, 10); err != nil || len(stRange.Storage) == 0 {
		t.Fatalf("StorageRangeAt: %+v err=%v", stRange, err)
	}
	endNum := writeBlockNum.Uint64()
	if modAddrs, err := c.GetModifiedAccountsByNumber(ctx, 0, &endNum); err != nil || len(modAddrs) == 0 {
		t.Fatalf("GetModifiedAccountsByNumber: %v", err)
	}
	if modAddrs, err := c.GetModifiedAccountsByHash(ctx, deployBlockHash, &writeBlockHash); err != nil || len(modAddrs) == 0 {
		t.Fatalf("GetModifiedAccountsByHash: %v", err)
	}
	if accState, err := c.GetAccessibleState(ctx, 0, rpc.BlockNumber(writeBlockNum.Int64())); err != nil {
		t.Fatalf("GetAccessibleState: %d err=%v", accState, err)
	}
	if badBlks, err := c.GetBadBlocks(ctx, nil); err != nil {
		t.Fatalf("GetBadBlocks: %v %v", badBlks, err)
	}
	if witness, err := c.ExecutionWitness(ctx, ethrpc.BlockNumberOrHashByHash(writeBlockHash, false)); err != nil || witness == nil {
		t.Fatalf("ExecutionWitness: %v", err)
	}
	if _, err := c.ChaindbProperty(ctx); err != nil {
		t.Fatalf("ChaindbProperty: %v", err)
	}
	if err := c.ChaindbCompact(ctx); err != nil {
		t.Fatalf("ChaindbCompact: %v", err)
	}
	if _, err := c.GetTrieFlushInterval(ctx); err != nil {
		t.Fatalf("GetTrieFlushInterval: %v", err)
	}
	if err := c.SetTrieFlushInterval(ctx, "1m0s"); err != nil {
		t.Fatalf("SetTrieFlushInterval: %v", err)
	}
	if err := c.ClearTxpool(ctx); err != nil {
		t.Fatalf("ClearTxpool: %v", err)
	}
	if gcStats, err := c.GCStats(ctx); err != nil || gcStats == nil {
		t.Fatalf("GCStats: %v", err)
	}
	if memStats, err := c.MemStats(ctx); err != nil || memStats.Alloc == 0 {
		t.Fatalf("MemStats: %v", err)
	}
	if err := c.FreeOSMemory(ctx); err != nil {
		t.Fatalf("FreeOSMemory: %v", err)
	}
	if prevGC, err := c.SetGCPercent(ctx, 100); err != nil || prevGC <= 0 {
		t.Fatalf("SetGCPercent: %d err=%v", prevGC, err)
	}
	if _, err := c.SetMemoryLimit(ctx, 1<<30); err != nil {
		t.Fatalf("SetMemoryLimit: %v", err)
	}
	if stacks, err := c.Stacks(ctx, nil); err != nil || stacks == "" {
		t.Fatalf("Stacks: %v", err)
	}
	if err := c.Verbosity(ctx, 3); err != nil {
		t.Fatalf("Verbosity: %v", err)
	}
	if err := c.Vmodule(ctx, ""); err != nil {
		t.Fatalf("Vmodule: %v", err)
	}
	if _, err := c.DiscoveryV4Table(ctx); err != nil {
		t.Fatalf("DiscoveryV4Table: %v", err)
	}
	traceCh := make(chan *ethrpc.BlockTraceResult, 4)
	traceSub, err := c.SubscribeTraceChain(ctx, 0, rpc.BlockNumber(writeBlockNum.Int64()), nil, traceCh)
	if err != nil {
		t.Fatalf("SubscribeTraceChain: %v", err)
	}
	select {
	case bt := <-traceCh:
		if bt.Hash == (common.Hash{}) {
			t.Fatal("expected non-zero block hash in traceChain")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for traceChain subscription")
	}
	traceSub.Unsubscribe()

	// 15. admin_* & miner_* methods against real Geth node
	if ni, err := c.GetNodeInfo(ctx); err != nil || ni.ID == "" {
		t.Fatalf("GetNodeInfo: %+v err=%v", ni, err)
	}
	if peerList, err := c.Peers(ctx); err != nil {
		t.Fatalf("Peers: %v %v", peerList, err)
	}
	if _, err := c.Datadir(ctx); err != nil {
		t.Fatalf("Datadir: %v", err)
	}
	// Test invalid enode error propagation cleanly for peer methods
	if _, err := c.AddPeer(ctx, "invalid"); err == nil {
		t.Fatal("expected error for invalid enode in AddPeer")
	}
	if _, err := c.RemovePeer(ctx, "invalid"); err == nil {
		t.Fatal("expected error for invalid enode in RemovePeer")
	}
	if _, err := c.AddTrustedPeer(ctx, "invalid"); err == nil {
		t.Fatal("expected error for invalid enode in AddTrustedPeer")
	}
	if _, err := c.RemoveTrustedPeer(ctx, "invalid"); err == nil {
		t.Fatal("expected error for invalid enode in RemoveTrustedPeer")
	}
	peerEvtCh := make(chan *p2p.PeerEvent, 2)
	peerEvtSub, err := c.SubscribePeerEvents(ctx, peerEvtCh)
	if err != nil {
		t.Fatalf("SubscribePeerEvents: %v", err)
	}
	peerEvtSub.Unsubscribe()

	exportPath := filepath.Join(t.TempDir(), "chain.rlp")
	firstBlk := uint64(0)
	lastBlk := writeBlockNum.Uint64()
	if ok, err := c.ExportChain(ctx, exportPath, &firstBlk, &lastBlk); err != nil || !ok {
		t.Fatalf("ExportChain: ok=%v err=%v", ok, err)
	}

	if ok, err := c.SetExtra(ctx, "ethrpc-test"); err != nil || !ok {
		t.Fatalf("SetExtra: ok=%v err=%v", ok, err)
	}
	if ok := func() bool {
		res, err := c.SetGasPrice(ctx, big.NewInt(1e9))
		if err != nil {
			t.Fatalf("SetGasPrice: %v", err)
		}
		return res
	}(); !ok {
		t.Fatal("SetGasPrice returned false")
	}
	if ok, err := c.SetGasLimit(ctx, 30_000_000); err != nil || !ok {
		t.Fatalf("SetGasLimit: ok=%v err=%v", ok, err)
	}
}

// Mock services to verify wire serialization/deserialization for remaining RPC methods
// that require unlocked node wallets, file-system side effects, or HTTP/WS server toggles.
type mockEthExtra struct{}

func (m *mockEthExtra) SendTransaction(args ethrpc.TransactionArgs) (common.Hash, error) {
	return common.HexToHash("0x1111"), nil
}
func (m *mockEthExtra) Sign(addr common.Address, data hexutil.Bytes) (hexutil.Bytes, error) {
	return hexutil.Bytes{0x01, 0x02}, nil
}
func (m *mockEthExtra) SignTransaction(args ethrpc.TransactionArgs) (*ethrpc.SignTransactionResult, error) {
	tx := types.NewTransaction(0, common.Address{}, big.NewInt(1), 21000, big.NewInt(1), nil)
	return &ethrpc.SignTransactionResult{Raw: hexutil.Bytes{0xaa, 0xbb}, Tx: tx}, nil
}
func (m *mockEthExtra) Resend(args ethrpc.TransactionArgs, gasPrice *hexutil.Big, gasLimit *hexutil.Uint64) (common.Hash, error) {
	return common.HexToHash("0x2222"), nil
}

type mockDebugExtra struct{}

func (m *mockDebugExtra) TraceBlockFromFile(file string, cfg *tracers.TraceConfig) ([]*ethrpc.TxTraceResult, error) {
	return []*ethrpc.TxTraceResult{{TxHash: common.HexToHash("0x3333")}}, nil
}
func (m *mockDebugExtra) TraceBadBlock(hash common.Hash, cfg *tracers.TraceConfig) ([]*ethrpc.TxTraceResult, error) {
	return []*ethrpc.TxTraceResult{{TxHash: hash}}, nil
}
func (m *mockDebugExtra) StandardTraceBlockToFile(hash common.Hash, cfg *ethrpc.StdTraceConfig) ([]string, error) {
	return []string{"/tmp/trace.json"}, nil
}
func (m *mockDebugExtra) StandardTraceBadBlockToFile(hash common.Hash, cfg *ethrpc.StdTraceConfig) ([]string, error) {
	return []string{"/tmp/bad-trace.json"}, nil
}
func (m *mockDebugExtra) Preimage(hash common.Hash) (hexutil.Bytes, error) {
	return hexutil.Bytes("preimage"), nil
}
func (m *mockDebugExtra) SetHead(number hexutil.Uint64) error { return nil }
func (m *mockDebugExtra) DbGet(key string) (hexutil.Bytes, error) {
	return hexutil.Bytes("val"), nil
}
func (m *mockDebugExtra) DbAncient(kind string, num uint64) (hexutil.Bytes, error) {
	return hexutil.Bytes("ancient"), nil
}
func (m *mockDebugExtra) DbAncients() (uint64, error)               { return 42, nil }
func (m *mockDebugExtra) Sync(target common.Hash) error             { return nil }
func (m *mockDebugExtra) CpuProfile(file string, nsec uint) error   { return nil }
func (m *mockDebugExtra) StartCPUProfile(file string) error         { return nil }
func (m *mockDebugExtra) StopCPUProfile() error                     { return nil }
func (m *mockDebugExtra) GoTrace(file string, nsec uint) error      { return nil }
func (m *mockDebugExtra) BlockProfile(file string, nsec uint) error { return nil }
func (m *mockDebugExtra) SetBlockProfileRate(rate int)              {}
func (m *mockDebugExtra) WriteBlockProfile(file string) error       { return nil }
func (m *mockDebugExtra) MutexProfile(file string, nsec uint) error { return nil }
func (m *mockDebugExtra) SetMutexProfileFraction(rate int)          {}
func (m *mockDebugExtra) WriteMutexProfile(file string) error       { return nil }
func (m *mockDebugExtra) WriteMemProfile(file string) error         { return nil }
func (m *mockDebugExtra) GcStats() *debug.GCStats                   { return &debug.GCStats{} }
func (m *mockDebugExtra) MemStats() *runtime.MemStats               { return &runtime.MemStats{} }

type mockAdminExtra struct{}

func (m *mockAdminExtra) StartHTTP(host *string, port *int, cors, apis, vhosts *string) (bool, error) {
	return true, nil
}
func (m *mockAdminExtra) StopHTTP() (bool, error) { return true, nil }
func (m *mockAdminExtra) StartRPC(host *string, port *int, cors, apis, vhosts *string) (bool, error) {
	return true, nil
}
func (m *mockAdminExtra) StopRPC() (bool, error) { return true, nil }
func (m *mockAdminExtra) StartWS(host *string, port *int, allowedOrigins, apis *string) (bool, error) {
	return true, nil
}
func (m *mockAdminExtra) StopWS() (bool, error)                 { return true, nil }
func (m *mockAdminExtra) ImportChain(file string) (bool, error) { return true, nil }

func TestRemainingRPCMethodsWire(t *testing.T) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("eth", &mockEthExtra{}); err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterName("debug", &mockDebugExtra{}); err != nil {
		t.Fatal(err)
	}
	if err := srv.RegisterName("admin", &mockAdminExtra{}); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	c := ethrpc.NewInProc(srv)
	defer c.Close()
	ctx := context.Background()

	addr := common.HexToAddress("0x1234")
	args := ethrpc.TransactionArgs{From: &addr, To: &addr}

	if h, err := c.SendTransactionArgs(ctx, args); err != nil || h != common.HexToHash("0x1111") {
		t.Fatalf("SendTransactionArgs: %s %v", h, err)
	}
	if sig, err := c.Sign(ctx, addr, []byte("msg")); err != nil || !bytes.Equal(sig, []byte{0x01, 0x02}) {
		t.Fatalf("Sign: %x %v", sig, err)
	}
	if res, err := c.SignTransaction(ctx, args); err != nil || len(res.Raw) == 0 {
		t.Fatalf("SignTransaction: %+v %v", res, err)
	}
	gl := uint64(21000)
	if h, err := c.Resend(ctx, args, big.NewInt(10), &gl); err != nil || h != common.HexToHash("0x2222") {
		t.Fatalf("Resend: %s %v", h, err)
	}

	if res, err := c.TraceBlockFromFile(ctx, "/tmp/blk.rlp", nil); err != nil || len(res) != 1 {
		t.Fatalf("TraceBlockFromFile: %v", err)
	}
	if res, err := c.TraceBadBlock(ctx, common.HexToHash("0x4444"), nil); err != nil || len(res) != 1 {
		t.Fatalf("TraceBadBlock: %v", err)
	}
	if files, err := c.StandardTraceBlockToFile(ctx, common.Hash{}, nil); err != nil || len(files) != 1 {
		t.Fatalf("StandardTraceBlockToFile: %v", err)
	}
	if files, err := c.StandardTraceBadBlockToFile(ctx, common.Hash{}, nil); err != nil || len(files) != 1 {
		t.Fatalf("StandardTraceBadBlockToFile: %v", err)
	}
	if pre, err := c.Preimage(ctx, common.Hash{}); err != nil || string(pre) != "preimage" {
		t.Fatalf("Preimage: %q %v", pre, err)
	}
	if err := c.SetHead(ctx, big.NewInt(1)); err != nil {
		t.Fatalf("SetHead: %v", err)
	}
	if val, err := c.DbGet(ctx, "k"); err != nil || string(val) != "val" {
		t.Fatalf("DbGet: %q %v", val, err)
	}
	if val, err := c.DbAncient(ctx, "bodies", 0); err != nil || string(val) != "ancient" {
		t.Fatalf("DbAncient: %q %v", val, err)
	}
	if n, err := c.DbAncients(ctx); err != nil || n != 42 {
		t.Fatalf("DbAncients: %d %v", n, err)
	}
	if err := c.DebugSync(ctx, common.Hash{}); err != nil {
		t.Fatalf("DebugSync: %v", err)
	}
	for _, fn := range []func() error{
		func() error { return c.CPUProfile(ctx, "cpu.prof", 1) },
		func() error { return c.StartCPUProfile(ctx, "cpu.prof") },
		func() error { return c.StopCPUProfile(ctx) },
		func() error { return c.GoTrace(ctx, "trace.out", 1) },
		func() error { return c.BlockProfile(ctx, "blk.prof", 1) },
		func() error { return c.SetBlockProfileRate(ctx, 1) },
		func() error { return c.WriteBlockProfile(ctx, "blk.prof") },
		func() error { return c.MutexProfile(ctx, "mtx.prof", 1) },
		func() error { return c.SetMutexProfileFraction(ctx, 1) },
		func() error { return c.WriteMutexProfile(ctx, "mtx.prof") },
		func() error { return c.WriteMemProfile(ctx, "mem.prof") },
	} {
		if err := fn(); err != nil {
			t.Fatalf("profile call failed: %v", err)
		}
	}

	host := "127.0.0.1"
	port := 8545
	if ok, err := c.StartHTTP(ctx, &host, &port, nil, nil, nil); err != nil || !ok {
		t.Fatalf("StartHTTP: %v %v", ok, err)
	}
	if ok, err := c.StopHTTP(ctx); err != nil || !ok {
		t.Fatalf("StopHTTP: %v %v", ok, err)
	}
	if ok, err := c.StartRPC(ctx, &host, &port, nil, nil, nil); err != nil || !ok {
		t.Fatalf("StartRPC: %v %v", ok, err)
	}
	if ok, err := c.StopRPC(ctx); err != nil || !ok {
		t.Fatalf("StopRPC: %v %v", ok, err)
	}
	if ok, err := c.StartWS(ctx, &host, &port, nil, nil); err != nil || !ok {
		t.Fatalf("StartWS: %v %v", ok, err)
	}
	if ok, err := c.StopWS(ctx); err != nil || !ok {
		t.Fatalf("StopWS: %v %v", ok, err)
	}
	if ok, err := c.ImportChain(ctx, "/tmp/chain.rlp"); err != nil || !ok {
		t.Fatalf("ImportChain: %v %v", ok, err)
	}
}

func TestExternalRPCIfConfigured(t *testing.T) {
	rpcURL := os.Getenv("RPC")
	if rpcURL == "" {
		t.Skip("RPC env var not set; skipping external node smoke test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c, err := ethrpc.DialContext(ctx, rpcURL)
	if err != nil {
		t.Fatalf("DialContext(%s): %v", rpcURL, err)
	}
	defer c.Close()

	chainID, err := c.ChainID(ctx)
	if err != nil {
		t.Fatalf("ChainID: %v", err)
	}
	bn, err := c.BlockNumber(ctx)
	if err != nil {
		t.Fatalf("BlockNumber: %v", err)
	}
	hdr, err := c.HeaderByNumber(ctx, nil)
	if err != nil {
		t.Fatalf("HeaderByNumber: %v", err)
	}
	t.Logf("Connected to %s: chainID=%s block=%d hash=%s", rpcURL, chainID, bn, hdr.Hash())
}
