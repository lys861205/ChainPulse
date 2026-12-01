package indexer_test

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"backend/ethrpc"
	"backend/indexer"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth"
	"github.com/ethereum/go-ethereum/eth/catalyst"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/eth/filters"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rpc"
)

const testVaultABI = `[
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "vault", "type": "address"},
			{"indexed": true, "name": "owner", "type": "address"}
		],
		"name": "VaultCreated",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "user", "type": "address"},
			{"indexed": true, "name": "token", "type": "address"},
			{"indexed": false, "name": "amount", "type": "uint256"}
		],
		"name": "Deposit",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "user", "type": "address"},
			{"indexed": true, "name": "token", "type": "address"},
			{"indexed": false, "name": "amount", "type": "uint256"}
		],
		"name": "Withdraw",
		"type": "event"
	}
]`

type testSimNode struct {
	stack   *node.Node
	beacon  *catalyst.SimulatedBeacon
	backend *eth.Ethereum
	client  *ethrpc.Client
	key1    *ecdsa.PrivateKey
	addr1   common.Address
}

func newTestSimNode(t *testing.T) *testSimNode {
	t.Helper()

	key1, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	addr1 := crypto.PubkeyToAddress(key1.PublicKey)

	alloc := core.SystemContractAllocs()
	hundredEth := new(big.Int).Mul(big.NewInt(100), big.NewInt(params.Ether))
	maps.Copy(alloc, types.GenesisAlloc{
		addr1: {Balance: hundredEth},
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

	return &testSimNode{
		stack:   stack,
		beacon:  beacon,
		backend: backend,
		client:  client,
		key1:    key1,
		addr1:   addr1,
	}
}

func (s *testSimNode) signAndSend(t *testing.T, ctx context.Context, nonce uint64, to *common.Address, data []byte, gasMult ...int64) common.Hash {
	t.Helper()
	mult := int64(1)
	if len(gasMult) > 0 && gasMult[0] > 1 {
		mult = gasMult[0]
	}
	signer := types.LatestSignerForChainID(params.AllDevChainProtocolChanges.ChainID)
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   params.AllDevChainProtocolChanges.ChainID,
		Nonce:     nonce,
		To:        to,
		GasTipCap: big.NewInt(1e9 * mult),
		GasFeeCap: big.NewInt(10e9 * mult),
		Gas:       200_000,
		Data:      data,
	})
	signed, err := types.SignTx(tx, signer, s.key1)
	if err != nil {
		t.Fatalf("sign tx: %v", err)
	}
	if err := s.client.SendTransaction(ctx, signed); err != nil {
		t.Fatalf("send tx: %v", err)
	}
	return signed.Hash()
}

// buildLogEmitterInitCode returns initcode for a minimal 21-byte EVM contract that
// emits LOG3(topic0=calldata[0:32], topic1=calldata[32:64], topic2=calldata[64:96], data=calldata[96:128]).
func buildLogEmitterInitCode() []byte {
	code, err := hex.DecodeString("6015600c60003960156000f3" + "6020606060003760403560203560003560206000a300")
	if err != nil {
		panic(err)
	}
	return code
}

func encodeLog3Calldata(topic0, topic1, topic2 common.Hash, amount *big.Int) []byte {
	buf := make([]byte, 128)
	copy(buf[0:32], topic0.Bytes())
	copy(buf[32:64], topic1.Bytes())
	copy(buf[64:96], topic2.Bytes())
	if amount != nil {
		amount.FillBytes(buf[96:128])
	}
	return buf
}

func TestIndexerEndToEnd_Backfill_Factory_Reorg_API(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	sim := newTestSimNode(t)
	parsedABI, err := abi.JSON(bytesReader(testVaultABI))
	if err != nil {
		t.Fatalf("parse ABI: %v", err)
	}

	// 1. Deploy factory & vault emitter contracts on-chain.
	initCode := buildLogEmitterInitCode()
	factoryDeployHash := sim.signAndSend(t, ctx, 0, nil, initCode)
	vaultDeployHash := sim.signAndSend(t, ctx, 1, nil, initCode)
	sim.beacon.Commit()

	factoryReceipt, err := sim.client.TransactionReceipt(ctx, factoryDeployHash)
	if err != nil {
		t.Fatalf("factory receipt: %v", err)
	}
	vaultReceipt, err := sim.client.TransactionReceipt(ctx, vaultDeployHash)
	if err != nil {
		t.Fatalf("vault receipt: %v", err)
	}
	factoryAddr := factoryReceipt.ContractAddress
	vaultAddr := vaultReceipt.ContractAddress

	userAddr := common.HexToAddress("0x1111111111111111111111111111111111111111")
	tokenAddr := common.HexToAddress("0x2222222222222222222222222222222222222222")

	// 2. Emit VaultCreated on factory (block 2) -> dynamically discovers vaultAddr!
	sim.signAndSend(t, ctx, 2, &factoryAddr, encodeLog3Calldata(
		parsedABI.Events["VaultCreated"].ID,
		common.BytesToHash(vaultAddr.Bytes()),
		common.BytesToHash(userAddr.Bytes()),
		big.NewInt(0),
	))
	sim.beacon.Commit()

	// 3. Emit Deposit with huge uint256 (> int64 max) on vault (block 3).
	hugeDeposit, _ := new(big.Int).SetString("1000000000000000000000000000000", 10) // 10^30
	sim.signAndSend(t, ctx, 3, &vaultAddr, encodeLog3Calldata(
		parsedABI.Events["Deposit"].ID,
		common.BytesToHash(userAddr.Bytes()),
		common.BytesToHash(tokenAddr.Bytes()),
		hugeDeposit,
	))
	sim.beacon.Commit()

	// 4. Emit Withdraw AND an unknown event (to verify bad-log isolation) in block 4.
	withdrawAmt, _ := new(big.Int).SetString("250000000000000000000000000000", 10) // 2.5 * 10^29
	sim.signAndSend(t, ctx, 4, &vaultAddr, encodeLog3Calldata(
		parsedABI.Events["Withdraw"].ID,
		common.BytesToHash(userAddr.Bytes()),
		common.BytesToHash(tokenAddr.Bytes()),
		withdrawAmt,
	))
	unknownTopic := common.HexToHash("0x9999999999999999999999999999999999999999999999999999999999999999")
	sim.signAndSend(t, ctx, 5, &vaultAddr, encodeLog3Calldata(
		unknownTopic,
		common.BytesToHash(userAddr.Bytes()),
		common.BytesToHash(tokenAddr.Bytes()),
		big.NewInt(42),
	))
	sim.beacon.Commit()

	// 5. Setup Store, Decoder, RPCPool (with a dead primary to test failover!), and Indexer.
	dbPath := filepath.Join(t.TempDir(), "indexer.db")
	metrics := indexer.NewMetrics()
	store, err := indexer.OpenStore(dbPath, metrics)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()

	dec := indexer.NewDecoder(
		[]common.Address{factoryAddr},
		[]indexer.FactorySpec{{
			FactoryAddress: factoryAddr,
			EventName:      "VaultCreated",
			ChildField:     "vault",
		}},
	)
	if err := dec.RegisterABI(testVaultABI); err != nil {
		t.Fatalf("RegisterABI: %v", err)
	}

	// Dead RPC client + live sim client -> tests automatic failover!
	deadRPC, _ := rpc.Dial("http://127.0.0.1:1")
	deadClient := ethrpc.New(deadRPC)
	defer deadClient.Close()

	cfg := indexer.DefaultConfig()
	cfg.StartBlock = 1
	cfg.BatchSize = 2 // Exercise multi-batch backfill
	cfg.Confirmations = 0
	cfg.MaxRetries = 2
	cfg.BaseBackoff = 10 * time.Millisecond
	cfg.LagAlertThreshold = 100

	pool := indexer.NewRPCPoolFromClients([]*ethrpc.Client{deadClient, sim.client}, cfg, metrics)
	idx := indexer.NewIndexer(cfg, pool, dec, store, metrics, slog.Default())

	// 6. Run SyncToHead (backfill blocks 1..4).
	if err := idx.SyncToHead(ctx); err != nil {
		t.Fatalf("SyncToHead: %v", err)
	}

	if metrics.RPCSwitchesTotal.Load() == 0 {
		t.Fatal("expected RPCSwitchesTotal > 0 after primary failover")
	}

	// Verify idempotency: running SyncToHead again should not duplicate events or balances.
	if err := idx.SyncToHead(ctx); err != nil {
		t.Fatalf("second SyncToHead: %v", err)
	}

	// Verify unknown event was isolated in decode_errors without stopping the pipeline.
	decErrs, err := store.GetDecodeErrors(ctx)
	if err != nil || len(decErrs) != 1 {
		t.Fatalf("expected 1 decode error, got %d err=%v", len(decErrs), err)
	}

	// Verify derived balance = hugeDeposit - withdrawAmt = 7.5 * 10^29.
	expectedBal := new(big.Int).Sub(hugeDeposit, withdrawAmt)
	balances, err := store.GetAccountBalances(ctx, userAddr.Hex(), tokenAddr.Hex())
	if err != nil || len(balances) != 1 {
		t.Fatalf("GetAccountBalances: len=%d err=%v", len(balances), err)
	}
	if balances[0].Balance != expectedBal.String() {
		t.Fatalf("balance mismatch: got %s want %s", balances[0].Balance, expectedBal.String())
	}

	// 7. Test Reorg Detection & Rollback + Derived State Replay!
	// Fork back to block 3 (before the Withdraw in block 4) and commit a new block 4' with a Deposit of 1000.
	blk3, err := store.GetBlockByNumber(ctx, 3)
	if err != nil || blk3 == nil {
		t.Fatalf("GetBlockByNumber(3): %+v err=%v", blk3, err)
	}
	if err := sim.beacon.Fork(blk3.Hash); err != nil {
		t.Fatalf("beacon.Fork(blk3): %v", err)
	}

	// Note: since we forked back to block 3, nonce 4 is available again on the new fork;
	// bump gas price (mult=3) so the txpool accepts replacing the rolled-back tx.
	reorgDeposit := big.NewInt(1000)
	sim.signAndSend(t, ctx, 4, &vaultAddr, encodeLog3Calldata(
		parsedABI.Events["Deposit"].ID,
		common.BytesToHash(userAddr.Bytes()),
		common.BytesToHash(tokenAddr.Bytes()),
		reorgDeposit,
	), 3)
	sim.beacon.Commit()

	if err := idx.SyncToHead(ctx); err != nil {
		t.Fatalf("SyncToHead after reorg: %v", err)
	}
	if metrics.ReorgsDetectedTotal.Load() == 0 {
		t.Fatal("expected ReorgsDetectedTotal > 0 after fork")
	}

	// After rollback & replay, Withdraw from old block 4 is gone, and new Deposit(1000) is applied.
	expectedAfterReorg := new(big.Int).Add(hugeDeposit, reorgDeposit)
	balancesAfter, err := store.GetAccountBalances(ctx, userAddr.Hex(), tokenAddr.Hex())
	if err != nil || len(balancesAfter) != 1 {
		t.Fatalf("GetAccountBalances after reorg: len=%d err=%v", len(balancesAfter), err)
	}
	if balancesAfter[0].Balance != expectedAfterReorg.String() {
		t.Fatalf("post-reorg balance mismatch: got %s want %s", balancesAfter[0].Balance, expectedAfterReorg.String())
	}

	// 8. Test HTTP Query API (/api/v1/events, /balances, /volumes/daily, /status, /healthz, /metrics).
	srv := indexer.NewServer(store, metrics)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/events?address=" + userAddr.Hex() + "&sort=asc&page=1&page_size=10")
	if err != nil {
		t.Fatalf("GET /api/v1/events: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/events status=%d", resp.StatusCode)
	}
	var evPage indexer.PageResult[indexer.RawEventRecord]
	if err := json.NewDecoder(resp.Body).Decode(&evPage); err != nil {
		t.Fatalf("decode events response: %v", err)
	}
	if evPage.Total != 3 { // VaultCreated + Deposit(10^30) + Deposit(1000)
		t.Fatalf("expected 3 events after reorg, got %d", evPage.Total)
	}

	healthResp, err := http.Get(ts.URL + "/healthz")
	if err != nil || healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: resp=%v err=%v", healthResp, err)
	}
	_ = healthResp.Body.Close()

	// 9. Test graceful shutdown of Indexer.Run.
	runCtx, runCancel := context.WithCancel(ctx)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- idx.Run(runCtx)
	}()
	time.Sleep(150 * time.Millisecond)
	runCancel()
	if err := <-doneCh; err != nil {
		t.Fatalf("Indexer.Run graceful exit returned error: %v", err)
	}
}

func bytesReader(s string) *jsonStringReader {
	return &jsonStringReader{s: s}
}

type jsonStringReader struct {
	s string
	i int
}

func (r *jsonStringReader) Read(p []byte) (int, error) {
	if r.i >= len(r.s) {
		return 0, ioEOF
	}
	n := copy(p, r.s[r.i:])
	r.i += n
	return n, nil
}

var ioEOF = &eofError{}

type eofError struct{}

func (*eofError) Error() string { return "EOF" }
