package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"backend/indexer"

	"github.com/ethereum/go-ethereum/common"
)

// Standard ERC20 + Vault ABI for out-of-the-box indexing.
const defaultABI = `[
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "from", "type": "address"},
			{"indexed": true, "name": "to", "type": "address"},
			{"indexed": false, "name": "value", "type": "uint256"}
		],
		"name": "Transfer",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "previousOwner", "type": "address"},
			{"indexed": true, "name": "newOwner", "type": "address"}
		],
		"name": "OwnershipTrasferred",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "account", "type": "address"}
		],
		"name": "Paused",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "account", "type": "address"}
		],
		"name": "Unpaused",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "user", "type": "address"},
			{"indexed": false, "name": "amount", "type": "uint256"}
		],
		"name": "Deposit",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "user", "type": "address"},
			{"indexed": false, "name": "amount", "type": "uint256"}
		],
		"name": "Withdraw",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "oldAavePool", "type": "address"},
			{"indexed": true, "name": "newAavePool", "type": "address"}
		],
		"name": "UpdateAavePool",
		"type": "event"
	},
	{
		"anonymous": false,
		"inputs": [
			{"indexed": true, "name": "token", "type": "address"},
			{"indexed": true, "name": "vault", "type": "address"}
		],
		"name": "VaultCreated",
		"type": "event"
	}
]`

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	rpcRaw := os.Getenv("RPC_URLS")
	if rpcRaw == "" {
		rpcRaw = os.Getenv("RPC")
	}
	if rpcRaw == "" {
		logger.Error("请先设置环境变量 RPC 或 RPC_URLS（多个节点用逗号分隔）")
		os.Exit(1)
	}
	var rpcURLs []string
	for _, u := range strings.Split(rpcRaw, ",") {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			rpcURLs = append(rpcURLs, trimmed)
		}
	}

	storageType := envOrDefault("STORAGE_TYPE", "sqlite")
	storageDSN := envOrDefault("STORAGE_DSN", envOrDefault("DB_PATH", "indexer.db"))
	httpAddr := envOrDefault("HTTP_ADDR", ":8080")
	startBlock := parseUint64Env("START_BLOCK", 0)
	confirmations := parseUint64Env("CONFIRMATIONS", 6)

	var watched []common.Address
	if rawAddrs := os.Getenv("CONTRACTS"); rawAddrs != "" {
		for _, a := range strings.Split(rawAddrs, ",") {
			if trimmed := strings.TrimSpace(a); common.IsHexAddress(trimmed) {
				watched = append(watched, common.HexToAddress(trimmed))
			}
		}
	}

	cfg := indexer.DefaultConfig()
	cfg.RPCURLs = rpcURLs
	cfg.StartBlock = startBlock
	cfg.Confirmations = confirmations
	cfg.Addresses = watched
	cfg.FactoryContracts = []indexer.FactorySpec{
		{
			FactoryAddress: common.HexToAddress("0x5FbDB2315678afecb367f032d93F642f64180aa3"),
			EventName:      "VaultCreated",
			ChildField:     "vault",
		},
	}
	cfg.AlertHook = func(lag uint64, msg string) {
		logger.Error("LAG ALERT", "lag_blocks", lag, "msg", msg)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	metrics := indexer.NewMetrics()
	store, err := indexer.OpenStorage(storageType, storageDSN, metrics)
	if err != nil {
		logger.Error("打开存储后端失败", "storage_type", storageType, "err", err)
		os.Exit(1)
	}
	defer store.Close()
	logger.Info("存储后端已就绪", "storage_type", storageType, "dsn", storageDSN)

	pool, err := indexer.NewRPCPool(ctx, cfg, metrics)
	if err != nil {
		logger.Error("连接 RPC 节点失败", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	dec := indexer.NewDecoder(cfg.Addresses, cfg.FactoryContracts)
	if err := dec.RegisterABI(defaultABI); err != nil {
		logger.Error("注册 ABI 失败", "err", err)
		os.Exit(1)
	}

	idx := indexer.NewIndexer(cfg, pool, dec, store, metrics, logger)
	srv := indexer.NewServer(store, metrics)

	httpServer := &http.Server{
		Addr:              httpAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("HTTP 查询服务已启动", "addr", httpAddr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP 服务异常退出", "err", err)
		}
	}()

	if err := idx.Run(ctx); err != nil {
		logger.Error("采集流水线异常退出", "err", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	logger.Info("服务已优雅退出")
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func parseUint64Env(key string, def uint64) uint64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}
