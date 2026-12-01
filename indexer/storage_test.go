package indexer_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"backend/indexer"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestStorageRegistryAndOpen(t *testing.T) {
	mem, err := indexer.OpenStorage("memory", "", indexer.NewMetrics())
	if err != nil {
		t.Fatalf("OpenStorage(memory): %v", err)
	}
	defer mem.Close()

	dbPath := filepath.Join(t.TempDir(), "test.db")
	sq, err := indexer.OpenStorage("", dbPath, indexer.NewMetrics())
	if err != nil {
		t.Fatalf("OpenStorage(default sqlite): %v", err)
	}
	defer sq.Close()

	if _, err := indexer.OpenStorage("nonexistent-driver", "", nil); err == nil {
		t.Fatal("expected error for unknown storage driver")
	}

	called := false
	indexer.RegisterStorage("custom-test", func(dsn string, metrics *indexer.Metrics) (indexer.Storage, error) {
		called = true
		if dsn != "custom://endpoint" {
			t.Fatalf("unexpected dsn: %s", dsn)
		}
		return indexer.NewMemoryStore(metrics), nil
	})
	custom, err := indexer.OpenStorage("custom-test", "custom://endpoint", nil)
	if err != nil {
		t.Fatalf("OpenStorage(custom-test): %v", err)
	}
	defer custom.Close()
	if !called {
		t.Fatal("expected custom opener to be invoked")
	}
}

func TestStorageBackendsParity(t *testing.T) {
	backends := []struct {
		name string
		open func(t *testing.T) indexer.Storage
	}{
		{
			name: "sqlite",
			open: func(t *testing.T) indexer.Storage {
				s, err := indexer.OpenStorage("sqlite", filepath.Join(t.TempDir(), "parity.db"), indexer.NewMetrics())
				if err != nil {
					t.Fatalf("open sqlite: %v", err)
				}
				return s
			},
		},
		{
			name: "memory",
			open: func(t *testing.T) indexer.Storage {
				s, err := indexer.OpenStorage("memory", "", indexer.NewMetrics())
				if err != nil {
					t.Fatalf("open memory: %v", err)
				}
				return s
			},
		},
	}

	user := common.HexToAddress("0x1111111111111111111111111111111111111111")
	vault := common.HexToAddress("0x2222222222222222222222222222222222222222")
	token := common.HexToAddress("0x3333333333333333333333333333333333333333")
	h1 := common.HexToHash("0x101")
	h2 := common.HexToHash("0x102")
	h3 := common.HexToHash("0x103")
	tx1 := common.HexToHash("0xa01")
	tx2 := common.HexToHash("0xa02")

	for _, tc := range backends {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st := tc.open(t)
			defer st.Close()

			cp, err := st.GetCheckpoint(ctx)
			if err != nil {
				t.Fatalf("GetCheckpoint: %v", err)
			}
			if cp.Initialized {
				t.Fatal("expected uninitialized checkpoint")
			}

			blocks1 := []indexer.BlockRecord{
				{Number: 1, Hash: h1, ParentHash: common.Hash{}, Timestamp: 1700000000},
				{Number: 2, Hash: h2, ParentHash: h1, Timestamp: 1700000012},
			}
			events1 := []indexer.DecodedEvent{
				{
					EventName:       "Deposit",
					ContractAddress: vault,
					Args:            map[string]any{"user": user.Hex(), "amount": "1000"},
					FromAddress:     user.Hex(),
					TokenAddress:    token.Hex(),
					Amount:          big.NewInt(1000),
					BlockTimestamp:  1700000000,
					Raw: types.Log{
						Address:     vault,
						Topics:      []common.Hash{common.HexToHash("0xdead")},
						BlockNumber: 1,
						BlockHash:   h1,
						TxHash:      tx1,
						Index:       0,
					},
				},
			}
			if err := st.CommitBatch(ctx, "31337", blocks1, events1, nil, []common.Address{vault}, 2, h2, 2); err != nil {
				t.Fatalf("CommitBatch 1: %v", err)
			}

			// Commit unconfirmed withdraw at block 3 (safeConfirmed=2).
			blocks2 := []indexer.BlockRecord{
				{Number: 3, Hash: h3, ParentHash: h2, Timestamp: 1700000024},
			}
			events2 := []indexer.DecodedEvent{
				{
					EventName:       "Withdraw",
					ContractAddress: vault,
					Args:            map[string]any{"user": user.Hex(), "amount": "400"},
					FromAddress:     user.Hex(),
					TokenAddress:    token.Hex(),
					Amount:          big.NewInt(400),
					BlockTimestamp:  1700000024,
					Raw: types.Log{
						Address:     vault,
						Topics:      []common.Hash{common.HexToHash("0xbeef")},
						BlockNumber: 3,
						BlockHash:   h3,
						TxHash:      tx2,
						Index:       0,
					},
				},
			}
			if err := st.CommitBatch(ctx, "31337", blocks2, events2, nil, nil, 3, h3, 2); err != nil {
				t.Fatalf("CommitBatch 2: %v", err)
			}

			watched, err := st.ListWatchedContracts(ctx)
			if err != nil || len(watched) != 1 || watched[0] != vault {
				t.Fatalf("unexpected watched contracts: %v, err=%v", watched, err)
			}

			evPage, err := st.QueryEvents(ctx, indexer.EventQuery{Page: 1, PageSize: 10})
			if err != nil || evPage.Total != 2 {
				t.Fatalf("unexpected events total=%d err=%v", evPage.Total, err)
			}

			bals, err := st.GetAccountBalances(ctx, user.Hex(), token.Hex())
			if err != nil || len(bals) != 1 || bals[0].Balance != "1000" {
				t.Fatalf("unexpected balances before rollback: %+v, err=%v", bals, err)
			}

			wits, err := st.GetWithdrawals(ctx, user.Hex(), "pending", 1, 10)
			if err != nil || wits.Total != 1 {
				t.Fatalf("expected 1 pending withdrawal, got %+v, err=%v", wits, err)
			}

			// Rollback to block 2 (erasing block 3 withdraw).
			if err := st.RollbackToBlock(ctx, "31337", 2, h2, 2); err != nil {
				t.Fatalf("RollbackToBlock: %v", err)
			}

			cp, err = st.GetCheckpoint(ctx)
			if err != nil || cp.LastBlock != 2 || cp.LastBlockHash != h2.Hex() {
				t.Fatalf("unexpected checkpoint after rollback: %+v, err=%v", cp, err)
			}
			evPage, err = st.QueryEvents(ctx, indexer.EventQuery{Page: 1, PageSize: 10})
			if err != nil || evPage.Total != 1 {
				t.Fatalf("expected 1 event after rollback, got %d, err=%v", evPage.Total, err)
			}
			wits, err = st.GetWithdrawals(ctx, user.Hex(), "", 1, 10)
			if err != nil || wits.Total != 0 {
				t.Fatalf("expected 0 withdrawals after rollback, got %+v, err=%v", wits, err)
			}
			vols, err := st.GetDailyVolumes(ctx, token.Hex(), "", "")
			if err != nil || len(vols) != 1 || vols[0].Volume != "1000" {
				t.Fatalf("unexpected daily volumes after rollback: %+v, err=%v", vols, err)
			}
		})
	}
}

// --- PostgreSQL stub driver tests ---

type pgStubConnector struct {
	queries *[]string
}

func (c pgStubConnector) Connect(context.Context) (driver.Conn, error) {
	return &pgStubConn{queries: c.queries}, nil
}

func (c pgStubConnector) Driver() driver.Driver { return pgStubDriver{} }

type pgStubDriver struct{}

func (pgStubDriver) Open(string) (driver.Conn, error) { return &pgStubConn{}, nil }

type pgStubConn struct {
	queries *[]string
}

func (c *pgStubConn) Prepare(string) (driver.Stmt, error) { return nil, nil }
func (c *pgStubConn) Close() error                        { return nil }
func (c *pgStubConn) Begin() (driver.Tx, error)           { return pgStubTx{}, nil }
func (c *pgStubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return pgStubTx{}, nil
}
func (c *pgStubConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if c.queries != nil {
		*c.queries = append(*c.queries, query)
	}
	return driver.RowsAffected(1), nil
}
func (c *pgStubConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.queries != nil {
		*c.queries = append(*c.queries, query)
	}
	return &pgStubRows{}, nil
}

type pgStubTx struct{}

func (pgStubTx) Commit() error   { return nil }
func (pgStubTx) Rollback() error { return nil }

type pgStubRows struct{}

func (*pgStubRows) Columns() []string              { return []string{} }
func (*pgStubRows) Close() error                   { return nil }
func (*pgStubRows) Next([]driver.Value) error      { return io.EOF }

func TestPostgresStoreRegistrationAndSQLFlow(t *testing.T) {
	// Empty DSN should be rejected cleanly by the registered postgres opener.
	if _, err := indexer.OpenStorage("postgres", "", nil); err == nil {
		t.Fatal("expected error when postgres DSN is empty")
	}

	var executed []string
	db := sql.OpenDB(pgStubConnector{queries: &executed})
	st, err := indexer.NewPostgresStoreFromDB(db, indexer.NewMetrics())
	if err != nil {
		t.Fatalf("NewPostgresStoreFromDB: %v", err)
	}
	defer st.Close()

	// Verify schema DDL ran with PostgreSQL types (NUMERIC(78,0), JSONB).
	joined := strings.Join(executed, "\n")
	if !strings.Contains(joined, "NUMERIC(78,0)") || !strings.Contains(joined, "JSONB") {
		t.Fatalf("expected PostgreSQL DDL with NUMERIC(78,0) and JSONB, got:\n%s", joined)
	}

	ctx := context.Background()
	h1 := common.HexToHash("0x101")
	if err := st.CommitBatch(ctx, "1", []indexer.BlockRecord{{Number: 1, Hash: h1}}, nil, nil, nil, 1, h1, 1); err != nil {
		t.Fatalf("PostgresStore.CommitBatch: %v", err)
	}
	if err := st.RollbackToBlock(ctx, "1", 0, common.Hash{}, 0); err != nil {
		t.Fatalf("PostgresStore.RollbackToBlock: %v", err)
	}
}

// --- Kafka store & REST producer tests ---

func TestKafkaStoreAndHTTPProducer(t *testing.T) {
	ctx := context.Background()
	prod := indexer.NewMemoryKafkaProducer()
	ks, err := indexer.NewKafkaStore(indexer.NewMemoryStore(nil), prod, "chain.events", indexer.NewMetrics())
	if err != nil {
		t.Fatalf("NewKafkaStore: %v", err)
	}
	defer ks.Close()

	vault := common.HexToAddress("0x2222222222222222222222222222222222222222")
	user := common.HexToAddress("0x1111111111111111111111111111111111111111")
	h1 := common.HexToHash("0x101")
	tx1 := common.HexToHash("0xa01")

	err = ks.CommitBatch(
		ctx,
		"31337",
		[]indexer.BlockRecord{{Number: 1, Hash: h1, Timestamp: 1700000000}},
		[]indexer.DecodedEvent{{
			EventName:       "Deposit",
			ContractAddress: vault,
			Args:            map[string]any{"user": user.Hex(), "amount": "500"},
			FromAddress:     user.Hex(),
			TokenAddress:    vault.Hex(),
			Amount:          big.NewInt(500),
			BlockTimestamp:  1700000000,
			Raw: types.Log{
				Address:     vault,
				Topics:      []common.Hash{common.HexToHash("0xdead")},
				BlockNumber: 1,
				BlockHash:   h1,
				TxHash:      tx1,
				Index:       0,
			},
		}},
		nil,
		[]common.Address{vault},
		1, h1, 1,
	)
	if err != nil {
		t.Fatalf("KafkaStore.CommitBatch: %v", err)
	}

	if err := ks.RollbackToBlock(ctx, "31337", 0, common.Hash{}, 0); err != nil {
		t.Fatalf("KafkaStore.RollbackToBlock: %v", err)
	}

	msgs := prod.Messages()
	if len(msgs) != 2 {
		t.Fatalf("expected 2 kafka messages (1 event + 1 reorg), got %d", len(msgs))
	}

	var env1, env2 indexer.KafkaEnvelope
	if err := json.Unmarshal(msgs[0].Value, &env1); err != nil || env1.Type != "event" || env1.Amount != "500" {
		t.Fatalf("unexpected first kafka message: %s, err=%v", string(msgs[0].Value), err)
	}
	if err := json.Unmarshal(msgs[1].Value, &env2); err != nil || env2.Type != "reorg" || env2.AncestorBlock != 0 {
		t.Fatalf("unexpected second kafka message: %s, err=%v", string(msgs[1].Value), err)
	}

	// Test HTTPKafkaProducer using an in-process RoundTripper (no TCP socket required).
	var gotPath, gotCT string
	var gotBody []byte
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		gotPath = r.URL.Path
		gotCT = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"offsets":[]}`)),
			Header:     make(http.Header),
		}, nil
	})

	httpProd := indexer.NewHTTPKafkaProducerWithClient("http://kafka-rest.local", &http.Client{Transport: rt})
	if err := httpProd.Publish(ctx, msgs[:1]); err != nil {
		t.Fatalf("HTTPKafkaProducer.Publish: %v", err)
	}
	if gotPath != "/topics/chain.events" || gotCT != "application/vnd.kafka.json.v2+json" || !strings.Contains(string(gotBody), `"records"`) {
		t.Fatalf("unexpected REST proxy request: path=%s ct=%s body=%s", gotPath, gotCT, string(gotBody))
	}

	// Test OpenStorage("kafka", ...) with sqlite backing state.
	stateDB := filepath.Join(t.TempDir(), "kafka_state.db")
	stFromDSN, err := indexer.OpenStorage("kafka", "topic=evm.logs&state=sqlite&state_dsn="+stateDB, indexer.NewMetrics())
	if err != nil {
		t.Fatalf("OpenStorage(kafka): %v", err)
	}
	defer stFromDSN.Close()
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
