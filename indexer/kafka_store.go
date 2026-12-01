package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
)

var _ Storage = (*KafkaStore)(nil)

func init() {
	RegisterStorage("kafka", OpenKafkaStorageFromDSN)
}

// KafkaMessage represents a single message published to a Kafka topic.
type KafkaMessage struct {
	Topic string `json:"topic"`
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// KafkaEnvelope is the canonical JSON payload emitted by KafkaStore for both
// indexed blockchain events ("event") and chain reorganization notices ("reorg").
type KafkaEnvelope struct {
	Type            string         `json:"type"` // "event" or "reorg"
	ChainID         string         `json:"chain_id"`
	BlockNumber     uint64         `json:"block_number,omitempty"`
	BlockHash       string         `json:"block_hash,omitempty"`
	TxHash          string         `json:"tx_hash,omitempty"`
	LogIndex        uint           `json:"log_index,omitempty"`
	ContractAddress string         `json:"contract_address,omitempty"`
	EventName       string         `json:"event_name,omitempty"`
	FromAddress     string         `json:"from_address,omitempty"`
	ToAddress       string         `json:"to_address,omitempty"`
	TokenAddress    string         `json:"token_address,omitempty"`
	Amount          string         `json:"amount,omitempty"`
	Args            map[string]any `json:"args,omitempty"`
	BlockTimestamp  uint64         `json:"block_timestamp,omitempty"`
	AncestorBlock   uint64         `json:"ancestor_block,omitempty"`
	AncestorHash    string         `json:"ancestor_hash,omitempty"`
	PublishedAt     int64          `json:"published_at"`
}

// KafkaProducer abstracts the underlying Kafka transport (e.g. Confluent REST Proxy /
// Redpanda Pandaproxy, Sarama, kafka-go, or an in-memory test producer).
type KafkaProducer interface {
	Publish(ctx context.Context, msgs []KafkaMessage) error
	Close() error
}

// HTTPKafkaProducer publishes messages via Kafka REST Proxy v2 / Redpanda Pandaproxy
// using standard library net/http (zero external dependencies).
type HTTPKafkaProducer struct {
	endpoint string
	client   *http.Client
}

// NewHTTPKafkaProducer creates an HTTPKafkaProducer targeting a Kafka REST Proxy base URL.
func NewHTTPKafkaProducer(endpoint string, timeout time.Duration) *HTTPKafkaProducer {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return NewHTTPKafkaProducerWithClient(endpoint, &http.Client{Timeout: timeout})
}

// NewHTTPKafkaProducerWithClient creates an HTTPKafkaProducer with a custom *http.Client.
func NewHTTPKafkaProducerWithClient(endpoint string, client *http.Client) *HTTPKafkaProducer {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPKafkaProducer{
		endpoint: strings.TrimRight(endpoint, "/"),
		client:   client,
	}
}

type restProxyRecord struct {
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value"`
}

type restProxyPayload struct {
	Records []restProxyRecord `json:"records"`
}

// Publish groups messages by topic and POSTs them to /topics/{topic}.
func (p *HTTPKafkaProducer) Publish(ctx context.Context, msgs []KafkaMessage) error {
	if len(msgs) == 0 {
		return nil
	}
	byTopic := make(map[string][]restProxyRecord)
	for _, m := range msgs {
		byTopic[m.Topic] = append(byTopic[m.Topic], restProxyRecord{
			Key:   m.Key,
			Value: json.RawMessage(m.Value),
		})
	}

	for topic, recs := range byTopic {
		body, err := json.Marshal(restProxyPayload{Records: recs})
		if err != nil {
			return fmt.Errorf("marshal kafka rest payload: %w", err)
		}
		target := fmt.Sprintf("%s/topics/%s", p.endpoint, url.PathEscape(topic))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("build kafka rest request: %w", err)
		}
		req.Header.Set("Content-Type", "application/vnd.kafka.json.v2+json")
		req.Header.Set("Accept", "application/vnd.kafka.v2+json")

		resp, err := p.client.Do(req)
		if err != nil {
			return fmt.Errorf("kafka rest publish %s: %w", topic, err)
		}
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("kafka rest publish %s status %d: %s", topic, resp.StatusCode, strings.TrimSpace(string(respBody)))
		}
	}
	return nil
}

// Close implements KafkaProducer.
func (p *HTTPKafkaProducer) Close() error {
	return nil
}

// MemoryKafkaProducer captures published Kafka messages in memory (useful for tests & dry-runs).
type MemoryKafkaProducer struct {
	mu   sync.RWMutex
	msgs []KafkaMessage
}

// NewMemoryKafkaProducer creates a thread-safe in-memory KafkaProducer.
func NewMemoryKafkaProducer() *MemoryKafkaProducer {
	return &MemoryKafkaProducer{}
}

// Publish appends messages to the in-memory log.
func (p *MemoryKafkaProducer) Publish(ctx context.Context, msgs []KafkaMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, msgs...)
	return nil
}

// Messages returns a copy of all published messages.
func (p *MemoryKafkaProducer) Messages() []KafkaMessage {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]KafkaMessage, len(p.msgs))
	copy(out, p.msgs)
	return out
}

// Close implements KafkaProducer.
func (p *MemoryKafkaProducer) Close() error {
	return nil
}

// KafkaStore implements Storage by pairing a local state Storage (for checkpoints,
// reorg detection, and query endpoints) with a KafkaProducer that streams every
// committed event and reorg rollback notification to a Kafka topic.
type KafkaStore struct {
	state    Storage
	producer KafkaProducer
	topic    string
}

// NewKafkaStore constructs a KafkaStore. If state is nil, a MemoryStore is used.
func NewKafkaStore(state Storage, producer KafkaProducer, topic string, metrics *Metrics) (*KafkaStore, error) {
	if producer == nil {
		return nil, fmt.Errorf("kafka producer is required")
	}
	if state == nil {
		state = NewMemoryStore(metrics)
	}
	if strings.TrimSpace(topic) == "" {
		topic = "chain.events"
	}
	return &KafkaStore{
		state:    state,
		producer: producer,
		topic:    topic,
	}, nil
}

// OpenKafkaStorageFromDSN opens a KafkaStore from a query-string style DSN such as:
// "endpoint=http://localhost:8082&topic=chain.events&state=sqlite&state_dsn=kafka_state.db"
// If endpoint is omitted or "memory", an in-memory KafkaProducer is used.
func OpenKafkaStorageFromDSN(dsn string, metrics *Metrics) (Storage, error) {
	vals, err := url.ParseQuery(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse kafka dsn: %w", err)
	}

	topic := vals.Get("topic")
	if topic == "" {
		topic = "chain.events"
	}
	stateDriver := vals.Get("state")
	if stateDriver == "" {
		stateDriver = "memory"
	}
	stateDSN := vals.Get("state_dsn")

	stateStore, err := OpenStorage(stateDriver, stateDSN, metrics)
	if err != nil {
		return nil, fmt.Errorf("open kafka backing state (%s): %w", stateDriver, err)
	}

	endpoint := strings.TrimSpace(vals.Get("endpoint"))
	var producer KafkaProducer
	if endpoint == "" || strings.EqualFold(endpoint, "memory") {
		producer = NewMemoryKafkaProducer()
	} else {
		producer = NewHTTPKafkaProducer(endpoint, 10*time.Second)
	}

	return NewKafkaStore(stateStore, producer, topic, metrics)
}

// Close closes both the Kafka producer and the backing state store.
func (k *KafkaStore) Close() error {
	pErr := k.producer.Close()
	sErr := k.state.Close()
	if pErr != nil {
		return pErr
	}
	return sErr
}

// GetCheckpoint delegates to the backing state store.
func (k *KafkaStore) GetCheckpoint(ctx context.Context) (Checkpoint, error) {
	return k.state.GetCheckpoint(ctx)
}

// GetBlockByNumber delegates to the backing state store.
func (k *KafkaStore) GetBlockByNumber(ctx context.Context, blockNum uint64) (*BlockRecord, error) {
	return k.state.GetBlockByNumber(ctx, blockNum)
}

// ListWatchedContracts delegates to the backing state store.
func (k *KafkaStore) ListWatchedContracts(ctx context.Context) ([]common.Address, error) {
	return k.state.ListWatchedContracts(ctx)
}

// CommitBatch persists the batch to the backing state store and publishes all
// decoded events in the batch to the configured Kafka topic.
func (k *KafkaStore) CommitBatch(
	ctx context.Context,
	chainID string,
	blocks []BlockRecord,
	events []DecodedEvent,
	decodeErrors []DecodeErrorRecord,
	newContracts []common.Address,
	checkpointBlock uint64,
	checkpointHash common.Hash,
	safeConfirmedBlock uint64,
) error {
	if err := k.state.CommitBatch(
		ctx, chainID, blocks, events, decodeErrors, newContracts,
		checkpointBlock, checkpointHash, safeConfirmedBlock,
	); err != nil {
		return err
	}

	if len(events) == 0 {
		return nil
	}

	now := time.Now().Unix()
	msgs := make([]KafkaMessage, 0, len(events))
	for _, ev := range events {
		amt := "0"
		if ev.Amount != nil {
			amt = ev.Amount.String()
		}
		env := KafkaEnvelope{
			Type:            "event",
			ChainID:         chainID,
			BlockNumber:     ev.Raw.BlockNumber,
			BlockHash:       ev.Raw.BlockHash.Hex(),
			TxHash:          ev.Raw.TxHash.Hex(),
			LogIndex:        ev.Raw.Index,
			ContractAddress: ev.ContractAddress.Hex(),
			EventName:       ev.EventName,
			FromAddress:     ev.FromAddress,
			ToAddress:       ev.ToAddress,
			TokenAddress:    ev.TokenAddress,
			Amount:          amt,
			Args:            ev.Args,
			BlockTimestamp:  ev.BlockTimestamp,
			PublishedAt:     now,
		}
		payload, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("marshal kafka event: %w", err)
		}
		msgs = append(msgs, KafkaMessage{
			Topic: k.topic,
			Key:   ev.ContractAddress.Hex(),
			Value: payload,
		})
	}
	return k.producer.Publish(ctx, msgs)
}

// RollbackToBlock rolls back the backing state store and emits a "reorg" control
// message to Kafka so downstream consumers can revert state past ancestorBlock.
func (k *KafkaStore) RollbackToBlock(ctx context.Context, chainID string, ancestorBlock uint64, ancestorHash common.Hash, safeConfirmedBlock uint64) error {
	if err := k.state.RollbackToBlock(ctx, chainID, ancestorBlock, ancestorHash, safeConfirmedBlock); err != nil {
		return err
	}

	env := KafkaEnvelope{
		Type:          "reorg",
		ChainID:       chainID,
		AncestorBlock: ancestorBlock,
		AncestorHash:  ancestorHash.Hex(),
		PublishedAt:   time.Now().Unix(),
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal kafka reorg: %w", err)
	}
	return k.producer.Publish(ctx, []KafkaMessage{{
		Topic: k.topic,
		Key:   chainID,
		Value: payload,
	}})
}

// ReplayDerivedState delegates to the backing state store.
func (k *KafkaStore) ReplayDerivedState(ctx context.Context, safeConfirmedBlock uint64) error {
	return k.state.ReplayDerivedState(ctx, safeConfirmedBlock)
}

// QueryEvents delegates to the backing state store.
func (k *KafkaStore) QueryEvents(ctx context.Context, q EventQuery) (PageResult[RawEventRecord], error) {
	return k.state.QueryEvents(ctx, q)
}

// GetAccountBalances delegates to the backing state store.
func (k *KafkaStore) GetAccountBalances(ctx context.Context, account, token string) ([]BalanceRecord, error) {
	return k.state.GetAccountBalances(ctx, account, token)
}

// GetDailyVolumes delegates to the backing state store.
func (k *KafkaStore) GetDailyVolumes(ctx context.Context, token, fromDay, toDay string) ([]DailyVolumeRecord, error) {
	return k.state.GetDailyVolumes(ctx, token, fromDay, toDay)
}

// GetWithdrawals delegates to the backing state store.
func (k *KafkaStore) GetWithdrawals(ctx context.Context, account, status string, page, pageSize int) (PageResult[WithdrawalRecord], error) {
	return k.state.GetWithdrawals(ctx, account, status, page, pageSize)
}

// GetDecodeErrors delegates to the backing state store.
func (k *KafkaStore) GetDecodeErrors(ctx context.Context) ([]DecodeErrorRecord, error) {
	return k.state.GetDecodeErrors(ctx)
}
