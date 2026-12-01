package indexer

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

var (
	ErrNoTopics        = errors.New("log has no topics")
	ErrUnknownEventSig = errors.New("unknown event signature")
)

// Decoder decodes raw Ethereum event logs using registered contract ABIs
// and tracks dynamically discovered child contracts from factory events.
type Decoder struct {
	mu               sync.RWMutex
	eventsByTopic    map[common.Hash]abi.Event
	watchedAddresses map[common.Address]struct{}
	factories        map[common.Address][]FactorySpec
}

// NewDecoder creates a Decoder initialized with optional watched addresses and factory specs.
func NewDecoder(initialAddresses []common.Address, factories []FactorySpec) *Decoder {
	d := &Decoder{
		eventsByTopic:    make(map[common.Hash]abi.Event),
		watchedAddresses: make(map[common.Address]struct{}),
		factories:        make(map[common.Address][]FactorySpec),
	}
	for _, addr := range initialAddresses {
		d.watchedAddresses[addr] = struct{}{}
	}
	for _, f := range factories {
		d.watchedAddresses[f.FactoryAddress] = struct{}{}
		d.factories[f.FactoryAddress] = append(d.factories[f.FactoryAddress], f)
	}
	return d
}

// RegisterABI parses and registers all events from a JSON ABI string.
func (d *Decoder) RegisterABI(abiJSON string) error {
	parsed, err := abi.JSON(strings.NewReader(abiJSON))
	if err != nil {
		return fmt.Errorf("parse abi: %w", err)
	}
	d.RegisterParsedABI(parsed)
	return nil
}

// RegisterParsedABI registers all events from a pre-parsed abi.ABI.
func (d *Decoder) RegisterParsedABI(parsed abi.ABI) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ev := range parsed.Events {
		d.eventsByTopic[ev.ID] = ev
	}
}

// AddWatchedAddress adds a contract address to the watched set.
// Returns true if the address was newly added.
func (d *Decoder) AddWatchedAddress(addr common.Address) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.watchedAddresses[addr]; exists {
		return false
	}
	d.watchedAddresses[addr] = struct{}{}
	return true
}

// WatchedAddresses returns a snapshot slice of all watched contract addresses.
func (d *Decoder) WatchedAddresses() []common.Address {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.watchedAddresses) == 0 {
		return nil
	}
	out := make([]common.Address, 0, len(d.watchedAddresses))
	for addr := range d.watchedAddresses {
		out = append(out, addr)
	}
	return out
}

// Decode decodes a single Ethereum log into a DecodedEvent.
// If the event is a configured factory creation event, it also returns the
// newly discovered child contract address.
func (d *Decoder) Decode(lg types.Log, blockTimestamp uint64) (*DecodedEvent, *common.Address, error) {
	if len(lg.Topics) == 0 {
		return nil, nil, ErrNoTopics
	}

	d.mu.RLock()
	ev, ok := d.eventsByTopic[lg.Topics[0]]
	factorySpecs := d.factories[lg.Address]
	d.mu.RUnlock()

	if !ok {
		return nil, nil, fmt.Errorf("%w: %s", ErrUnknownEventSig, lg.Topics[0].Hex())
	}

	rawArgs := make(map[string]any)
	// Unpack non-indexed arguments from log.Data.
	if len(ev.Inputs.NonIndexed()) > 0 {
		if err := ev.Inputs.UnpackIntoMap(rawArgs, lg.Data); err != nil {
			return nil, nil, fmt.Errorf("unpack non-indexed %s: %w", ev.Name, err)
		}
	}
	// Unpack indexed arguments from topics[1:].
	var indexed abi.Arguments
	for _, arg := range ev.Inputs {
		if arg.Indexed {
			indexed = append(indexed, arg)
		}
	}
	if len(indexed) > 0 {
		if err := abi.ParseTopicsIntoMap(rawArgs, indexed, lg.Topics[1:]); err != nil {
			return nil, nil, fmt.Errorf("unpack indexed %s: %w", ev.Name, err)
		}
	}

	normalized := make(map[string]any, len(rawArgs))
	for k, v := range rawArgs {
		normalized[k] = normalizeABIValue(v)
	}
	fmt.Printf("\033[32m%s %s %v\033[0m\n", lg.Address, ev.Name, rawArgs)

	decoded := &DecodedEvent{
		EventName:       ev.Name,
		ContractAddress: lg.Address,
		Args:            normalized,
		Raw:             lg,
		BlockTimestamp:  blockTimestamp,
		TokenAddress:    lg.Address.Hex(),
	}
	extractStandardFields(decoded, rawArgs)

	var newChild *common.Address
	for _, spec := range factorySpecs {
		if spec.EventName == ev.Name {
			if rawVal, exists := rawArgs[spec.ChildField]; exists {
				if addr, ok := rawVal.(common.Address); ok && addr != (common.Address{}) {
					if d.AddWatchedAddress(addr) {
						childCopy := addr
						newChild = &childCopy
					}
				}
			}
		}
	}

	return decoded, newChild, nil
}

func extractStandardFields(d *DecodedEvent, args map[string]any) {
	if v, ok := firstAddress(args, "from", "sender", "owner", "user", "account"); ok {
		d.FromAddress = v.Hex()
	}
	if v, ok := firstAddress(args, "to", "recipient", "receiver"); ok {
		d.ToAddress = v.Hex()
	}
	if v, ok := firstAddress(args, "token", "asset"); ok {
		d.TokenAddress = v.Hex()
	}
	if v, ok := firstBigInt(args, "amount", "value", "assets", "wad"); ok {
		d.Amount = v
	}
}

func firstAddress(args map[string]any, keys ...string) (common.Address, bool) {
	for _, k := range keys {
		if raw, ok := args[k]; ok {
			if addr, ok := raw.(common.Address); ok {
				return addr, true
			}
		}
	}
	return common.Address{}, false
}

func firstBigInt(args map[string]any, keys ...string) (*big.Int, bool) {
	for _, k := range keys {
		if raw, ok := args[k]; ok {
			if bi, ok := raw.(*big.Int); ok && bi != nil {
				return new(big.Int).Set(bi), true
			}
		}
	}
	return nil, false
}

func normalizeABIValue(v any) any {
	switch val := v.(type) {
	case *big.Int:
		if val == nil {
			return "0"
		}
		return val.String()
	case common.Address:
		return val.Hex()
	case common.Hash:
		return val.Hex()
	case []byte:
		return "0x" + hex.EncodeToString(val)
	default:
		rv := reflect.ValueOf(v)
		if rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 {
			b := make([]byte, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				b[i] = byte(rv.Index(i).Uint())
			}
			return "0x" + hex.EncodeToString(b)
		}
		return v
	}
}
