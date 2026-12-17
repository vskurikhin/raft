package store

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"slices"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	stateTermKey          = "currentTerm"
	stateVoteKey          = "votedFor"
	stateSnapshotIndexKey = "lastSnapshotIndex"
	stateSnapshotTermKey  = "lastSnapshotTerm"
)

var errAtomicWrite = errors.New("atomic storage requires StoreState")

func isStateKey(key string) bool {
	switch key {
	case stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey:
		return true
	default:
		return false
	}
}

//nolint:gocritic // Структуру копируем при передаче по значению, а срез ConfigServers — отдельно.
func clonePersistentState(state contract.PersistentState) contract.PersistentState {
	if len(state.SnapshotConfiguration.ConfigServers) == 0 {
		state.SnapshotConfiguration.ConfigServers = nil
	} else {
		state.SnapshotConfiguration.ConfigServers = slices.Clone(state.SnapshotConfiguration.ConfigServers)
	}
	return state
}

//nolint:gocritic // Из копии состояния читаем только выбранное числовое поле.
func stateScalar(state contract.PersistentState, key string) ([]byte, error) {
	var value int
	switch key {
	case stateTermKey:
		value = state.CurrentTerm
	case stateVoteKey:
		value = state.VotedFor
	case stateSnapshotIndexKey:
		value = state.LastSnapshotIndex
	case stateSnapshotTermKey:
		value = state.LastSnapshotTerm
	default:
		return nil, fmt.Errorf("unknown persistent state key %q", key)
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

//nolint:gocritic // Сравниваем копии метаданных снимков, не изменяя элементы ConfigServers.
func sameSnapshot(a, b contract.PersistentState) bool {
	return a.LastSnapshotIndex == b.LastSnapshotIndex && a.LastSnapshotTerm == b.LastSnapshotTerm &&
		a.SnapshotID == b.SnapshotID && a.SnapshotConfigIndex == b.SnapshotConfigIndex &&
		slices.Equal(a.SnapshotConfiguration.ConfigServers, b.SnapshotConfiguration.ConfigServers)
}

//nolint:gocritic // Из копий прежнего и нового состояния читаем только числовые поля.
func validateStateTransition(old, next contract.PersistentState) error {
	if next.CurrentTerm < old.CurrentTerm {
		return errors.New("current term cannot decrease")
	}
	if next.CurrentTerm == old.CurrentTerm && old.VotedFor >= 0 && next.VotedFor != old.VotedFor {
		return errors.New("vote cannot change within the same term")
	}
	if next.LastSnapshotIndex < old.LastSnapshotIndex {
		return errors.New("snapshot index cannot decrease")
	}
	return nil
}

//nolint:gocritic // Проверяем копию состояния. Список серверов используем только для чтения.
func validateAtomicState(state contract.PersistentState, entries []encodedLogEntry) error {
	if state.CurrentTerm < 0 || state.VotedFor < -1 {
		return errors.New("invalid persistent term or vote")
	}
	if state.LastSnapshotIndex == -1 && state.LastSnapshotTerm == -1 {
		if state.SnapshotID != "" || state.SnapshotConfigIndex != -1 || len(state.SnapshotConfiguration.ConfigServers) != 0 {
			return errors.New("snapshot reference without snapshot boundary")
		}
		if len(entries) > 0 && entries[0].index != 0 {
			return errors.New("log without snapshot must start at zero")
		}
	} else {
		if state.LastSnapshotIndex < 0 || state.LastSnapshotTerm < 0 || state.LastSnapshotTerm > state.CurrentTerm ||
			state.SnapshotID == "" || state.SnapshotConfigIndex < 0 || state.SnapshotConfigIndex > state.LastSnapshotIndex {
			return errors.New("invalid snapshot reference")
		}
		if err := validateStateConfiguration(state.SnapshotConfiguration); err != nil {
			return err
		}
	}
	return validateAtomicEntries(state, entries)
}

//nolint:gocritic // Сверяем записи с копией состояния, не изменяя конфигурацию снимка.
func validateAtomicEntries(state contract.PersistentState, entries []encodedLogEntry) error {
	for i, entry := range entries {
		if entry.term > state.CurrentTerm {
			return errors.New("log term exceeds current term")
		}
		if i > 0 && entry.index != entries[i-1].index+1 {
			return errors.New("log index gap")
		}
		if entry.index == state.LastSnapshotIndex && entry.term != state.LastSnapshotTerm {
			return errors.New("snapshot boundary term mismatch")
		}
		if entry.index > state.LastSnapshotIndex && (i == 0 || entries[i-1].index <= state.LastSnapshotIndex) &&
			entry.index != state.LastSnapshotIndex+1 {
			return errors.New("log suffix does not follow snapshot")
		}
		if state.SnapshotID != "" && entry.index == state.SnapshotConfigIndex && entry.typ == contract.LogConfiguration {
			data, err := decodeLogData(entry.typ, entry.data)
			if err != nil {
				return err
			}
			var cfg contract.Configuration
			if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&cfg); err != nil {
				return fmt.Errorf("decode configuration entry: %w", err)
			}
			if !slices.Equal(cfg.ConfigServers, state.SnapshotConfiguration.ConfigServers) {
				return errors.New("snapshot configuration mismatch")
			}
		}
	}
	return nil
}

func validateStateConfiguration(cfg contract.Configuration) error {
	if len(cfg.ConfigServers) == 0 {
		return errors.New("snapshot configuration has no servers")
	}
	ids := make(map[contract.ServerID]bool)
	addresses := make(map[contract.ServerAddress]bool)
	voter := false
	for _, server := range cfg.ConfigServers {
		if server.Address == "" || ids[server.ID] || addresses[server.Address] {
			return errors.New("invalid snapshot configuration server")
		}
		if server.Suffrage != contract.Voter && server.Suffrage != contract.Nonvoter {
			return errors.New("invalid snapshot server suffrage")
		}
		ids[server.ID], addresses[server.Address] = true, true
		voter = voter || server.Suffrage == contract.Voter
	}
	if !voter {
		return errors.New("snapshot configuration has no voters")
	}
	return nil
}

//nolint:gocritic // Параметры передаём по значению. Записи из Entries кодируем в отдельный срез.
func atomicEntries(existing []encodedLogEntry, exists bool, write contract.StateWrite) ([]encodedLogEntry, error) {
	if !exists && write.Mode != contract.ReplaceLog {
		return nil, errors.New("initial atomic state requires ReplaceLog")
	}
	encoded, err := encodeLogEntries(write.Entries)
	if err != nil {
		return nil, err
	}
	switch write.Mode {
	case contract.KeepLog:
		if len(write.Entries) != 0 || write.FromIndex != 0 {
			return nil, errors.New("invalid KeepLog fields")
		}
		return slices.Clone(existing), nil
	case contract.ReplaceLog:
		return encoded, nil
	case contract.ReplaceSuffix:
		cache := logCache{exists: true, entries: existing}
		if err := checkStoreRange(&cache, write.FromIndex, encoded); err != nil {
			return nil, err
		}
		keep := 0
		if len(existing) > 0 {
			keep = write.FromIndex - existing[0].index
		}
		return append(slices.Clone(existing[:keep]), encoded...), nil
	default:
		return nil, errors.New("unknown state write mode")
	}
}
