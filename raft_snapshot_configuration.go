package raft

import (
	"errors"
	"fmt"
	"slices"
)

func copySnapshotConfiguration(cfg Configuration) Configuration {
	return Configuration{ConfigServers: slices.Clone(cfg.ConfigServers)}
}

func copySnapshotMeta(meta *SnapshotMeta) SnapshotMeta {
	copied := *meta
	copied.Configuration = copySnapshotConfiguration(meta.Configuration)
	return copied
}

// configurationAtIndexLocked возвращает конфигурацию на заданном
// индексе и индекс её последнего изменения. За основу берётся
// конфигурация снимка или начальный состав кластера. Во втором случае
// запись конфигурации с индексом 0 заменяет начальный состав.
// Требует удержания cm.mu.
func (cm *ConsensusModule) configurationAtIndexLocked(index int) (Configuration, int, error) {
	if index < 0 {
		return Configuration{}, -1, ErrNothingNewToSnapshot
	}
	cfg := cm.cmState.initialConfiguration
	configIndex, startIndex := 0, -1
	if len(cfg.ConfigServers) == 0 {
		cfg = Configuration{ConfigServers: []ConfigServer{
			{ID: ServerID(cm.id), Address: ServerAddress(fmt.Sprint(cm.id)), Suffrage: Voter},
		}}
		for _, id := range cm.peerIds {
			cfg.ConfigServers = append(cfg.ConfigServers, ConfigServer{
				ID: ServerID(id), Address: ServerAddress(fmt.Sprint(id)), Suffrage: Voter,
			})
		}
	}
	if meta := cm.cmState.snapshotMeta; meta != nil && len(meta.Configuration.ConfigServers) > 0 {
		if index < meta.Index {
			return Configuration{}, -1, errors.New("configuration index precedes snapshot base")
		}
		if err := checkRetainedSnapshotConfiguration(meta, cm.cmState.log); err != nil {
			return Configuration{}, -1, err
		}
		cfg, configIndex, startIndex = meta.Configuration, meta.ConfigIndex, meta.Index
	}
	for _, entry := range cm.cmState.log {
		if entry.Index <= startIndex || entry.Index > index || entry.Type != LogConfiguration {
			continue
		}
		next, err := DecodeConfiguration(entry.Data)
		if err != nil {
			return Configuration{}, -1, err
		}
		if err := checkConfiguration(next); err != nil {
			return Configuration{}, -1, err
		}
		cfg, configIndex = next, entry.Index
	}
	return copySnapshotConfiguration(cfg), configIndex, nil
}

func checkRetainedSnapshotConfiguration(meta *SnapshotMeta, entries []LogEntry) error {
	for _, entry := range entries {
		if entry.Index != meta.ConfigIndex || entry.Type != LogConfiguration {
			continue
		}
		cfg, err := DecodeConfiguration(entry.Data)
		if err != nil {
			return err
		}
		if !slices.Equal(cfg.ConfigServers, meta.Configuration.ConfigServers) {
			return errors.New("snapshot configuration mismatch")
		}
	}
	return nil
}

// snapshotConfigurations восстанавливает committed и latest из снимка.
// Записи LogConfiguration после индекса снимка обновляют только latest,
// поскольку их наличие в журнале не доказывает фиксацию.
func snapshotConfigurations(meta *SnapshotMeta, entries []LogEntry) (configurations, error) {
	result := configurations{
		committed: copySnapshotConfiguration(meta.Configuration), committedIndex: meta.ConfigIndex,
		latest: copySnapshotConfiguration(meta.Configuration), latestIndex: meta.ConfigIndex,
	}
	for _, entry := range entries {
		if entry.Index <= meta.Index || entry.Type != LogConfiguration {
			continue
		}
		cfg, err := DecodeConfiguration(entry.Data)
		if err != nil {
			return configurations{}, err
		}
		if err := checkConfiguration(cfg); err != nil {
			return configurations{}, err
		}
		result.latest, result.latestIndex = cfg, entry.Index
	}
	return result, nil
}
