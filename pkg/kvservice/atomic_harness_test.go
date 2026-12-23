package kvservice

import (
	"sync/atomic"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

type observedManagedSnapshots struct {
	contract.ManagedSnapshotStore
	enabled atomic.Bool
}

func (s *observedManagedSnapshots) EnableManagedRetention() error {
	if err := s.ManagedSnapshotStore.EnableManagedRetention(); err != nil {
		return err
	}
	s.enabled.Store(true)
	return nil
}

// newAtomicKVTest создаёт сервис с обязательным атомарным хранением
// и проверяет, что при создании сервиса успешно вызван EnableManagedRetention.
func newAtomicKVTest(t *testing.T, cfg *Config, ready <-chan any) *KVService {
	t.Helper()
	cfg.RequireAtomicStorage = true
	if cfg.SnapshotStore == nil {
		cfg.SnapshotStore = store.NewInmemSnapshot()
	}
	managed, ok := cfg.SnapshotStore.(contract.ManagedSnapshotStore)
	if !ok {
		t.Fatal("test snapshot store is not managed")
	}
	observed := &observedManagedSnapshots{ManagedSnapshotStore: managed}
	cfg.SnapshotStore = observed
	kvs := New(cfg, ready)
	if !observed.enabled.Load() {
		t.Fatal("KV constructor did not select atomic managed snapshots")
	}
	return kvs
}
