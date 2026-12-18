package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type memorySnapshot struct {
	meta contract.SnapshotMeta
	data []byte
}

// InmemSnapshot хранит снимки в памяти. При перезапуске процесса они теряются.
// В обычном режиме только приёмник из последнего вызова Create может
// опубликовать снимок. До вызова Close прежний снимок остаётся доступным.
// При отмене записи через Cancel прежний снимок сохраняется.
//
// В управляемом режиме приёмники независимы, а опубликованные снимки
// хранятся до явной очистки методом ReapSnapshots.
type InmemSnapshot struct {
	mu        sync.Mutex
	managed   bool
	sequence  uint64
	pending   map[string]*InmemSnapshotSink
	published map[string]memorySnapshot
}

var _ contract.ManagedSnapshotStore = (*InmemSnapshot)(nil)

func NewInmemSnapshot() *InmemSnapshot {
	return &InmemSnapshot{pending: make(map[string]*InmemSnapshotSink), published: make(map[string]memorySnapshot)}
}

// EnableManagedRetention включает управляемое хранение снимков.
// Включить его можно только до первого Create. Повторный вызов после
// включения возвращает nil. Отключить этот режим нельзя.
func (s *InmemSnapshot) EnableManagedRetention() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.managed {
		return nil
	}
	if s.sequence != 0 {
		return errors.New("raft: managed retention must be enabled before Create")
	}
	s.managed = true
	return nil
}

func (s *InmemSnapshot) Create(
	index, term, configIndex int, configuration contract.Configuration,
) (contract.SnapshotSink, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[string]*InmemSnapshotSink)
		s.published = make(map[string]memorySnapshot)
	}
	s.sequence++
	id := fmt.Sprintf("snapshot-%d-%d-%020d", term, index, s.sequence)
	meta := cloneMeta(&contract.SnapshotMeta{
		Version: contract.ProtocolVersion, ID: id, Index: index, Term: term,
		ConfigIndex: configIndex, Configuration: configuration,
	})
	sink := &InmemSnapshotSink{store: s, meta: *meta}
	if !s.managed {
		clear(s.pending)
	}
	s.pending[id] = sink
	return sink, nil
}

func (s *InmemSnapshot) List() ([]*contract.SnapshotMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	metas := make([]*contract.SnapshotMeta, 0, len(s.published))
	for _, snapshot := range s.published {
		metas = append(metas, cloneMeta(&snapshot.meta))
	}
	sort.Slice(metas, func(i, j int) bool { return newerSnapshot(metas[i], metas[j]) })
	return metas, nil
}

func newerSnapshot(a, b *contract.SnapshotMeta) bool {
	if a.Term != b.Term {
		return a.Term > b.Term
	}
	if a.Index != b.Index {
		return a.Index > b.Index
	}
	return a.ID > b.ID
}

func (s *InmemSnapshot) Open(id string) (*contract.SnapshotMeta, io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot, ok := s.published[id]
	if !ok {
		return nil, nil, fmt.Errorf("raft: snapshot not found: %s", id)
	}
	return cloneMeta(&snapshot.meta), io.NopCloser(bytes.NewReader(bytes.Clone(snapshot.data))), nil
}

// ReapSnapshots в управляемом режиме удаляет все опубликованные снимки,
// кроме указанного в activeID. При пустом activeID остаётся новейший снимок
// по терму, затем по индексу и идентификатору. Если режим не включён
// или указанный снимок отсутствует, метод возвращает ошибку.
func (s *InmemSnapshot) ReapSnapshots(activeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.managed {
		return errors.New("raft: managed retention is not enabled")
	}
	if activeID != "" {
		if _, ok := s.published[activeID]; !ok {
			return fmt.Errorf("raft: active snapshot not found: %s", activeID)
		}
	} else {
		var newest *contract.SnapshotMeta
		for _, snapshot := range s.published {
			if newest == nil || newerSnapshot(&snapshot.meta, newest) {
				newest = cloneMeta(&snapshot.meta)
			}
		}
		if newest != nil {
			activeID = newest.ID
		}
	}
	for id := range s.published {
		if id != activeID {
			delete(s.published, id)
		}
	}
	return nil
}

// InmemSnapshotSink передаёт хранилищу независимые копии данных.
// Порядок блокировок: s.mu → s.store.mu.
type InmemSnapshotSink struct {
	store  *InmemSnapshot
	meta   contract.SnapshotMeta
	buf    bytes.Buffer
	mu     sync.Mutex
	closed bool
}

var _ contract.SnapshotSink = (*InmemSnapshotSink)(nil)

func (s *InmemSnapshotSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, errors.New("raft: snapshot sink is closed")
	}
	n, err := s.buf.Write(p)
	s.meta.Size = int64(s.buf.Len())
	return n, err
}

func (s *InmemSnapshotSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if s.store.pending[s.meta.ID] != s {
		return nil
	}
	delete(s.store.pending, s.meta.ID)
	if !s.store.managed {
		clear(s.store.published)
	}
	s.store.published[s.meta.ID] = memorySnapshot{meta: *cloneMeta(&s.meta), data: bytes.Clone(s.buf.Bytes())}
	return nil
}

func (s *InmemSnapshotSink) ID() string { return s.meta.ID }

func (s *InmemSnapshotSink) Cancel() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	delete(s.store.pending, s.meta.ID)
	return nil
}

func cloneMeta(m *contract.SnapshotMeta) *contract.SnapshotMeta {
	result := *m
	result.Configuration.ConfigServers = append([]contract.ConfigServer(nil), m.Configuration.ConfigServers...)
	return &result
}
