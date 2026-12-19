package kvservice

import (
	"errors"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type atomicConfigTransport struct{ *transp.InmemTransport }

func (*atomicConfigTransport) Connect(raft.ServerID, string) {}

func TestAtomicConfigPropagation(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "atomic"}[required], func(t *testing.T) {
			storage := store.NewMapStorage()
			ready := make(chan any)
			transport := &atomicConfigTransport{transp.NewInmemTransport("one")}
			kvs := New(&Config{Config: raft.Config{ServerID: 1, Storage: storage, Transport: transport,
				SnapshotStore: store.NewInmemSnapshot(), RequireAtomicStorage: required, DisableStatsOutput: true}}, ready)
			close(ready)
			defer func() {
				if err := kvs.Shutdown(); err != nil {
					t.Error(err)
				}
			}()
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, entries, err := storage.LoadState()
				if required && err == nil {
					if len(entries) == 0 {
						t.Fatal("elected atomic leader has no log")
					}
					break
				}
				if !required && errors.Is(err, contract.ErrLegacyState) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("profile was not selected: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}
