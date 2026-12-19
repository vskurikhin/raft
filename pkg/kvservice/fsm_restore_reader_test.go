package kvservice

import (
	"bytes"
	"encoding/gob"
	"io"
	"sync/atomic"
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type closeCountingSnapshots struct {
	*store.FileSnapshot
	closes atomic.Int32
}
type closeCountingSnapshotReader struct {
	io.ReadCloser
	closes *atomic.Int32
}

func (r *closeCountingSnapshotReader) Close() error { r.closes.Add(1); return r.ReadCloser.Close() }
func (s *closeCountingSnapshots) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	meta, r, err := s.FileSnapshot.Open(id)
	if err != nil {
		return nil, nil, err
	}
	return meta, &closeCountingSnapshotReader{ReadCloser: r, closes: &s.closes}, nil
}

func TestLegacyKVFileSnapshotReaderOwnership(t *testing.T) {
	for _, startup := range []bool{false, true} {
		name := "install"
		if startup {
			name = "startup"
		}
		t.Run(name, func(t *testing.T) {
			defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
			snapshots, err := store.NewFileSnapshot(t.TempDir(), 2)
			if err != nil {
				t.Fatal(err)
			}
			counted := &closeCountingSnapshots{FileSnapshot: snapshots}
			source := NewDataStore()
			source.Put("restored", "value")
			data, err := source.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			cfg := raft.Configuration{ConfigServers: []raft.ConfigServer{{ID: 0, Address: "0", Suffrage: raft.Voter}}}
			storage := store.NewFileStorage(t.TempDir())
			if startup {
				sink, err := snapshots.Create(12, 2, 0, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := sink.Write(data); err != nil {
					t.Fatal(err)
				}
				if err := sink.Close(); err != nil {
					t.Fatal(err)
				}
				for key, value := range map[string]int{"currentTerm": 2, "votedFor": -1, "lastSnapshotIndex": 12, "lastSnapshotTerm": 2} {
					var b bytes.Buffer
					if err := gob.NewEncoder(&b).Encode(value); err != nil {
						t.Fatal(err)
					}
					storage.Set(key, b.Bytes())
				}
				storage.RewriteLog(nil)
			}
			kvs := &KVService{ds: NewDataStore()}
			local := transp.NewInmemTransport("restore-receiver")
			defer local.Close()
			sender := transp.NewInmemTransport("restore-sender")
			defer sender.Close()
			sender.Connect(0, local)
			ready := make(chan any)
			cm := raft.NewConsensusModule(0, nil, local, storage, kvs, ready, counted)
			defer func() { close(ready); cm.Stop() }()
			if !startup {
				configData, err := raft.EncodeConfiguration(cfg)
				if err != nil {
					t.Fatal(err)
				}
				reply, err := sender.InstallSnapshot(0, raft.InstallSnapshotRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 1}, Term: 2, LeaderID: 1, LastLogIndex: 12, LastLogTerm: 2, ConfigIndex: 0, Configuration: configData, DataSize: int64(len(data))}, bytes.NewReader(data))
				if err != nil || !reply.Success {
					t.Fatalf("InstallSnapshot reply=%+v error=%v", reply, err)
				}
			}
			if value, ok := kvs.ds.Get("restored"); !ok || value != "value" {
				t.Fatalf("restored value=%q found=%v", value, ok)
			}
			if counted.closes.Load() != 1 {
				t.Fatalf("underlying file Close count=%d", counted.closes.Load())
			}
		})
	}
}
