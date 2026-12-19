package store_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

func TestAtomicConfigurationEncodingCompatibility(t *testing.T) {
	cfg := contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "node1", Suffrage: contract.Voter}, {ID: 2, Address: "node2", Suffrage: contract.Nonvoter}}}
	expected, err := raft.EncodeConfiguration(cfg)
	if err != nil {
		t.Fatal(err)
	}
	state := contract.PersistentState{CurrentTerm: 2, VotedFor: -1, LastSnapshotIndex: 0, LastSnapshotTerm: 1, SnapshotID: "prepared-0", SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}
	dir := t.TempDir()
	fs := store.NewFileStorage(dir)
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
	raw, err := os.ReadFile(filepath.Join(dir, "log.dat"))
	if err != nil {
		t.Fatal(err)
	}
	offset := 24 + 32 + 32 + 4 + len(state.SnapshotID) + 8
	size := int(binary.BigEndian.Uint64(raw[offset : offset+8]))
	config := raw[offset+8 : offset+8+size]
	if !bytes.Equal(config, expected) {
		t.Fatalf("configuration bytes differ from public encoder")
	}
	decoded, err := raft.DecodeConfiguration(config)
	if err != nil || !reflect.DeepEqual(decoded, cfg) {
		t.Fatalf("configuration = %+v: %v", decoded, err)
	}
	if len(raw) != 24+96+len(state.SnapshotID)+len(expected) {
		t.Fatalf("base size = %d", len(raw))
	}
	state.CurrentTerm++
	result := fs.StoreState(contract.StateWrite{State: state, Mode: contract.KeepLog})
	if result.BytesWritten != uint64(96+len(state.SnapshotID)+len(expected)) || result.Writes != 1 {
		t.Fatalf("state cost = %+v", result)
	}
}
