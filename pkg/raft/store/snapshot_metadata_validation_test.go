package store

import (
	"bytes"
	"encoding/gob"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type snapshotContractRecord struct {
	id          string
	index       int
	term        int
	configIndex int
	config      contract.Configuration
	data        []byte
}

func createSnapshotContractRecord(
	t *testing.T,
	s *FileSnapshot,
	index, term, configIndex int,
	config contract.Configuration,
	data []byte,
) snapshotContractRecord {
	t.Helper()
	sink, err := s.Create(index, term, configIndex, config)
	if err != nil {
		t.Fatalf("Create(%d, %d) failed: %v", index, term, err)
	}
	if _, err := sink.Write(data); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	return snapshotContractRecord{
		id:          sink.ID(),
		index:       index,
		term:        term,
		configIndex: configIndex,
		config:      config,
		data:        data,
	}
}

func assertSnapshotContractMeta(t *testing.T, meta *contract.SnapshotMeta, rec snapshotContractRecord) {
	t.Helper()
	if meta.ID != rec.id || meta.Index != rec.index || meta.Term != rec.term || meta.ConfigIndex != rec.configIndex {
		t.Fatalf("metadata = %+v, want ID=%q Index=%d Term=%d ConfigIndex=%d",
			meta, rec.id, rec.index, rec.term, rec.configIndex)
	}
	if len(meta.Configuration.ConfigServers) != len(rec.config.ConfigServers) {
		t.Fatalf("configuration servers = %d, want %d",
			len(meta.Configuration.ConfigServers), len(rec.config.ConfigServers))
	}
	for i, want := range rec.config.ConfigServers {
		if got := meta.Configuration.ConfigServers[i]; got != want {
			t.Fatalf("configuration server %d = %+v, want %+v", i, got, want)
		}
	}
	if meta.Size != int64(len(rec.data)) {
		t.Fatalf("size = %d, want %d", meta.Size, len(rec.data))
	}
}

func assertSnapshotContractOpen(t *testing.T, s *FileSnapshot, rec snapshotContractRecord) {
	t.Helper()
	meta, reader, err := s.Open(rec.id)
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", rec.id, err)
	}
	data, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read snapshot %q: read=%v close=%v", rec.id, readErr, closeErr)
	}
	assertSnapshotContractMeta(t, meta, rec)
	if !bytes.Equal(data, rec.data) {
		t.Fatalf("snapshot %q data = %q, want %q", rec.id, data, rec.data)
	}
}

func copySnapshotTree(t *testing.T, srcBase, dstBase string) {
	t.Helper()
	src := filepath.Join(srcBase, _snapshotsSubdir)
	dst := filepath.Join(dstBase, _snapshotsSubdir)
	err := filepath.WalkDir(src, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func rewriteSnapshotMetaID(t *testing.T, path, id string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var meta fileSnapshotMeta
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&meta); err != nil {
		t.Fatal(err)
	}
	meta.ID = id
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFileSnapshotMetadataDecodeContract(t *testing.T) {
	configA := contract.Configuration{ConfigServers: []contract.ConfigServer{
		{ID: 1, Address: "node-1", Suffrage: contract.Voter},
		{ID: 2, Address: "node-2", Suffrage: contract.Voter},
	}}
	configB := contract.Configuration{ConfigServers: []contract.ConfigServer{
		{ID: 1, Address: "node-1", Suffrage: contract.Voter},
		{ID: 2, Address: "node-2", Suffrage: contract.Nonvoter},
	}}
	baseDir := t.TempDir()
	s, err := NewFileSnapshot(baseDir, 2)
	if err != nil {
		t.Fatalf("NewFileSnapshot failed: %v", err)
	}
	first := createSnapshotContractRecord(t, s, 10, 3, 9, configA, []byte("first snapshot data"))
	second := createSnapshotContractRecord(t, s, 20, 5, 18, configB, []byte("second snapshot data"))
	if first.id == second.id {
		t.Fatalf("snapshot IDs collide: %q", first.id)
	}

	list, err := s.List()
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("List returned %d snapshots, want 2", len(list))
	}
	assertSnapshotContractMeta(t, list[0], second)
	assertSnapshotContractMeta(t, list[1], first)
	assertSnapshotContractOpen(t, s, first)
	assertSnapshotContractOpen(t, s, second)

	corruptCases := []struct {
		name        string
		metaRemains bool
		corrupt     func(t *testing.T, s *FileSnapshot, id string)
	}{
		{
			name:        "truncated-gob",
			metaRemains: true,
			corrupt: func(t *testing.T, s *FileSnapshot, id string) {
				t.Helper()
				path := filepath.Join(s.path, id, _metaFileName)
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if len(data) < 2 {
					t.Fatalf("metadata is too short: %d", len(data))
				}
				if err := os.WriteFile(path, data[:len(data)/2], 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:        "non-gob-bytes",
			metaRemains: true,
			corrupt: func(t *testing.T, s *FileSnapshot, id string) {
				t.Helper()
				path := filepath.Join(s.path, id, _metaFileName)
				if err := os.WriteFile(path, []byte{0xde, 0xad, 0xbe, 0xef}, 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:        "metadata-id-mismatch",
			metaRemains: true,
			corrupt: func(t *testing.T, s *FileSnapshot, id string) {
				t.Helper()
				path := filepath.Join(s.path, id, _metaFileName)
				rewriteSnapshotMetaID(t, path, "foreign-snapshot-id")
			},
		},
		{
			name:        "missing-metadata",
			metaRemains: false,
			corrupt: func(t *testing.T, s *FileSnapshot, id string) {
				t.Helper()
				path := filepath.Join(s.path, id, _metaFileName)
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			caseDir := t.TempDir()
			copySnapshotTree(t, baseDir, caseDir)
			store, err := NewFileSnapshot(caseDir, 2)
			if err != nil {
				t.Fatalf("NewFileSnapshot failed: %v", err)
			}
			tc.corrupt(t, store, first.id)

			if _, reader, err := store.Open(first.id); err == nil {
				if reader != nil {
					if closeErr := reader.Close(); closeErr != nil {
						t.Fatalf("close unexpected reader: %v", closeErr)
					}
				}
				t.Fatal("Open accepted corrupted snapshot metadata")
			}

			got, err := store.List()
			if err != nil {
				t.Fatalf("List failed: %v", err)
			}
			if len(got) != 1 || got[0].ID != second.id {
				t.Fatalf("List = %v, want only %q", snapshotIDs(got), second.id)
			}
			assertSnapshotContractMeta(t, got[0], second)
			assertSnapshotContractOpen(t, store, second)

			corruptDir := filepath.Join(store.path, first.id)
			if _, err := os.Stat(corruptDir); err != nil {
				t.Fatalf("List removed corrupted directory: %v", err)
			}
			if _, err := os.Stat(filepath.Join(corruptDir, _stateFileName)); err != nil {
				t.Fatalf("List removed state file: %v", err)
			}
			if tc.metaRemains {
				if _, err := os.Stat(filepath.Join(corruptDir, _metaFileName)); err != nil {
					t.Fatalf("List removed metadata file: %v", err)
				}
			}
		})
	}
}
