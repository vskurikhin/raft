package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/kvservice"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

type replacementFixture struct {
	flags     config.ReplacementFlags
	values    config.Values
	manifest  raft.RecoveryManifest
	inventory replacementInventory
	source    map[string][]byte
}

func replacementJSON(t *testing.T, path string, value any) []byte {
	t.Helper()
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return raw
}

func replacementFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		files[rel] = raw
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func newReplacementFixture(t *testing.T) *replacementFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	dest := filepath.Join(root, "replacement")
	replacementRPC, err := net.ResolveTCPAddr("tcp", freeTCPAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg := raft.Configuration{ConfigServers: []raft.ConfigServer{{ID: 0, Address: "0", Suffrage: raft.Voter}, {ID: 1, Address: "1", Suffrage: raft.Voter}, {ID: 2, Address: "2", Suffrage: raft.Voter}}}
	next := raft.Configuration{ConfigServers: append(append([]raft.ConfigServer{}, cfg.ConfigServers...), raft.ConfigServer{ID: 3, Address: raft.ServerAddress(replacementRPC.String()), Suffrage: raft.Nonvoter})}
	snapshots, err := store.NewFileSnapshot(source, 2)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := snapshots.Create(4, 1, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ds := kvservice.NewDataStore()
	ds.Put("before", "confirmed")
	raw, err := ds.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	command, err := kvservice.EncodeCommand(kvservice.Command{Kind: kvservice.CommandPut, Key: "suffix", Value: "confirmed"})
	if err != nil {
		t.Fatal(err)
	}
	configData, err := raft.EncodeConfiguration(next)
	if err != nil {
		t.Fatal(err)
	}
	entries := []contract.LogEntry{{Index: 5, Term: 2, Type: raft.LogCommand, Data: command}, {Index: 6, Term: 2, Type: raft.LogConfiguration, Data: configData}, {Index: 7, Term: 2, Type: raft.LogNoop}}
	state := contract.PersistentState{CurrentTerm: 2, VotedFor: 0, LastSnapshotIndex: 4, LastSnapshotTerm: 1, SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}
	store.NewFileStorage(source).StoreState(contract.StateWrite{Mode: contract.ReplaceLog, State: state, Entries: entries})
	set, err := store.InspectRecoverySource(source)
	if err != nil {
		t.Fatal(err)
	}
	f := &replacementFixture{flags: config.ReplacementFlags{Prepare: filepath.Join(root, "manifest.json"), Source: source, Destination: dest, Inventory: filepath.Join(root, "inventory.json"), ID: 3}}
	f.manifest = raft.RecoveryManifest{Version: 1, RequestID: "seal", SourceID: 0, ReplacementID: 3, ProgramRevision: "test-revision", CreatedUTC: time.Now().UTC(), Source: set, FirstLogIndex: 5, LastLogIndex: 7, Checkpoint: raft.RecoveryStatus{Role: "Leader", Term: 2, CommitIndex: 7, AppliedIndex: 7, Committed: next, Latest: next, CommittedIndex: 6, LatestIndex: 6}}
	raw = replacementJSON(t, f.flags.Prepare, &f.manifest)
	f.inventory = replacementInventory{ManifestSHA256: replacementHash(raw), Provenance: "test deployment inventory and confirmed seal response", UsedIDs: []int{0, 1, 2}, RetiredID: 2, SourceStopped: true, QuorumVerified: true, ExclusivePaths: true}
	for _, server := range next.ConfigServers {
		dir := filepath.Join(root, fmt.Sprint(server.ID))
		if server.ID == 0 {
			dir = source
		}
		if server.ID == 3 {
			dir = dest
		}
		rpcAddress := fmt.Sprintf("127.0.0.1:%d", 19000+server.ID)
		if server.ID == 3 {
			rpcAddress = replacementRPC.String()
		}
		f.inventory.Members = append(f.inventory.Members, replacementMember{ID: int(server.ID), ConfigAddress: string(server.Address), RPCAddress: rpcAddress, Host: "test-host", Directory: dir})
	}
	replacementJSON(t, f.flags.Inventory, &f.inventory)
	f.values = config.Values{Number: 3, DataDir: dest, MaintenanceStdin: true, RPCAddress: replacementRPC, Replacement: config.ReplacementFlags{Manifest: f.flags.Prepare, Inventory: f.flags.Inventory, ID: 3}}
	f.source = replacementFiles(t, source)
	return f
}

func (f *replacementFixture) unchanged(t *testing.T) {
	t.Helper()
	if !reflect.DeepEqual(f.source, replacementFiles(t, f.flags.Source)) {
		t.Fatal("source changed")
	}
}

func TestReplacementPreparationAndActivation(t *testing.T) {
	f := newReplacementFixture(t)
	if err := prepareReplacement(&f.flags); err != nil {
		t.Fatal(err)
	}
	f.unchanged(t)
	for name, raw := range f.source {
		other := filepath.Join(f.flags.Destination, name)
		got, err := os.ReadFile(other)
		if err != nil || !bytes.Equal(raw, got) {
			t.Fatalf("copied bytes: %s %v", name, err)
		}
		src, err := os.Stat(filepath.Join(f.flags.Source, name))
		if err != nil {
			t.Fatal(err)
		}
		dst, err := os.Stat(other)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(src, dst) {
			t.Fatal("copy shares an inode")
		}
	}
	if err := prepareReplacement(&f.flags); err == nil {
		t.Fatal("existing destination accepted")
	}
	ordinary := f.values
	ordinary.Replacement = config.ReplacementFlags{}
	if err := checkReplacementStartup(&ordinary); err == nil {
		t.Fatal("prepared copy started without authorization")
	}
	if err := checkReplacementStartup(&f.values); err != nil {
		t.Fatal(err)
	}
	if err := checkReplacementStartup(&f.values); err == nil {
		t.Fatal("replayed first start accepted")
	}
	if err := checkReplacementStartup(&ordinary); err != nil {
		t.Fatal(err)
	}
	ordinary.Number = 2
	if err := checkReplacementStartup(&ordinary); err == nil {
		t.Fatal("activated identity changed")
	}
	ordinary.Number = 3
	// Обычный протокол после активации вправе повысить терм и добавить записи.
	fs := store.NewFileStorage(f.flags.Destination)
	state, _, err := fs.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	state.CurrentTerm++
	state.VotedFor = -1
	fs.StoreState(contract.StateWrite{Mode: contract.ReplaceSuffix, FromIndex: 8, State: state, Entries: []contract.LogEntry{{Index: 8, Term: 3, Type: raft.LogNoop}}})
	if err := checkReplacementStartup(&ordinary); err != nil {
		t.Fatalf("progress rejected by initial hashes: %v", err)
	}
	// Короткий хвост после активации восстанавливается обычным v4 startup.
	log, err := os.OpenFile(filepath.Join(f.flags.Destination, "log.dat"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = log.Write([]byte("RLB"))
	if err = errors.Join(err, log.Close()); err != nil {
		t.Fatal(err)
	}
	if err := checkReplacementStartup(&ordinary); err != nil {
		t.Fatalf("ordinary tail recovery rejected: %v", err)
	}
	f.unchanged(t)
}

func TestReplacementRejectsUntrustedSets(t *testing.T) {
	for _, mode := range []string{"provenance", "quorum", "used-id", "manifest-hash", "changed-source", "short-suffix", "missing-snapshot", "identity", "destination", "symlink", "empty"} {
		t.Run(mode, func(t *testing.T) {
			f := newReplacementFixture(t)
			switch mode {
			case "provenance":
				f.inventory.Provenance = ""
			case "quorum":
				f.inventory.QuorumVerified = false
			case "used-id":
				f.inventory.UsedIDs = append(f.inventory.UsedIDs, 3)
			case "manifest-hash":
				f.inventory.ManifestSHA256 = "unknown"
			case "identity":
				f.flags.ID = 2
			case "destination":
				if err := os.Mkdir(f.flags.Destination, 0o700); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				link := f.flags.Source + "-link"
				if err := os.Symlink(f.flags.Source, link); err != nil {
					t.Fatal(err)
				}
				f.flags.Source = link
			case "empty":
				if err := os.Remove(filepath.Join(f.flags.Source, "log.dat")); err != nil {
					t.Fatal(err)
				}
			case "missing-snapshot":
				if err := os.Remove(filepath.Join(f.flags.Source, "snapshots", f.manifest.Source.State.SnapshotID, "state.bin")); err != nil {
					t.Fatal(err)
				}
			case "changed-source":
				raw := append([]byte(nil), f.source["log.dat"]...)
				raw[len(raw)-1] ^= 0xff
				if err := os.WriteFile(filepath.Join(f.flags.Source, "log.dat"), raw, 0o600); err != nil {
					t.Fatal(err)
				}
			case "short-suffix":
				fs := store.NewFileStorage(f.flags.Source)
				state, entries, err := fs.LoadState()
				if err != nil {
					t.Fatal(err)
				}
				fs.StoreState(contract.StateWrite{Mode: contract.ReplaceLog, State: state, Entries: entries[:1]})
				set, err := store.InspectRecoverySource(f.flags.Source)
				if err != nil {
					t.Fatal(err)
				}
				f.manifest.Source = set
				f.manifest.LastLogIndex = 5
				f.inventory.ManifestSHA256 = replacementHash(replacementJSON(t, f.flags.Prepare, &f.manifest))
			}
			replacementJSON(t, f.flags.Inventory, &f.inventory)
			before := replacementFiles(t, f.manifest.Source.Directory)
			if err := prepareReplacement(&f.flags); err == nil {
				t.Fatal("invalid replacement accepted")
			}
			if !reflect.DeepEqual(before, replacementFiles(t, f.manifest.Source.Directory)) {
				t.Fatal("rejection modified source")
			}
		})
	}
}

type replacementFaults struct {
	step, at int
	events   []string
}

func (f *replacementFaults) hit(name string) error {
	f.step++
	f.events = append(f.events, name)
	if f.step == f.at {
		return errors.New("injected replacement I/O failure")
	}
	return nil
}

type replacementFaultFile struct {
	replacementFile
	faults *replacementFaults
}

func (f *replacementFaultFile) Read(p []byte) (int, error) {
	if err := f.faults.hit("read"); err != nil {
		return 0, err
	}
	return f.replacementFile.Read(p)
}

func (f *replacementFaultFile) Write(p []byte) (int, error) {
	if err := f.faults.hit("write"); err != nil {
		return 0, err
	}
	return f.replacementFile.Write(p)
}

func (f *replacementFaultFile) Sync() error {
	if err := f.faults.hit("file-sync"); err != nil {
		return err
	}
	return f.replacementFile.Sync()
}

func (f *replacementFaultFile) Close() error {
	return errors.Join(f.faults.hit("close"), f.replacementFile.Close())
}

func (f *replacementFaults) ops() replacementFileOps {
	base := replacementOps()
	ops := base
	ops.open = func(path string, flag int, mode os.FileMode) (replacementFile, error) {
		if err := f.hit("open"); err != nil {
			return nil, err
		}
		file, err := base.open(path, flag, mode)
		if err != nil {
			return nil, err
		}
		return &replacementFaultFile{file, f}, nil
	}
	ops.mkdirAll = func(path string, mode os.FileMode) error {
		if err := f.hit("mkdir"); err != nil {
			return err
		}
		return base.mkdirAll(path, mode)
	}
	ops.mkdirTemp = func(path, pattern string) (string, error) {
		if err := f.hit("mkdir-temp"); err != nil {
			return "", err
		}
		return base.mkdirTemp(path, pattern)
	}
	ops.rename = func(from, to string) error {
		if err := f.hit("rename"); err != nil {
			return err
		}
		return base.rename(from, to)
	}
	ops.syncDir = func(path string) error {
		if err := f.hit("directory-sync"); err != nil {
			return err
		}
		return base.syncDir(path)
	}
	return ops
}

func TestReplacementCopyFailures(t *testing.T) {
	f := newReplacementFixture(t)
	trace := &replacementFaults{}
	if err := prepareReplacementUsing(&f.flags, trace.ops()); err != nil {
		t.Fatal(err)
	}
	for step, name := range trace.events {
		t.Run(fmt.Sprintf("%02d-%s", step+1, name), func(t *testing.T) {
			f := newReplacementFixture(t)
			fault := &replacementFaults{at: step + 1}
			if err := prepareReplacementUsing(&f.flags, fault.ops()); err == nil {
				t.Fatal("I/O failure returned success")
			}
			f.unchanged(t)
			ordinary := f.values
			ordinary.Replacement = config.ReplacementFlags{}
			if _, err := os.Stat(f.flags.Destination); err == nil {
				if err := checkReplacementStartup(&ordinary); err == nil {
					t.Fatal("unactivated destination started")
				}
				if err := checkReplacementStartup(&f.values); err != nil {
					t.Fatal(err)
				}
			} else if !os.IsNotExist(err) {
				t.Fatal(err)
			} else {
				// Повторная ошибка не делает первую незавершённую копию рабочей.
				if err := prepareReplacementUsing(&f.flags, (&replacementFaults{at: 1}).ops()); err == nil {
					t.Fatal("second failure returned success")
				}
				if err := checkReplacementStartup(&f.values); err == nil {
					t.Fatal("empty destination started")
				}
				if err := prepareReplacement(&f.flags); err != nil {
					t.Fatal(err)
				}
			}
			f.unchanged(t)
		})
	}
}

func TestReplacementActivationFailures(t *testing.T) {
	f := newReplacementFixture(t)
	if err := prepareReplacement(&f.flags); err != nil {
		t.Fatal(err)
	}
	trace := &replacementFaults{}
	if err := checkReplacementStartupUsing(&f.values, trace.ops()); err != nil {
		t.Fatal(err)
	}
	for step, name := range trace.events {
		t.Run(fmt.Sprintf("%02d-%s", step+1, name), func(t *testing.T) {
			f := newReplacementFixture(t)
			if err := prepareReplacement(&f.flags); err != nil {
				t.Fatal(err)
			}
			if err := checkReplacementStartupUsing(&f.values, (&replacementFaults{at: step + 1}).ops()); err == nil {
				t.Fatal("activation failure returned success")
			}
			raw, err := readReplacementFile(filepath.Join(f.flags.Destination, replacementMarkerName))
			if err != nil {
				t.Fatal(err)
			}
			var marker replacementMarker
			if err := json.Unmarshal(raw, &marker); err != nil {
				t.Fatal(err)
			}
			values := f.values
			if marker.State == replacementActivated {
				values.Replacement = config.ReplacementFlags{}
			}
			if err := checkReplacementStartupUsing(&values, (&replacementFaults{at: 1}).ops()); err == nil {
				t.Fatal("second activation failure returned success")
			}
			if err := checkReplacementStartup(&values); err != nil {
				t.Fatal(err)
			}
			f.unchanged(t)
		})
	}
}

var _ io.ReadWriteCloser = (*replacementFaultFile)(nil)
