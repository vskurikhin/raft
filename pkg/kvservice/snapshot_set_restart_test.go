package kvservice

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type snapshotRestartManifest struct {
	Dirs    []string
	Target  int
	State   contract.PersistentState
	Entries []contract.LogEntry
	Count   int
}

func TestSnapshotSetFileKVSubprocessRestart(t *testing.T) {
	if path := os.Getenv("RAFT_SNAPSHOT_SET_CHILD"); path != "" {
		snapshotSetRestartChild(t, path)
		return
	}
	defer leaktest.CheckTimeout(t, 2*time.Second)()
	root := t.TempDir()
	fileNodes := make([]*fileNode, 3)
	for i := range fileNodes {
		fileNodes[i] = &fileNode{dir: filepath.Join(root, fmt.Sprintf("node-%d", i))}
	}
	c := startFileCluster(t, fileNodes)
	stopped := false
	defer func() {
		if !stopped {
			c.shutdown(t)
		}
	}()
	leader := c.leaderIndex(t)
	const before = 80
	for i := range before {
		putOK(t, c.nodes[leader], fmt.Sprintf("m32-%d", i), fmt.Sprintf("value-%d", i))
	}
	waitFor(t, "local atomic snapshot on leader", func() bool {
		state, _, err := fileNodes[leader].storage.LoadState()
		return err == nil && state.SnapshotID != ""
	})
	for i := before; i < before+8; i++ {
		putOK(t, c.nodes[leader], fmt.Sprintf("m32-%d", i), fmt.Sprintf("value-%d", i))
	}
	waitFor(t, "committed suffix on all nodes", func() bool { return storedOnAll(c.nodes, "m32-87", "value-87") })
	c.shutdown(t)
	stopped = true
	source := fileNodes[leader]
	state, entries, err := source.storage.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	meta, reader, err := source.snaps.Open(state.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Index != state.LastSnapshotIndex || meta.Term != state.LastSnapshotTerm || meta.ConfigIndex != state.SnapshotConfigIndex || !reflect.DeepEqual(meta.Configuration, state.SnapshotConfiguration) {
		t.Fatal("local snapshot differs from WAL")
	}
	suffix := make([]contract.LogEntry, 0)
	for _, entry := range entries {
		if entry.Index > meta.Index {
			suffix = append(suffix, entry)
		}
	}
	if len(suffix) == 0 || suffix[0].Index != meta.Index+1 {
		t.Fatal("missing contiguous suffix")
	}
	target := (leader + 1) % 3
	targetDir := filepath.Join(root, "installed")
	targetStorage := store.NewFileStorage(targetDir)
	snaps, err := store.NewFileSnapshot(targetDir, 2)
	if err != nil {
		t.Fatal(err)
	}
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	peers := []int{}
	for i := range 3 {
		if i != target {
			peers = append(peers, i)
		}
	}
	ready := make(chan any)
	kvs := newAtomicKVTest(t, &Config{Config: raft.Config{ServerID: target, PeerIds: peers, Storage: targetStorage, SnapshotStore: snaps, Transport: transport, RequireAtomicStorage: true, DisableStatsOutput: true}}, ready)
	targetStopped := false
	defer func() {
		if !targetStopped {
			close(ready)
			if err := kvs.Shutdown(); err != nil {
				t.Error(err)
			}
		}
	}()
	sender, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	sender.Connect(contract.ServerID(target), string(transport.LocalAddr()))
	cfg, err := raft.EncodeConfiguration(meta.Configuration)
	if err != nil {
		t.Fatal(err)
	}
	req := contract.InstallSnapshotRequest{RPCHeader: contract.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: leader}, Term: state.CurrentTerm, LeaderID: leader, LastLogIndex: meta.Index, LastLogTerm: meta.Term, ConfigIndex: meta.ConfigIndex, Configuration: cfg, DataSize: meta.Size}
	reply, err := sender.InstallSnapshot(contract.ServerID(target), req, reader)
	closeErr := reader.Close()
	if err != nil || closeErr != nil || !reply.Success {
		t.Fatalf("Install reply=%+v error=%v close=%v", reply, err, closeErr)
	}
	installed, _, err := targetStorage.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if installed.SnapshotID == "" || installed.LastSnapshotIndex != meta.Index || installed.LastSnapshotTerm != meta.Term || !reflect.DeepEqual(installed.SnapshotConfiguration, meta.Configuration) {
		t.Fatal("installed basis disagrees with metadata")
	}
	got, err := sender.AppendEntries(contract.ServerID(target), contract.AppendEntriesArgs{RPCHeader: req.RPCHeader, Term: state.CurrentTerm, LeaderID: leader, PrevLogIndex: meta.Index, PrevLogTerm: meta.Term, Entries: suffix, LeaderCommit: suffix[len(suffix)-1].Index})
	if err != nil || !got.Success {
		t.Fatalf("suffix AppendEntries: %+v %v", got, err)
	}
	waitFor(t, "installed snapshot and suffix in KV", func() bool { return storedOnAll([]*KVService{kvs}, "m32-87", "value-87") })
	close(ready)
	if err := kvs.Shutdown(); err != nil {
		t.Fatal(err)
	}
	targetStopped = true
	targetState, targetEntries, err := targetStorage.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(targetEntries, suffix) {
		t.Fatal("retained suffix differs")
	}
	manifest := snapshotRestartManifest{Target: target, State: targetState, Entries: targetEntries, Count: before + 8}
	for i, node := range fileNodes {
		dir := node.dir
		if i == target {
			dir = targetDir
		}
		manifest.Dirs = append(manifest.Dirs, dir)
	}
	manifestPath := filepath.Join(root, "restart.json")
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotSetFileKVSubprocessRestart$", "-test.v")
	child.Env = append(os.Environ(), "RAFT_SNAPSHOT_SET_CHILD="+manifestPath)
	output, err := child.CombinedOutput()
	t.Logf("restart subprocess: %v\n%s", err, output)
	if artifacts := os.Getenv("RAFT_SNAPSHOT_SET_ARTIFACTS"); artifacts != "" {
		dir, copyErr := os.MkdirTemp(artifacts, "m32-")
		if copyErr != nil {
			t.Fatal(copyErr)
		}
		if copyErr := os.CopyFS(filepath.Join(dir, "files"), os.DirFS(root)); copyErr != nil {
			t.Fatal(copyErr)
		}
		if copyErr := os.WriteFile(filepath.Join(dir, "child.log"), output, 0600); copyErr != nil {
			t.Fatal(copyErr)
		}
		rc := 0
		if err != nil {
			rc = -1
			if exit, ok := err.(*exec.ExitError); ok {
				rc = exit.ExitCode()
			}
		}
		if copyErr := os.WriteFile(filepath.Join(dir, "child.rc"), fmt.Appendf(nil, "%d\n", rc), 0600); copyErr != nil {
			t.Fatal(copyErr)
		}
		t.Logf("file evidence: %s", dir)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func snapshotSetRestartChild(t *testing.T, path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var manifest snapshotRestartManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	backend := store.NewFileStorage(manifest.Dirs[manifest.Target])
	state, entries, err := backend.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(state, manifest.State) || !reflect.DeepEqual(entries, manifest.Entries) {
		t.Fatal("restart did not select the exact persisted set")
	}
	files := make([]*fileNode, len(manifest.Dirs))
	for i, dir := range manifest.Dirs {
		files[i] = &fileNode{dir: dir}
	}
	c := startFileCluster(t, files)
	defer c.shutdown(t)
	leader := c.leaderIndex(t)
	putOK(t, c.nodes[leader], "after-restart", "confirmed")
	waitFor(t, "old history and next Apply on every node", func() bool {
		for i := range manifest.Count {
			if !storedOnAll(c.nodes, fmt.Sprintf("m32-%d", i), fmt.Sprintf("value-%d", i)) {
				return false
			}
		}
		return storedOnAll(c.nodes, "after-restart", "confirmed")
	})
	var reply api.GetResponse
	postJSON(t, c.nodes[leader].handleGet, "/get/", api.GetRequest{Key: "m32-0"}, &reply)
	if reply.RespStatus != api.StatusOK || !reply.KeyFound || reply.Value != "value-0" {
		t.Fatalf("strong read after restart: %+v", reply)
	}
	t.Logf("exact set restored: id=%s index=%d term=%d configIndex=%d suffix=%d next Apply and strong read passed", state.SnapshotID, state.LastSnapshotIndex, state.LastSnapshotTerm, state.SnapshotConfigIndex, len(entries))
}
