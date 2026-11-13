package raft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type recoveryApplyGate struct {
	entered, release chan struct{}
	once             sync.Once
}

type recoveryTransport struct {
	TransportManager
	gate atomic.Pointer[recoveryApplyGate]
}

func (tr *recoveryTransport) AppendEntries(id ServerID, args AppendEntriesArgs) (AppendEntriesReply, error) {
	if gate := tr.gate.Load(); gate != nil {
		gate.once.Do(func() { close(gate.entered) })
		<-gate.release
	}
	return tr.TransportManager.AppendEntries(id, args)
}

type recoveryFSM struct {
	*snapshotTestFSM
	gate atomic.Pointer[recoveryApplyGate]
}

func (f *recoveryFSM) Apply(e *LogEntry) any {
	if string(e.Data) == "blocked=value" {
		if gate := f.gate.Load(); gate != nil {
			gate.once.Do(func() { close(gate.entered) })
			<-gate.release
		}
	}
	return f.snapshotTestFSM.Apply(e)
}

type recoverySourceProbe struct {
	*store.FileStorage
	read    func()
	publish func()
}

func (p *recoverySourceProbe) ReadRecoverySet() (contract.RecoverySet, error) {
	if p.read != nil {
		p.read()
	}
	return p.FileStorage.ReadRecoverySet()
}
func (p *recoverySourceProbe) PublishRecoveryManifest(id string, data []byte) (string, error) {
	if p.publish != nil {
		p.publish()
	}
	return p.FileStorage.PublishRecoveryManifest(id, data)
}

type recoveryCluster struct {
	servers []*Server
	fsms    []*recoveryFSM
	stores  []*recoverySourceProbe
	dirs    []string
	root    string
}

func newRecoveryCluster(t *testing.T) *recoveryCluster {
	t.Helper()
	t.Cleanup(leaktest.CheckTimeout(t, 3*time.Second))
	c := &recoveryCluster{root: t.TempDir()}
	ready := make(chan any)
	for id := range 3 {
		dir := filepath.Join(c.root, fmt.Sprint(id))
		backend := &recoverySourceProbe{FileStorage: store.NewFileStorage(dir)}
		snaps, err := store.NewFileSnapshot(dir, 2)
		if err != nil {
			t.Fatal(err)
		}
		tr, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
		if err != nil {
			t.Fatal(err)
		}
		peers := []int{}
		for p := range 3 {
			if p != id {
				peers = append(peers, p)
			}
		}
		fsm := &recoveryFSM{snapshotTestFSM: newSnapshotTestFSM()}
		s := New(&Config{ServerID: id, PeerIds: peers, Storage: backend, SnapshotStore: snaps, Transport: &recoveryTransport{TransportManager: tr}, Fsm: fsm, RequireAtomicStorage: true, DisableStatsOutput: true, SnapshotInterval: time.Hour, SnapshotThreshold: 10000}, ready)
		s.recoveryRevision = func() (string, bool) { return "test-build-revision", true }
		s.Serve()
		c.servers = append(c.servers, s)
		c.fsms = append(c.fsms, fsm)
		c.stores = append(c.stores, backend)
		c.dirs = append(c.dirs, dir)
	}
	for id, s := range c.servers {
		for p, other := range c.servers {
			if id != p {
				s.transport.Connect(ServerID(p), string(other.transport.LocalAddr()))
			}
		}
	}
	close(ready)
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Shutdown()
		}
	})
	return c
}

func recoveryEventually(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("recovery condition not reached")
}
func (c *recoveryCluster) leader(t *testing.T) *Server {
	t.Helper()
	var leader *Server
	recoveryEventually(t, func() bool {
		for _, s := range c.servers {
			status := s.cm.recoveryStatus()
			if status.Role == Leader.String() && status.CommittedIndex == status.LatestIndex && status.CommitIndex >= 0 {
				leader = s
				return true
			}
		}
		return false
	})
	if err := leader.VerifyLeader().Error(); err != nil {
		t.Fatal(err)
	}
	return leader
}
func recoveryRequest(s *Server, op string, id int) RecoveryRequest {
	status := s.cm.recoveryStatus()
	r := RecoveryRequest{Operation: op, RequestID: op, Timeout: 3 * time.Second}
	if op != "status" && op != "verify" {
		r.ExpectedTerm = &status.Term
		r.ExpectedConfigIndex = &status.CommittedIndex
		r.ServerID = &id
	}
	if op == "add-nonvoter" || op == "promote" {
		r.Address = fmt.Sprint(id)
	}
	return r
}
func recoveryCall(t *testing.T, s *Server, r RecoveryRequest) RecoveryResult {
	t.Helper()
	result, err := s.RecoveryControl(context.Background(), r)
	if err != nil || result.Outcome != recoverySuccess {
		t.Fatalf("request=%+v result=%+v error=%v", r, result, err)
	}
	return result
}

func TestRecoveryControlMembershipAndAdmission(t *testing.T) {
	c := newRecoveryCluster(t)
	s := c.leader(t)
	r := recoveryRequest(s, "add-nonvoter", 3)
	result := recoveryCall(t, s, r)
	if result.Index == nil || *result.Index != result.Status.CommittedIndex || !recoveryNonvoter(result.Status.Committed, 3) {
		t.Fatalf("membership not committed: %+v", result)
	}
	if _, err := s.RecoveryControl(context.Background(), r); err == nil {
		t.Fatal("stale configuration replay accepted")
	}
	status := recoveryCall(t, s, recoveryRequest(s, "status", 0)).Status
	status.Committed.ConfigServers[0].Address = "changed"
	status.Latest.ConfigServers[0].Address = "changed"
	status.MatchIndex[1] = -99
	again := s.cm.recoveryStatus()
	if again.Committed.ConfigServers[0].Address == "changed" || again.Latest.ConfigServers[0].Address == "changed" || again.MatchIndex[1] == -99 {
		t.Fatal("status aliases consensus state")
	}
	if _, err := s.RecoveryControl(context.Background(), recoveryRequest(s, "remove", s.serverID)); err == nil {
		t.Fatal("self-removal accepted")
	}
	for _, kind := range []string{"term", "config", "context", "cancelled-admission"} {
		t.Run(kind, func(t *testing.T) {
			st := s.cm.recoveryStatus()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &recoveryAdmission{ctx: ctx, term: st.Term, configIndex: st.CommittedIndex}
			switch kind {
			case "term":
				a.term--
			case "config":
				a.configIndex--
			case "context":
				cancel()
			case "cancelled-admission":
				// Ожидающий уже сообщил отказ, пока цикл лидера ещё не принял запись.
				a.cancelBeforeAcceptance()
			}
			f := &configurationChangeFuture{req: configurationChangeRequest{command: AddNonvoter, serverID: 4, serverAddress: "4"}, recovery: a}
			f.init(s.cm.shutdownCh)
			// Запрос мог попасть в очередь до смены терма/состава. Проверяем
			// именно окончательное принятие, минуя предварительную проверку.
			s.cm.appendConfigurationEntry(f)
			if err := f.Error(); err == nil || a.state.Load() == recoveryAccepted {
				t.Fatalf("stale admission accepted: %v", err)
			}
			if s.cm.recoveryStatus().LatestIndex != st.LatestIndex {
				t.Fatal("rejected admission appended configuration")
			}
		})
	}
	recoveryCall(t, s, recoveryRequest(s, "remove", 3))
	peer := (s.serverID + 1) % 3
	demoted := recoveryCall(t, s, recoveryRequest(s, recoveryAddOp, peer))
	if !recoveryNonvoter(demoted.Status.Committed, peer) {
		t.Fatal("member did not become Nonvoter")
	}
	promoted := recoveryCall(t, s, recoveryRequest(s, recoveryPromoteOp, peer))
	if recoveryNonvoter(promoted.Status.Committed, peer) {
		t.Fatal("promotion did not commit Voter")
	}
}

func TestRecoveryControlUnknownAndNoQuorum(t *testing.T) {
	c := newRecoveryCluster(t)
	s := c.leader(t)
	for _, other := range c.servers {
		if other != s {
			other.Shutdown()
			s.transport.Disconnect(ServerID(other.serverID))
		}
	}
	r := recoveryRequest(s, "add-nonvoter", 3)
	r.Timeout = 20 * time.Millisecond
	result, err := s.RecoveryControl(context.Background(), r)
	if !errors.Is(err, context.DeadlineExceeded) || result.Outcome != recoveryUnknown {
		t.Fatalf("accepted timeout=%+v %v", result, err)
	}
	pending := recoveryCall(t, s, recoveryRequest(s, "status", 0)).Status
	if pending.LatestIndex <= pending.CommittedIndex {
		t.Fatal("missing pending configuration")
	}
	if _, err := s.RecoveryControl(context.Background(), recoveryRequest(s, "remove", 3)); err == nil {
		t.Fatal("pending configuration accepted a second operation")
	}
	verify := recoveryRequest(s, "verify", 0)
	verify.Timeout = 20 * time.Millisecond
	if _, err := s.RecoveryControl(context.Background(), verify); err == nil {
		t.Fatal("Verify succeeded without quorum")
	}
	seal := recoveryRequest(s, "seal-source", 3)
	seal.Timeout = 20 * time.Millisecond
	if result, err := s.RecoveryControl(context.Background(), seal); err == nil || result.ManifestPath != "" {
		t.Fatalf("seal without quorum: %+v %v", result, err)
	}
	t.Logf("membership outcome=%s reconciled committed=%d latest=%d; no checkpoint without quorum", result.Outcome, pending.CommittedIndex, pending.LatestIndex)
}

func blockRecoveryReplication(s *Server) (*recoveryApplyGate, func()) {
	gate := &recoveryApplyGate{entered: make(chan struct{}), release: make(chan struct{})}
	s.transport.(*recoveryTransport).gate.Store(gate)
	var once sync.Once
	return gate, func() { once.Do(func() { s.transport.(*recoveryTransport).gate.Store(nil); close(gate.release) }) }
}

func TestRecoveryMembershipFutureBarrier(t *testing.T) {
	c := newRecoveryCluster(t)
	s := c.leader(t)
	gate, release := blockRecoveryReplication(s)
	defer release()
	r := recoveryRequest(s, recoveryAddOp, 3)
	done := make(chan RecoveryResult, 1)
	go func() { result, _ := s.RecoveryControl(context.Background(), r); done <- result }()
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("replication barrier not reached")
	}
	recoveryEventually(t, func() bool { status := s.cm.recoveryStatus(); return status.LatestIndex > status.CommittedIndex })
	select {
	case result := <-done:
		t.Fatalf("membership replied before commit: %+v", result)
	default:
	}
	if recoveryNonvoter(s.cm.recoveryStatus().Committed, 3) {
		t.Fatal("uncommitted member exposed as committed")
	}
	release()
	select {
	case result := <-done:
		if result.Outcome != recoverySuccess || result.Index == nil || !recoveryNonvoter(result.Status.Committed, 3) {
			t.Fatalf("committed membership result: %+v", result)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("membership did not finish")
	}
}

func TestRecoveryContextWhileMutexBusy(t *testing.T) {
	cm, _ := newInstallSnapshotCM()
	s := &Server{cm: cm}
	cm.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := s.RecoveryControl(context.Background(), RecoveryRequest{Operation: "status", RequestID: "held", Timeout: 10 * time.Millisecond})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
	case <-time.After(time.Second):
		t.Error("context ignored while mutex was busy")
	}
	cm.mu.Unlock()
}

func TestRecoverySourceCheckpoint(t *testing.T) {
	c := newRecoveryCluster(t)
	s := c.leader(t)
	for i := range 12 {
		if err := s.Apply([]byte(fmt.Sprintf("key-%d=value-%d", i, i)), time.Second).Error(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.cm.takeSnapshot(); err != nil {
		t.Fatal(err)
	}
	statusCopy := recoveryCall(t, s, recoveryRequest(s, recoveryStatusOp, 0)).Status
	statusCopy.Snapshot.Configuration.ConfigServers[0].Address = "changed"
	if s.cm.recoveryStatus().Snapshot.Configuration.ConfigServers[0].Address == "changed" {
		t.Fatal("snapshot status aliases consensus state")
	}
	for i := 12; i < 20; i++ {
		if err := s.Apply([]byte(fmt.Sprintf("key-%d=value-%d", i, i)), time.Second).Error(); err != nil {
			t.Fatal(err)
		}
	}
	damaged := (s.serverID + 1) % 3
	c.servers[damaged].Shutdown()
	for _, node := range c.servers {
		node.transport.Disconnect(ServerID(damaged))
		node.transport.Connect(3, "127.0.0.1:1")
	}
	corruptPath := filepath.Join(c.dirs[damaged], "log.dat")
	damagedBytes, err := os.ReadFile(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	damagedBytes[len(damagedBytes)-1] ^= 0xff
	if err := os.WriteFile(corruptPath, damagedBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.InspectRecoverySource(c.dirs[damaged]); err == nil {
		t.Fatal("corrupt isolated node accepted")
	}
	add := recoveryRequest(s, "add-nonvoter", 3)
	add.Address = "127.0.0.1:1"
	recoveryCall(t, s, add)
	gate := &recoveryApplyGate{entered: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	defer release.Do(func() { close(gate.release) })
	c.fsms[s.serverID].gate.Store(gate)
	future := s.Apply([]byte("blocked=value"), time.Second)
	select {
	case <-gate.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("FSM gate not reached")
	}
	publishEntered, publishRelease := make(chan struct{}), make(chan struct{})
	var releasePublish sync.Once
	defer releasePublish.Do(func() { close(publishRelease) })
	c.stores[s.serverID].read = func() {
		if s.cm.recoveryStatus().Role != Dead.String() {
			t.Error("source read preceded Stop")
		}
		select {
		case <-s.quit:
		default:
			t.Error("source read preceded complete Server shutdown")
		}
	}
	c.stores[s.serverID].publish = func() { close(publishEntered); <-publishRelease }
	sealed := make(chan RecoveryResult, 1)
	sealErr := make(chan error, 1)
	r := recoveryRequest(s, "seal-source", 3)
	verifyGate, releaseVerify := blockRecoveryReplication(s)
	defer releaseVerify()
	stopEntered, stopRelease := make(chan struct{}), make(chan struct{})
	var finishStop sync.Once
	defer finishStop.Do(func() { close(stopRelease) })
	s.cm.goSpawn(func() { <-s.cm.shutdownCh; close(stopEntered); <-stopRelease })
	go func() { result, err := s.RecoveryControl(context.Background(), r); sealed <- result; sealErr <- err }()
	select {
	case <-verifyGate.entered:
	case <-time.After(time.Second):
		t.Fatal("Verify barrier not reached")
	}
	select {
	case <-publishEntered:
		t.Fatal("manifest preceded VerifyLeader")
	case result := <-sealed:
		t.Fatalf("seal returned before VerifyLeader: %+v", result)
	case <-time.After(25 * time.Millisecond):
	}
	releaseVerify()
	select {
	case <-publishEntered:
		t.Fatal("manifest reached before applied C")
	case result := <-sealed:
		t.Fatalf("seal returned before applied C: %+v", result)
	case <-time.After(25 * time.Millisecond):
	}
	release.Do(func() { close(gate.release) })
	if err := future.Error(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop barrier not reached")
	}
	select {
	case <-publishEntered:
		t.Fatal("manifest preceded full Stop")
	case <-sealed:
		t.Fatal("seal returned before full Stop")
	default:
	}
	finishStop.Do(func() { close(stopRelease) })
	select {
	case <-publishEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("manifest gate not reached")
	}
	if err := s.Apply([]byte("after=stop"), time.Millisecond).Error(); err == nil {
		t.Fatal("source accepted writes after Stop")
	}
	before, err := c.stores[s.serverID].FileStorage.ReadRecoverySet()
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-sealed:
		t.Fatal("seal returned before durable manifest")
	default:
	}
	releasePublish.Do(func() { close(publishRelease) })
	result := <-sealed
	if err := <-sealErr; err != nil {
		t.Fatalf("seal: %+v %v", result, err)
	}
	if result.Outcome != recoverySuccess {
		t.Fatal(result)
	}
	raw, err := os.ReadFile(result.ManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != result.ManifestHash {
		t.Fatal("manifest hash mismatch")
	}
	var manifest RecoveryManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Checkpoint.CommitIndex < future.Index() || manifest.Checkpoint.AppliedIndex < manifest.Checkpoint.CommitIndex || manifest.ReplacementID != 3 {
		t.Fatalf("insufficient manifest: %+v", manifest)
	}
	if before.Snapshot == nil || before.Snapshot.Index >= manifest.Checkpoint.CommitIndex {
		t.Fatal("test did not require a real suffix")
	}
	requireRecoveryPrefix(t, manifest.Checkpoint.CommitIndex, before)
	after, err := c.stores[s.serverID].FileStorage.ReadRecoverySet()
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("sealed source changed: %v", err)
	}
	invalid := before
	invalid.Entries = nil
	if err := validateRecoveryCheckpoint(manifest.Checkpoint, 3, invalid); err == nil {
		t.Fatal("short suffix accepted")
	}
	got, err := os.ReadFile(corruptPath)
	if err != nil || !reflect.DeepEqual(got, damagedBytes) {
		t.Fatal("damaged evidence changed")
	}
	if root := os.Getenv("RAFT_RECOVERY_ARTIFACTS"); root != "" {
		if err := os.MkdirAll(root, 0o700); err != nil {
			t.Fatal(err)
		}
		dir, err := os.MkdirTemp(root, "m36-")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(filepath.Join(dir, "files"), os.DirFS(c.root)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "result.json"), mustRecoveryJSON(t, result), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("M36: source=%d damaged=%d Nonvoter=3 C=%d applied=%d config=%d R=%s L=%d..%d manifest=%s hash=%s; source immutable after Stop", s.serverID, damaged, manifest.Checkpoint.CommitIndex, manifest.Checkpoint.AppliedIndex, manifest.Checkpoint.CommittedIndex, before.State.SnapshotID, manifest.FirstLogIndex, manifest.LastLogIndex, result.ManifestPath, result.ManifestHash)
}

func requireRecoveryPrefix(t *testing.T, checkpoint int, set contract.RecoverySet) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(set.Directory, "snapshots", set.State.SnapshotID, "state.bin"))
	if err != nil {
		t.Fatal(err)
	}
	fsm := newSnapshotTestFSM()
	if err := fsm.Restore(io.NopCloser(bytes.NewReader(data))); err != nil {
		t.Fatal(err)
	}
	for _, entry := range set.Entries {
		if entry.Index > set.Snapshot.Index && entry.Index <= checkpoint && entry.Type == LogCommand {
			fsm.Apply(&entry)
		}
	}
	want := map[string]string{"blocked": "value"}
	for i := range 20 {
		want[fmt.Sprintf("key-%d", i)] = fmt.Sprintf("value-%d", i)
	}
	if !reflect.DeepEqual(fsm.state, want) {
		t.Fatalf("recovered prefix differs: got=%v want=%v", fsm.state, want)
	}
	t.Logf("all %d confirmed values recovered from the exact snapshot and suffix through C=%d", len(want), checkpoint)
}

func mustRecoveryJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return data
}
