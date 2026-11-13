package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

type replacementProcess struct {
	proc    *exec.Cmd
	input   io.WriteCloser
	output  *bufio.Scanner
	done    <-chan error
	stderr  traceStderr
	stopped bool
}

func replacementProcessStart(t *testing.T, binary, root string, args []string) *replacementProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	p := &replacementProcess{proc: exec.CommandContext(ctx, binary, args...)}
	p.proc.Dir = root
	p.proc.Stderr = &p.stderr
	input, err := p.proc.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.input = input
	output, err := p.proc.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.output = bufio.NewScanner(output)
	p.output.Buffer(make([]byte, 4096), 1<<20)
	if err := p.proc.Start(); err != nil {
		t.Fatal(err)
	}
	p.done = waitForProcess(t, p.proc)
	t.Cleanup(func() {
		if err := p.input.Close(); err != nil && !os.IsNotExist(err) {
			t.Logf("input close: %v", err)
		}
	})
	return p
}

func (p *replacementProcess) call(t *testing.T, request map[string]any) raft.RecoveryResult {
	t.Helper()
	if err := json.NewEncoder(p.input).Encode(request); err != nil {
		t.Fatalf("maintenance write: %v %s", err, p.stderr.String())
	}
	if !p.output.Scan() {
		t.Fatalf("maintenance response: %v %s", p.output.Err(), p.stderr.String())
	}
	var result raft.RecoveryResult
	if err := json.Unmarshal(p.output.Bytes(), &result); err != nil {
		t.Fatalf("response %q: %v", p.output.Text(), err)
	}
	return result
}

func (p *replacementProcess) status(t *testing.T) raft.RecoveryStatus {
	t.Helper()
	r := p.call(t, map[string]any{"operation": "status", "requestID": "status", "timeout": 2000})
	if r.Outcome != "success" {
		t.Fatalf("status: %+v", r)
	}
	return r.Status
}

func (p *replacementProcess) operation(t *testing.T, op string, id int, address string) raft.RecoveryResult {
	t.Helper()
	status := p.status(t)
	r := map[string]any{"operation": op, "requestID": op, "timeout": 5000}
	if op != "verify" {
		r["expectedTerm"] = status.Term
		r["expectedConfigIndex"] = status.CommittedIndex
		r["serverID"] = id
	}
	if address != "" {
		r["address"] = address
	}
	result := p.call(t, r)
	t.Logf("replacement event %s: %+v", op, result)
	if result.Outcome != "success" {
		t.Fatalf("operation failed: %+v %s", result, p.stderr.String())
	}
	return result
}

func (p *replacementProcess) wait(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatalf("process exit: %v %s", err, p.stderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("process did not stop: %s", p.stderr.String())
	}
}

func (p *replacementProcess) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	if err := p.proc.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	p.wait(t)
}

func replacementEventually(t *testing.T, why string, condition func() bool) {
	t.Helper()
	end := time.Now().Add(15 * time.Second)
	for time.Now().Before(end) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("replacement condition not reached: %s", why)
}

func replacementHTTP(address, operation string, request, response any) error {
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	var result *http.Response
	if operation == "verify" {
		result, err = client.Get("http://" + address + "/verifyleader/")
	} else if operation == "weak-get" {
		key := request.(api.GetRequest).Key
		result, err = client.Get("http://" + address + "/weak-get/" + key)
	} else {
		result, err = client.Post("http://"+address+"/"+operation+"/", "application/json", bytes.NewReader(raw))
	}
	if err != nil {
		return err
	}
	decodeErr := json.NewDecoder(result.Body).Decode(response)
	closeErr := result.Body.Close()
	client.CloseIdleConnections()
	if decodeErr != nil {
		return decodeErr
	}
	return closeErr
}

func replacementLeader(t *testing.T, nodes map[int]*replacementProcess) int {
	t.Helper()
	leader := -1
	replacementEventually(t, "stable leader", func() bool {
		for id, p := range nodes {
			if p.stopped {
				continue
			}
			s := p.status(t)
			if s.Role == "Leader" && s.CommittedIndex == s.LatestIndex {
				leader = id
				return true
			}
		}
		return false
	})
	nodes[leader].operation(t, "verify", 0, "")
	return leader
}

func TestTrustedNodeReplacement(t *testing.T) {
	t.Cleanup(leaktest.CheckTimeout(t, 3*time.Second))
	binary := buildAtomicNode(t)
	root := t.TempDir()
	rpc, httpAddr, dirs := make([]string, 4), make([]string, 4), make([]string, 4)
	for id := range 4 {
		rpc[id] = freeTCPAddr(t)
		httpAddr[id] = freeTCPAddr(t)
		dirs[id] = filepath.Join(root, fmt.Sprintf("node-%d", id))
	}
	args := func(id int, maintenance bool, withNew bool) []string {
		peers := []string{}
		limit := 3
		if withNew {
			limit = 4
		}
		for other := range limit {
			if id != other {
				peers = append(peers, fmt.Sprintf("%d=%s", other, rpc[other]))
			}
		}
		result := []string{fmt.Sprintf("-number=%d", id), "-data-dir=" + dirs[id], "-rpc-addr=" + rpc[id], "-http-addr=" + httpAddr[id], "-peers=" + strings.Join(peers, ","), "-trace-log-level=0", "-snapshot-threshold=8", "-snapshot-interval=50ms"}
		if maintenance {
			result = append(result, "-maintenance-stdin")
		}
		return result
	}
	nodes := map[int]*replacementProcess{}
	for id := range 3 {
		nodes[id] = replacementProcessStart(t, binary, root, args(id, false, false))
	}
	leader := -1
	replacementEventually(t, "HTTP leader", func() bool {
		for id := range 3 {
			var r api.StatusResponse
			if replacementHTTP(httpAddr[id], "verify", struct{}{}, &r) == nil && r.RespStatus == api.StatusOK {
				leader = id
				return true
			}
		}
		return false
	})
	const count = 24
	for i := range count {
		var response api.PutResponse
		err := replacementHTTP(httpAddr[leader], "put", api.PutRequest{Key: fmt.Sprintf("confirmed-%02d", i), Value: fmt.Sprintf("value-%02d", i)}, &response)
		if err != nil || response.RespStatus != api.StatusOK {
			t.Fatalf("confirmed write %d: %+v %v", i, response, err)
		}
	}
	for _, p := range nodes {
		p.stop(t)
	}
	damaged := (leader + 1) % 3
	old, err := os.ReadFile(filepath.Join(dirs[damaged], "log.dat"))
	if err != nil {
		t.Fatal(err)
	}
	old[len(old)-1] ^= 0xff
	if err := os.WriteFile(filepath.Join(dirs[damaged], "log.dat"), old, 0o600); err != nil {
		t.Fatal(err)
	}
	damagedFiles := replacementFiles(t, dirs[damaged])
	failed := exec.Command(binary, args(damaged, true, true)...)
	failed.Dir = root
	output, err := failed.CombinedOutput()
	if err == nil {
		t.Fatalf("corrupt node started: %s", output)
	}
	t.Logf("old startup rc=1: %s", output)
	for id := range 3 {
		if id != damaged {
			nodes[id] = replacementProcessStart(t, binary, root, args(id, true, true))
			assertNoListener(t, httpAddr[id])
		}
	}
	source := replacementLeader(t, nodes)
	added := nodes[source].operation(t, "add-nonvoter", 3, rpc[3])
	if !replacementHasRole(added.Status.Committed, 3, raft.Nonvoter) {
		t.Fatal("new ID is not a committed Nonvoter")
	}
	sealed := nodes[source].operation(t, "seal-source", 3, "")
	nodes[source].wait(t)
	var manifest raft.RecoveryManifest
	raw, err := os.ReadFile(sealed.ManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Source.Snapshot == nil {
		t.Fatal("source has no snapshot")
	}
	if manifest.Checkpoint.CommitIndex < manifest.Source.Snapshot.Index {
		t.Fatal("checkpoint does not cover source snapshot")
	}
	sourceFiles := replacementFiles(t, dirs[source])
	survivor := 3 - source - damaged
	statusBefore := nodes[survivor].status(t)
	noQuorum := nodes[survivor].call(t, map[string]any{"operation": "verify", "requestID": "no-quorum", "timeout": 500})
	if noQuorum.Outcome == "success" {
		t.Fatal("one voter verified a quorum")
	}
	if nodes[survivor].status(t).CommitIndex > manifest.Checkpoint.CommitIndex {
		t.Fatal("new confirmation while quorum absent")
	}
	t.Logf("offline outage: source=%d stopped, remaining voter=%d, verify=%s, prior commit=%d", source, survivor, noQuorum.Outcome, statusBefore.CommitIndex)
	inv := replacementInventory{ManifestSHA256: sealed.ManifestHash, Provenance: "test process inventory, successful VerifyLeader and seal response", UsedIDs: []int{0, 1, 2}, RetiredID: damaged, SourceStopped: true, QuorumVerified: true, ExclusivePaths: true}
	for _, s := range manifest.Checkpoint.Committed.ConfigServers {
		inv.Members = append(inv.Members, replacementMember{ID: int(s.ID), ConfigAddress: string(s.Address), RPCAddress: rpc[s.ID], Host: "loopback-test-host", Directory: dirs[s.ID]})
	}
	inventoryPath := filepath.Join(root, "inventory.json")
	replacementJSON(t, inventoryPath, &inv)
	prepare := []string{"-prepare-replacement=" + sealed.ManifestPath, "-replacement-inventory=" + inventoryPath, "-replacement-source=" + dirs[source], "-replacement-destination=" + dirs[3], "-replacement-id=3", "-trace-log-level=0"}
	proc := exec.Command(binary, prepare...)
	proc.Dir = root
	if output, err := proc.CombinedOutput(); err != nil {
		t.Fatalf("prepare command: %v %s", err, output)
	}
	t.Log("copy published: preparation rc=0")
	preparedFiles := replacementFiles(t, dirs[3])
	if !reflect.DeepEqual(sourceFiles, replacementFiles(t, dirs[source])) {
		t.Fatal("copy modified stopped source")
	}
	// Исходный voter возвращается раньше любых дальнейших изменений состава.
	nodes[source] = replacementProcessStart(t, binary, root, args(source, true, true))
	source = replacementLeader(t, nodes)
	assertNoListener(t, httpAddr[source])
	t.Log("source returned in maintenance mode; quorum verified")
	first := append(args(3, true, true), "-replacement-manifest="+sealed.ManifestPath, "-replacement-inventory="+inventoryPath, "-replacement-id=3")
	nodes[3] = replacementProcessStart(t, binary, root, first)
	nodes[source].operation(t, "verify", 0, "")
	checkpoint2 := nodes[source].status(t).CommitIndex
	if checkpoint2 < manifest.Checkpoint.CommitIndex {
		t.Fatal("C2 regressed")
	}
	replacementEventually(t, "replacement caught up", func() bool {
		s := nodes[source].status(t)
		n := nodes[3].status(t)
		return s.MatchIndex[3] >= checkpoint2 && n.AppliedIndex >= checkpoint2 && replacementHasRole(n.Latest, 3, raft.Nonvoter) && n.Role == "Follower"
	})
	assertNoListener(t, httpAddr[3])
	t.Logf("replacement match/applied reached C2=%d as Nonvoter", checkpoint2)
	// Одна замена без voter-кворума не должна начать выборы.
	term := nodes[3].status(t).Term
	nodes[3].stop(t)
	nodes[3] = replacementProcessStart(t, binary, root, args(3, true, true))
	replacementEventually(t, "restart applied C2", func() bool { return nodes[3].status(t).AppliedIndex >= checkpoint2 })
	if nodes[3].status(t).Term < term {
		t.Fatal("restart rolled back term")
	}
	t.Log("replacement restart restored applied checkpoint without manifest replay")
	// Единственный оставшийся voter вместе с Nonvoter не образует кворум.
	nodes[source].stop(t)
	surviving := -1
	for id, p := range nodes {
		if id != 3 && !p.stopped {
			surviving = id
		}
	}
	before := nodes[3].status(t)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status := nodes[3].status(t)
		if status.Role != "Follower" || status.Term != before.Term || status.CommitIndex > checkpoint2 {
			t.Fatalf("Nonvoter election or quorum violation: %+v", status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	rejected := nodes[surviving].call(t, map[string]any{"operation": "verify", "requestID": "nonvoter-not-quorum", "timeout": 500})
	if rejected.Outcome == "success" {
		t.Fatal("Nonvoter counted toward quorum")
	}
	nodes[source] = replacementProcessStart(t, binary, root, args(source, true, true))
	t.Log("Nonvoter did not start elections or provide a quorum")
	source = replacementLeader(t, nodes)
	nodes[source].operation(t, "remove", damaged, "")
	promoted := nodes[source].operation(t, "promote", 3, rpc[3])
	if replacementHasRole(promoted.Status.Committed, damaged, raft.Voter) || !replacementHasRole(promoted.Status.Committed, 3, raft.Voter) {
		t.Fatal("replacement membership incorrect")
	}
	replacementEventually(t, "replacement applied promotion", func() bool {
		status := nodes[3].status(t)
		return status.AppliedIndex >= *promoted.Index && status.LatestIndex == *promoted.Index && replacementHasRole(status.Latest, 3, raft.Voter)
	})
	for id, p := range nodes {
		if id != damaged {
			p.stop(t)
		}
	}
	// HTTP разрешается только после догонки, повторного старта и смены состава.
	for id := range 4 {
		if id != damaged {
			start := args(id, false, true)
			if id != 3 {
				start = append(start, "-reelection-timeout=5s")
			}
			nodes[id] = replacementProcessStart(t, binary, root, start)
		}
	}
	leader = 3
	replacementEventually(t, "replacement elected after restart", func() bool {
		var r api.StatusResponse
		return replacementHTTP(httpAddr[3], "verify", struct{}{}, &r) == nil && r.RespStatus == api.StatusOK
	})
	for i := range count {
		key := fmt.Sprintf("confirmed-%02d", i)
		want := fmt.Sprintf("value-%02d", i)
		var r api.GetResponse
		if err := replacementHTTP(httpAddr[leader], "get", api.GetRequest{Key: key}, &r); err != nil || r.RespStatus != api.StatusOK || !r.KeyFound || r.Value != want {
			t.Fatalf("confirmed prefix %s: %+v %v", key, r, err)
		}
		replacementEventually(t, "replacement contains "+key, func() bool {
			var n api.GetResponse
			return replacementHTTP(httpAddr[3], "weak-get", api.GetRequest{Key: key}, &n) == nil && n.KeyFound && n.Value == want
		})
	}
	var response api.PutResponse
	if err := replacementHTTP(httpAddr[leader], "put", api.PutRequest{Key: "after-replacement", Value: "confirmed"}, &response); err != nil || response.RespStatus != api.StatusOK {
		t.Fatalf("next Apply: %+v %v", response, err)
	}
	for id, p := range nodes {
		if id != damaged {
			p.stop(t)
		}
	}
	if !reflect.DeepEqual(damagedFiles, replacementFiles(t, dirs[damaged])) {
		t.Fatal("damaged evidence changed")
	}
	set, err := store.InspectRecoverySource(dirs[3])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("M37: all %d confirmed values restored; next Apply succeeded; final term=%d", count, set.State.CurrentTerm)
	if artifact := os.Getenv("RAFT_REPLACEMENT_ARTIFACTS"); artifact != "" {
		target := filepath.Join(artifact, filepath.Base(filepath.Dir(root))+"-"+filepath.Base(root))
		if err := os.MkdirAll(target, 0o700); err != nil {
			t.Fatal(err)
		}
		replacementJSON(t, filepath.Join(target, "manifest.json"), &manifest)
		replacementJSON(t, filepath.Join(target, "inventory.json"), &inv)
		hashes := map[string]string{}
		for name, data := range damagedFiles {
			hashes[name] = replacementHash(data)
		}
		replacementJSON(t, filepath.Join(target, "damaged-hashes.json"), hashes)
		replacementJSON(t, filepath.Join(target, "replacement-final.json"), &set)
		replacementJSON(t, filepath.Join(target, "events.json"), map[string]any{
			"sourceID": manifest.SourceID, "damagedID": damaged, "replacementID": 3,
			"C": manifest.Checkpoint.CommitIndex, "C2": checkpoint2,
			"promotionIndex": *promoted.Index, "confirmedValues": count,
			"nonvoterQuorumRejected": true, "restartPassed": true, "nextApplyPassed": true,
			"sourceReturnedBeforeMembership": true,
		})
		for label, files := range map[string]map[string][]byte{"source-sealed": sourceFiles, "replacement-prepared": preparedFiles} {
			for name, data := range files {
				path := filepath.Join(target, label, name)
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}

		for id := range 4 {
			for name, data := range replacementFiles(t, dirs[id]) {
				path := filepath.Join(target, fmt.Sprint(id), name)
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}
