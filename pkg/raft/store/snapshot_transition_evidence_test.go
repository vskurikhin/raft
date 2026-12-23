package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type transitionImage struct {
	Directory                       bool
	VolatileData, DurableData       []byte
	VolatileEntries, DurableEntries map[string]int
}

type transitionRecord struct {
	Test, Event             string
	Function, Moment        string
	CallNumber              int
	EventNumber, NameChoice int
	WALReturned             bool
	Expected, Actual        contract.PersistentState
	ExpectedLog, ActualLog  []contract.LogEntry
	Images                  map[string]json.RawMessage
	Events                  []string
	Result                  string
}

func transitionEvidence(t *testing.T, m *snapshotTransition, event string, point, choice int, want contract.PersistentState, entries []contract.LogEntry) *transitionRecord {
	t.Helper()
	r := &transitionRecord{Test: t.Name(), Event: event, EventNumber: point + 1, NameChoice: choice,
		WALReturned: m.returned, Expected: want, ExpectedLog: entries, Images: make(map[string]json.RawMessage)}
	parts := strings.SplitN(event, ":", 3)
	r.Moment, r.Function = parts[0], parts[1]
	for _, observed := range m.medium.events {
		if strings.HasPrefix(observed, "before:"+r.Function+":") {
			r.CallNumber++
		}
	}
	if r.Function == "StoreState" {
		r.CallNumber = 1
	}
	r.capture("before-crash", m.medium)
	return r
}

func (r *transitionRecord) capture(phase string, m *snapshotMedium) {
	nodes := make(map[int]transitionImage, len(m.nodes))
	for id, node := range m.nodes {
		nodes[id] = transitionImage{node.dir, node.data, node.durableData, node.entries, node.durableEntries}
	}
	// Сериализация отделяет образ от дальнейших изменений модели. Имена всех
	// каталогов восстанавливаются обходом entries от inode 0, включая tmp.
	data, err := json.Marshal(nodes)
	if err != nil {
		panic(fmt.Sprintf("encode model image: %v", err))
	}
	r.Images[phase] = data
}

func (r *transitionRecord) finish(t *testing.T, m *snapshotTransition, want contract.PersistentState, entries []contract.LogEntry) {
	t.Helper()
	assertTransitionBasis(t, m.wal, m.store, want, entries)
	var err error
	r.Actual, r.ActualLog, err = m.wal.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	r.capture("final-recovery", m.medium)
	r.Events, r.Result = m.medium.events, "PASS"
	if dir := os.Getenv("RAFT_SNAPSHOT_CRASH_ARTIFACTS"); dir != "" {
		path := filepath.Join(dir, filepath.FromSlash(t.Name())+".json")
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		data, err := json.MarshalIndent(r, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("event=%d:%s names=%d WAL_returned=%t recovered_R=%s term=%d vote=%d suffix_entries=%d history=0..12 repeated_crash=true",
		r.EventNumber, r.Event, r.NameChoice, r.WALReturned, want.SnapshotID, want.CurrentTerm, want.VotedFor, len(entries))
}
