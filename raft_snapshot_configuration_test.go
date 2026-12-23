package raft

import (
	"errors"
	"testing"
)

func TestSnapshotConfigurationAtAppliedIndex(t *testing.T) {
	initial := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}}}
	changed := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "new", Suffrage: Voter}}}
	data, err := EncodeConfiguration(changed)
	if err != nil {
		t.Fatal(err)
	}
	cm, _ := newInstallSnapshotCM()
	cm.cmState.initialConfiguration = copySnapshotConfiguration(initial)
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	for _, kind := range []LogType{LogNoop, LogConfiguration} {
		cm.cmState.log = []LogEntry{{Index: 0, Term: 2, Type: kind, Data: data}}
		cm.mu.Lock()
		cfg, index, err := cm.configurationAtIndexLocked(0)
		cm.mu.Unlock()
		want := "0"
		if kind == LogConfiguration {
			want = "new"
		}
		if err != nil || index != 0 || string(cfg.ConfigServers[0].Address) != want {
			t.Fatalf("type=%v config=%+v index=%d err=%v", kind, cfg, index, err)
		}
	}
	cm.mu.Lock()
	_, _, err = cm.configurationAtIndexLocked(-1)
	cm.mu.Unlock()
	if !errors.Is(err, ErrNothingNewToSnapshot) {
		t.Fatalf("negative boundary accepted: %v", err)
	}
	cm.cmState.snapshotMeta = &SnapshotMeta{Index: 10, Term: 2, ConfigIndex: 0, Configuration: changed}
	cm.mu.Lock()
	cfg, index, err := cm.configurationAtIndexLocked(10)
	cm.mu.Unlock()
	if err != nil || index != 0 || cfg.ConfigServers[0].Address != "new" {
		t.Fatalf("snapshot config=%+v index=%d err=%v", cfg, index, err)
	}
	// Защитная проверка повреждённого retained-состава: валидная основа и
	// запись её конфигурации в журнале обязаны совпадать.
	cm.cmState.snapshotMeta.Configuration = initial
	cm.mu.Lock()
	_, _, err = cm.configurationAtIndexLocked(10)
	cm.mu.Unlock()
	if err == nil {
		t.Fatal("conflicting retained configuration accepted")
	}
}

func TestSnapshotCapturesConfigurationOfFSMBoundary(t *testing.T) {
	cm, _ := newInstallSnapshotCM()
	cm.cmState.initialConfiguration = copySnapshotConfiguration(cm.cmState.configurations.latest)
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	cm.cmState.fsmAppliedIndex = 0
	cm.cmState.lastApplied = 1
	cm.cmState.commitIndex = 1
	next := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "changed", Suffrage: Voter}}}
	data, err := EncodeConfiguration(next)
	if err != nil {
		t.Fatal(err)
	}
	cm.cmState.log = []LogEntry{{Index: 0, Term: 2, Type: LogNoop}, {Index: 1, Term: 2, Type: LogConfiguration, Data: data}}
	cm.cmState.configurations.committed = next
	cm.cmState.configurations.committedIndex = 1
	cm.cmState.configurations.latest = next
	cm.cmState.configurations.latestIndex = 1
	cm.rebuildTermIndexMapLocked()
	req := &reqSnapshotFuture{}
	req.init(cm.shutdownCh)
	cm.handleFsmSnapshot(req)
	if err := req.Error(); err != nil {
		t.Fatal(err)
	}
	defer req.snapshot.Release()
	if req.index != 0 || req.configIndex != 0 || req.configuration.ConfigServers[0].Address != "0" {
		t.Fatalf("captured future=%+v", req)
	}
	cm.cmState.initialConfiguration.ConfigServers[0].Address = "mutated"
	if req.configuration.ConfigServers[0].Address != "0" {
		t.Fatal("snapshot configuration aliases mutable state")
	}
}
