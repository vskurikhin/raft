package raft

import "testing"

func newAtomicTestCM(t testing.TB, id int, peers []int, transport Transport, storage LogStorage, fsm FSM, ready <-chan any, snapshots ...SnapshotStore) *ConsensusModule {
	t.Helper()
	cm := newConsensusModule(cmConfig{requireAtomicStorage: true}, id, peers, transport, storage, fsm, ready, snapshots...)
	if cm.atomicStorage == nil {
		t.Fatal("constructor did not select atomic storage")
	}
	if len(snapshots) > 0 && !IsNilInterface(snapshots[0]) && cm.managedSnapshots == nil {
		t.Fatal("constructor did not enable managed snapshots")
	}
	return cm
}

// newLegacyTestCM создаёт узел через NewConsensusModule и проверяет,
// что узел работает без атомарного сохранения состояния.
func newLegacyTestCM(t testing.TB, id int, peers []int, transport Transport, storage LogStorage, fsm FSM, ready <-chan any, snapshots ...SnapshotStore) *ConsensusModule {
	t.Helper()
	cm := NewConsensusModule(id, peers, transport, storage, fsm, ready, snapshots...)
	if cm.atomicStorage != nil {
		t.Fatal("legacy regression unexpectedly selected atomic storage")
	}
	return cm
}
