package kvservice

import (
	"bytes"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// TestStage4BytesOutliveFutureAcrossStepDown — преемник D
// TestCommandDataOutlivesFutureAcrossStepDown (матрица «Смена лидера/отказ»):
// живой кластер из трёх узлов. Команда фиксируется лидером L и ведомым F1,
// пока F2 отрезан; ответ HTTP получен, future завершён. После сборки мусора L
// изолируется; F1 становится лидером и передаёт F2 запись, восстановленную из
// журнала; неподтверждённая запись изолированного L при шаге вниз
// переписывается. Байты записи на диске всех узлов остаются побайтово равны
// единственному кодированию команды.
func TestStage4BytesOutliveFutureAcrossStepDown(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	const (
		key  = "step-down"
		lost = "step-down-lost"
	)
	nodes, storages, ready, cleanup := newThreeNodeKVCluster(t)
	defer cleanup()
	close(ready)
	l := waitForKVLeader(t, nodes)
	f1, f2 := (l+1)%3, (l+2)%3

	isolateStage4Node(t, nodes, f2)
	var putResp api.PutResponse
	postJSON(t, nodes[l].handlePut, "/put/", api.PutRequest{Key: key, Value: "v1"}, &putResp)
	if putResp != (api.PutResponse{RespStatus: api.StatusOK, KeyFound: false, PrevValue: ""}) {
		t.Fatalf("PUT = %+v", putResp)
	}
	wantBytes, err := EncodeCommand(Command{Kind: CommandPut, Key: key, Value: "v1", ID: l})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	runtime.GC()
	runtime.GC()

	// Изолированный L ещё лидер в своём сроке: команда попадает в его
	// журнал, но не фиксируется; future завершится отказом при шаге вниз.
	isolateStage4Node(t, nodes, l)
	lostBytes, err := EncodeCommand(Command{Kind: CommandPut, Key: lost, Value: "x"})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	lostFuture := nodes[l].rs.Apply(lostBytes, 5*time.Second)

	linkStage4Nodes(t, nodes, f1, f2)
	waitFor(t, "F1 to lead and replicate to F2", func() bool {
		return nodes[f1].IsLeader() && logHasKey(storages[f2], key)
	})
	if err := lostFuture.Error(); !errors.Is(err, raft.ErrLeadershipLost) && !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("isolated leader Apply error = %v, want leadership lost or not leader", err)
	}
	runtime.GC()

	linkStage4Nodes(t, nodes, l, f1)
	linkStage4Nodes(t, nodes, l, f2)
	waitFor(t, "the old leader to step down and catch up", func() bool {
		return !nodes[l].IsLeader() && storedOnAll(nodes, key, "v1") && !logHasKey(storages[l], lost)
	})
	if _, found := nodes[l].ds.Get(lost); found {
		t.Fatal("uncommitted command of the old leader was applied")
	}

	// Байты подтверждённой команды на диске каждого узла равны единственному
	// кодированию: повторная передача, запись и переписывание журнала его не
	// меняют.
	for i, ms := range storages {
		if !logHasCommandBytes(ms, wantBytes) {
			t.Fatalf("node %d log has no command bytes equal to the single encoding %x", i, wantBytes)
		}
	}
}

// logHasKey сообщает, что журнал узла содержит декодируемую команду с
// ключом key.
func logHasKey(ms *store.MapStorage, key string) bool {
	entries, err := ms.LoadLog()
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.Type != raft.LogCommand {
			continue
		}
		cmd, err := DecodeCommand(e.Data)
		if err == nil && cmd.Key == key {
			return true
		}
	}
	return false
}

// logHasCommandBytes сообщает, что журнал узла содержит запись LogCommand,
// побайтово равную want.
func logHasCommandBytes(ms *store.MapStorage, want []byte) bool {
	entries, err := ms.LoadLog()
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.Type == raft.LogCommand && bytes.Equal(e.Data, want) {
			return true
		}
	}
	return false
}
