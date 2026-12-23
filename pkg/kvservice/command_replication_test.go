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

// TestStage4BytesOutliveFutureAcrossStepDown проверяет сохранность байтов
// зафиксированной команды после ответа по HTTP, сборки мусора и смены лидера.
// Тест сверяет данные записи в журналах всех трёх узлов с результатом
// EncodeCommand. Журналы хранятся в памяти (MapStorage).
//
// Новый лидер передаёт команду ранее изолированному ведомому. Попытка
// записать другую команду на прежнем лидере завершается с ErrLeadershipLost
// или ErrNotLeader. После восстановления связи ключ этой команды должен
// отсутствовать в журнале и хранилище данных прежнего лидера.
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

// logHasCommandBytes проверяет, есть ли в журнале запись LogCommand,
// у которой поле Data побайтово совпадает с want.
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
