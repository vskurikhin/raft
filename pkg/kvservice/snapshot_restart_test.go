package kvservice

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
)

// TestStage4RestartAfterSnapshot проверяет восстановление трёх узлов
// после создания снимков, сокращения журнала и перезапуска. Узлы используют
// FileStorage с журналом версии 4 и FileSnapshot. Тест проверяет наличие
// записей после границы снимка, декодирование команд, значения всех
// записанных ключей и репликацию изменений после смены лидера.
//
// Если данные команды нарушают формат KVC1, Raft всё равно фиксирует
// запись. Тест ожидает nil от ApplyFuture.Error и проверяет через
// errors.Is, что ApplyFuture.Response возвращает ошибку errCorruptCommand.
func TestStage4RestartAfterSnapshot(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	const (
		before = 200
		after  = 10
	)
	fileNodes := []*fileNode{{dir: t.TempDir()}, {dir: t.TempDir()}, {dir: t.TempDir()}}
	key := func(i int) string { return fmt.Sprintf("k%03d", i) }
	val := func(i int) string { return fmt.Sprintf("v%d", i) }

	c := startFileCluster(t, fileNodes)
	leaderIdx := c.leaderIndex(t)
	for i := range before {
		putOK(t, c.nodes[leaderIdx], key(i), val(i))
	}
	waitFor(t, "a snapshot with log compaction on all nodes", func() bool {
		for _, node := range fileNodes {
			snaps, err := node.snaps.List()
			if err != nil || len(snaps) == 0 {
				return false
			}
			entries, err := node.storage.LoadLog()
			if err != nil || len(entries) == 0 || entries[0].Index == 0 {
				return false
			}
		}
		return true
	})
	for i := before; i < before+after; i++ {
		putOK(t, c.nodes[leaderIdx], key(i), val(i))
	}
	waitFor(t, "the last command on all nodes", func() bool {
		return storedOnAll(c.nodes, key(before+after-1), val(before+after-1))
	})
	c.shutdown(t)

	// Перезапуск: каждый узел восстанавливает снимок и v3-суффикс со
	// своими bytes; команды суффикса строго декодируются.
	c = startFileCluster(t, fileNodes)
	defer func() { c.shutdown(t) }()
	for i, node := range fileNodes {
		snaps, err := node.snaps.List()
		if err != nil || len(snaps) == 0 {
			t.Fatalf("node %d: snapshots %v, err %v", i, snaps, err)
		}
		entries, err := node.storage.LoadLog()
		if err != nil {
			t.Fatalf("node %d: LoadLog: %v", i, err)
		}
		last := entries[len(entries)-1]
		if entries[0].Index == 0 || last.Index <= snaps[0].Index {
			t.Fatalf("node %d: log [%d..%d], snapshot %d: want a compacted log with a suffix after the snapshot",
				i, entries[0].Index, last.Index, snaps[0].Index)
		}
		for _, e := range entries {
			if e.Type != raft.LogCommand {
				continue
			}
			if _, err := DecodeCommand(e.Data); err != nil {
				t.Fatalf("node %d: restored command %d does not decode: %v", i, e.Index, err)
			}
		}
	}
	waitFor(t, "restored KV state on all nodes", func() bool {
		for i := range before + after {
			if !storedOnAll(c.nodes, key(i), val(i)) {
				return false
			}
		}
		return true
	})

	leaderIdx = c.leaderIndex(t)
	var get api.GetResponse
	postJSON(t, c.nodes[leaderIdx].handleGet, "/get/", api.GetRequest{Key: key(0)}, &get)
	if get != (api.GetResponse{RespStatus: api.StatusOK, KeyFound: true, Value: val(0)}) {
		t.Fatalf("GET before snapshot key = %+v", get)
	}
	if put := putOK(t, c.nodes[leaderIdx], key(before), "after-restart"); !put.KeyFound || put.PrevValue != val(before) {
		t.Fatalf("PUT of a suffix key = %+v", put)
	}

	// Смена лидера: прежний лидер изолирован, новый принимает команды.
	c.isolate(t, leaderIdx)
	newIdx := c.otherLeader(t, leaderIdx)
	if put := putOK(t, c.nodes[newIdx], "after-failover", "x"); put.KeyFound {
		t.Fatalf("PUT on the new leader = %+v", put)
	}
	var cas api.CASResponse
	postJSON(t, c.nodes[newIdx].handleCAS, "/cas/", api.CASRequest{Key: key(1), CompareValue: val(1), Value: "cas-value"}, &cas)
	if cas != (api.CASResponse{RespStatus: api.StatusOK, KeyFound: true, PrevValue: val(1)}) {
		t.Fatalf("CAS on the new leader = %+v", cas)
	}
	for j := range c.nodes {
		if j != leaderIdx {
			c.link(t, leaderIdx, j)
		}
	}
	waitFor(t, "replication to the former leader", func() bool {
		return storedOnAll(c.nodes, "after-failover", "x") &&
			storedOnAll(c.nodes, key(1), "cas-value") &&
			storedOnAll(c.nodes, key(before), "after-restart")
	})

	// Не-команда в журнале: Raft фиксирует запись, результат —
	// errCorruptCommand, состояние не меняется.
	current := c.nodes[c.otherLeader(t, -1)]
	future := current.rs.Apply([]byte("not a KV command"), 5*time.Second)
	if err := future.Error(); err != nil {
		t.Fatalf("Apply of raw bytes: %v", err)
	}
	if resErr, ok := future.Response().(error); !ok || !errors.Is(resErr, errCorruptCommand) {
		t.Fatalf("future response %#v, want errCorruptCommand", future.Response())
	}
}
