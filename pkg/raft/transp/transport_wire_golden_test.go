package transp

import (
	"bytes"
	"encoding/gob"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// wireProbe хранит значение в интерфейсном поле, чтобы при кодировании
// в формате gob в поток попала зарегистрированная метка конкретного типа.
type wireProbe struct {
	Value any
}

// TestWireLabelsGolden проверяет метки одиннадцати типов RPC в формате gob.
// Для каждого типа тест сверяет строку из testdata/wire_labels.txt
// с именем, составленным из префикса «github.com/vskurikhin/raft.»
// и имени типа в сетевом формате. Метка AppendEntriesArgs нужна для отказа
// от запросов прежнего формата, текущая метка — AppendEntriesBytesV1.
//
// Тест кодирует значение в интерфейсном поле и ищет в потоке байты
// эталонной метки. Если метка отсутствует, тест выводит ожидаемую метку
// и фактический поток в шестнадцатеричном виде.
func TestWireLabelsGolden(t *testing.T) {
	labels := readWireLabels(t)
	if len(labels) != 11 {
		t.Fatalf("testdata/wire_labels.txt содержит %d строк, want 11", len(labels))
	}

	tests := []struct {
		name  string
		value any
	}{
		{"AppendEntriesArgs", contract.AppendEntriesArgs{}},
		{"AppendEntriesBytesV1", appendEntriesBytesV1{}},
		{"AppendEntriesReply", contract.AppendEntriesReply{}},
		{"RequestVoteArgs", contract.RequestVoteArgs{}},
		{"RequestVoteReply", contract.RequestVoteReply{}},
		{"TimeoutNowRequest", contract.TimeoutNowRequest{}},
		{"TimeoutNowResponse", contract.TimeoutNowResponse{}},
		{"RequestPreVoteArgs", contract.RequestPreVoteArgs{}},
		{"RequestPreVoteReply", contract.RequestPreVoteReply{}},
		{"InstallSnapshotRequest", contract.InstallSnapshotRequest{}},
		{"InstallSnapshotResponse", contract.InstallSnapshotResponse{}},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := labels[i]
			wantLabel := "github.com/vskurikhin/raft." + tt.name
			if want != wantLabel {
				t.Fatalf("эталонная метка %q не совпадает с ожидаемой %q", want, wantLabel)
			}

			var buf bytes.Buffer
			if err := gob.NewEncoder(&buf).Encode(&wireProbe{Value: tt.value}); err != nil {
				t.Fatalf("gob.Encode(%s): %v", tt.name, err)
			}
			if !bytes.Contains(buf.Bytes(), []byte(want)) {
				t.Fatalf(
					"поток для %s не содержит метку %q; фактический поток:\n%x",
					tt.name, want, buf.Bytes(),
				)
			}
		})
	}
}

// readWireLabels читает эталонные метки из testdata/wire_labels.txt,
// удаляет пробелы по краям строк и пропускает пустые строки.
func readWireLabels(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "wire_labels.txt"))
	if err != nil {
		t.Fatalf("не удалось прочитать testdata/wire_labels.txt: %v", err)
	}
	var labels []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		labels = append(labels, line)
	}
	return labels
}
