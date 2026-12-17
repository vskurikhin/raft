package store

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"hash/crc32"
	"reflect"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// atomicPacketWithConfiguration собирает пакет журнала версии 4
// с заданными байтами конфигурации снимка. Функция пересчитывает
// длину тела, число записей и контрольные суммы CRC-32C, чтобы тест
// мог проверить декодирование конфигурации внутри целого пакета.
func atomicPacketWithConfiguration(
	t *testing.T,
	kind byte,
	state contract.PersistentState,
	entries []encodedLogEntry,
	config []byte,
) []byte {
	t.Helper()
	body := new(bytes.Buffer)
	write := func(value any) {
		t.Helper()
		if err := binary.Write(body, binary.BigEndian, value); err != nil {
			t.Fatal(err)
		}
	}
	for _, value := range []int{state.CurrentTerm, state.VotedFor, state.LastSnapshotIndex, state.LastSnapshotTerm} {
		write(int64(value))
	}
	write(uint32(len(state.SnapshotID)))
	if _, err := body.WriteString(state.SnapshotID); err != nil {
		t.Fatal(err)
	}
	write(int64(state.SnapshotConfigIndex))
	write(uint64(len(config)))
	if _, err := body.Write(config); err != nil {
		t.Fatal(err)
	}
	if _, err := body.Write(encodeLogBodyEncoded(entries)); err != nil {
		t.Fatal(err)
	}

	header := encodeLogBatchHeader(uint64(body.Len()), uint64(len(entries)))
	copy(header[:4], "RLB4")
	header[4] = kind
	sum := crc32.Checksum(header[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:])
	binary.BigEndian.PutUint32(header[24:28], sum)
	footer := encodeLogFooter(header[:], body.Bytes())
	copy(footer[4:], "RLCMIT4\x00")

	packet := make([]byte, 0, logBatchHeaderSize+body.Len()+logFooterSize)
	packet = append(packet, header[:]...)
	packet = append(packet, body.Bytes()...)
	packet = append(packet, footer[:]...)
	return packet
}

func encodeConfigurationBytes(t *testing.T, cfg contract.Configuration) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(cfg); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func atomicContractFixture(t *testing.T) (contract.PersistentState, []encodedLogEntry, []byte) {
	t.Helper()
	state := contract.PersistentState{
		CurrentTerm:         2,
		VotedFor:            -1,
		LastSnapshotIndex:   5,
		LastSnapshotTerm:    1,
		SnapshotID:          "snapshot-5",
		SnapshotConfigIndex: 3,
		SnapshotConfiguration: contract.Configuration{ConfigServers: []contract.ConfigServer{
			{ID: 1, Address: "node-1", Suffrage: contract.Voter},
			{ID: 2, Address: "node-2", Suffrage: contract.Voter},
			{ID: 3, Address: "node-3", Suffrage: contract.Nonvoter},
		}},
	}
	entries, err := encodeLogEntries([]contract.LogEntry{
		{Index: 6, Term: 2, Type: contract.LogCommand, Data: []byte("k1=v1")},
		{Index: 7, Term: 2, Type: contract.LogNoop},
	})
	if err != nil {
		t.Fatal(err)
	}
	packet, err := encodeAtomicPacket(atomicBase, state, entries)
	if err != nil {
		t.Fatal(err)
	}
	file := append(encodeAtomicHeader(), packet...)
	return state, entries, file
}

func TestAtomicSnapshotConfigurationDecodeContract(t *testing.T) {
	state, entries, file := atomicContractFixture(t)
	baseline, err := scanAtomicFile(file)
	if err != nil {
		t.Fatalf("baseline scan failed: %v", err)
	}
	if !reflect.DeepEqual(baseline.state, state) {
		t.Fatalf("baseline state = %+v, want %+v", baseline.state, state)
	}
	if !reflect.DeepEqual(baseline.entries, entries) {
		t.Fatalf("baseline entries = %+v, want %+v", baseline.entries, entries)
	}

	config := encodeConfigurationBytes(t, state.SnapshotConfiguration)

	// Нулевой хвост после вложенной gob-конфигурации принимается действующим
	// декодером: второй Decode возвращает io.EOF на нулевом сообщении. Это
	// документированное поведение; усиление проверки хвоста вне вехи.
	positive := []struct {
		name string
		tail []byte
	}{
		{name: "zero-tail-00", tail: []byte{0x00}},
		{name: "zero-tail-00-00", tail: []byte{0x00, 0x00}},
	}
	for _, tc := range positive {
		t.Run(tc.name, func(t *testing.T) {
			packet := atomicPacketWithConfiguration(t, atomicBase, state, entries, append(bytes.Clone(config), tc.tail...))
			if _, _, _, _, err := readAtomicPacket(packet); err != nil {
				t.Fatalf("external packet is invalid: %v", err)
			}
			got, err := scanAtomicFile(append(encodeAtomicHeader(), packet...))
			if err != nil {
				t.Fatalf("scan failed: %v", err)
			}
			if !reflect.DeepEqual(got.state, baseline.state) {
				t.Fatalf("state = %+v, want %+v", got.state, baseline.state)
			}
			if !reflect.DeepEqual(got.entries, baseline.entries) {
				t.Fatalf("entries = %+v, want %+v", got.entries, baseline.entries)
			}
		})
	}

	// Отказные случаи по матрице ожиданий для вложенной gob-конфигурации.
	emptyState := contract.PersistentState{
		CurrentTerm:         1,
		VotedFor:            -1,
		LastSnapshotIndex:   -1,
		LastSnapshotTerm:    -1,
		SnapshotConfigIndex: -1,
	}
	negative := []struct {
		name    string
		state   contract.PersistentState
		entries []encodedLogEntry
		config  []byte
	}{
		{
			name:    "R-garbage",
			state:   state,
			entries: entries,
			config:  []byte{0xde, 0xad},
		},
		{
			name:    "R-gob-tail",
			state:   state,
			entries: entries,
			config:  append(bytes.Clone(config), 0x01),
		},
		{
			name:    "R-two-gob-msg",
			state:   state,
			entries: entries,
			config:  append(bytes.Clone(config), config...),
		},
		{
			name:    "emptyID-nonempty-config",
			state:   emptyState,
			entries: nil,
			config:  []byte{0x01},
		},
		{
			name:    "nonemptyID-zero-config",
			state:   state,
			entries: entries,
			config:  nil,
		},
	}
	for _, tc := range negative {
		t.Run(tc.name, func(t *testing.T) {
			packet := atomicPacketWithConfiguration(t, atomicBase, tc.state, tc.entries, tc.config)
			if _, _, _, _, err := readAtomicPacket(packet); err != nil {
				t.Fatalf("external packet is invalid: %v", err)
			}
			_, err := scanAtomicFile(append(encodeAtomicHeader(), packet...))
			if err == nil {
				t.Fatal("corrupt configuration accepted")
			}
			if !errors.Is(err, errLogCorrupt) {
				t.Fatalf("error %v is not corruption", err)
			}
		})
	}
}
