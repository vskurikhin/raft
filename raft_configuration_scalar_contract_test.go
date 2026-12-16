package raft

import (
	"bytes"
	"encoding/gob"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestConfigurationEncodingValidationContract(t *testing.T) {
	valid := Configuration{ConfigServers: []ConfigServer{
		{ID: 1, Address: "node-1", Suffrage: Voter},
		{ID: 2, Address: "node-2", Suffrage: Nonvoter},
	}}
	if err := checkConfiguration(valid); err != nil {
		t.Fatalf("valid configuration rejected: %v", err)
	}
	// Неизвестное значение suffrage не является отказным случаем при
	// наличии хотя бы одного избирателя.
	unknownSuffrage := Configuration{ConfigServers: []ConfigServer{
		{ID: 1, Address: "node-1", Suffrage: Voter},
		{ID: 2, Address: "node-2", Suffrage: ServerSuffrage(3)},
	}}
	if err := checkConfiguration(unknownSuffrage); err != nil {
		t.Fatalf("configuration with unknown suffrage and a voter rejected: %v", err)
	}

	// Защитные отрицательные входы нарушают инвариант допустимого состава:
	// непустой список, уникальные ID и адреса, наличие избирателя. Это не
	// конфигурации работающего кластера.
	invalid := []struct {
		name string
		cfg  Configuration
	}{
		{name: "empty", cfg: Configuration{}},
		{name: "dup-id", cfg: Configuration{ConfigServers: []ConfigServer{
			{ID: 1, Address: "a", Suffrage: Voter},
			{ID: 1, Address: "b", Suffrage: Voter},
		}}},
		{name: "dup-addr", cfg: Configuration{ConfigServers: []ConfigServer{
			{ID: 1, Address: "a", Suffrage: Voter},
			{ID: 2, Address: "a", Suffrage: Voter},
		}}},
		{name: "no-voter", cfg: Configuration{ConfigServers: []ConfigServer{
			{ID: 1, Address: "a", Suffrage: Nonvoter},
			{ID: 2, Address: "b", Suffrage: Nonvoter},
		}}},
		{name: "empty-addr", cfg: Configuration{ConfigServers: []ConfigServer{
			{ID: 1, Address: "", Suffrage: Voter},
		}}},
	}
	for _, tc := range invalid {
		if err := checkConfiguration(tc.cfg); err == nil {
			t.Fatalf("%s: configuration accepted", tc.name)
		}
	}

	oneAHex := strings.ReplaceAll(
		"00 43 46 43 31 00 00 00 00 00 00 00 01 00 00 00 00 00 00 00 01 "+
			"00 00 00 00 00 00 00 01 00 00 00 00 00 00 00 01 61",
		" ", "")
	oneA, err := hex.DecodeString(oneAHex)
	if err != nil {
		t.Fatal(err)
	}
	invalidInputs := []struct {
		name string
		data []byte
	}{
		{name: "nil", data: nil},
		{name: "empty", data: []byte{}},
		{name: "non-gob", data: []byte{0xde, 0xad, 0xbe, 0xef}},
		{name: "one-a", data: oneA},
	}
	for _, tc := range invalidInputs {
		if _, err := DecodeConfiguration(tc.data); err == nil {
			t.Fatalf("%s: DecodeConfiguration accepted input", tc.name)
		}
	}

	// Структурная сериализация пустой конфигурации отличается от её
	// семантического допуска в кластер: checkConfiguration такой состав
	// отвергает, а круговой проход сохраняет nil-срез.
	for _, cfg := range []Configuration{{}, {ConfigServers: []ConfigServer{}}} {
		data, err := EncodeConfiguration(cfg)
		if err != nil {
			t.Fatalf("EncodeConfiguration(%#v): %v", cfg, err)
		}
		decoded, err := DecodeConfiguration(data)
		if err != nil {
			t.Fatalf("DecodeConfiguration(%#v): %v", cfg, err)
		}
		if decoded.ConfigServers != nil {
			t.Fatalf("DecodeConfiguration(%#v).ConfigServers = %#v, want nil", cfg, decoded.ConfigServers)
		}
	}

	for _, count := range []int{3, 25, 1000} {
		t.Run(fmt.Sprintf("servers-%d", count), func(t *testing.T) {
			cfg := Configuration{ConfigServers: make([]ConfigServer, count)}
			ids := make(map[ServerID]bool, count)
			addresses := make(map[ServerAddress]bool, count)
			voters := 0
			for i := range count {
				suffrage := Voter
				if i%2 == 1 {
					suffrage = Nonvoter
				}
				server := ConfigServer{
					ID:       ServerID(i + 1),
					Address:  ServerAddress(fmt.Sprintf("node-%d", i+1)),
					Suffrage: suffrage,
				}
				cfg.ConfigServers[i] = server
				ids[server.ID] = true
				addresses[server.Address] = true
				if server.Suffrage == Voter {
					voters++
				}
			}
			if len(ids) != count || len(addresses) != count || voters == 0 {
				t.Fatalf("generated composition is not valid: ids=%d addresses=%d voters=%d",
					len(ids), len(addresses), voters)
			}
			data, err := EncodeConfiguration(cfg)
			if err != nil {
				t.Fatalf("EncodeConfiguration failed: %v", err)
			}
			if len(data) == 0 {
				t.Fatal("EncodeConfiguration returned empty bytes")
			}
			decoded, err := DecodeConfiguration(data)
			if err != nil {
				t.Fatalf("DecodeConfiguration failed: %v", err)
			}
			if len(decoded.ConfigServers) != count {
				t.Fatalf("decoded servers = %d, want %d", len(decoded.ConfigServers), count)
			}
			for i, want := range cfg.ConfigServers {
				if got := decoded.ConfigServers[i]; got != want {
					t.Fatalf("server %d = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}

func TestScalarEncodingBoundaryContract(t *testing.T) {
	values := []int{
		math.MinInt64, math.MinInt32 - 1, math.MinInt32, -129, -128, -65, -64, -1,
		0, 1, 63, 64, 127, 128, 255, 256, math.MaxInt32, math.MaxInt32 + 1, math.MaxInt64,
	}
	if len(values) != 19 {
		t.Fatalf("boundary table has %d values, want 19", len(values))
	}
	// Значения подаются напрямую в кодировщик элемента кэша под cm.mu:
	// отрицательные величины проверяют представление int, а не отрицательный
	// currentTerm работающего CM; поля cmState не подменяются. Владение cm.mu
	// не передаётся: захват и снятие выполняет encodeScalarEntryForTest.
	for _, value := range values {
		cm := newScalarCacheCM(1, -1, -1, -1)
		if cacheSnapshotOf(cm).currentTerm.valid {
			t.Fatalf("value %d: fresh cache is already valid", value)
		}
		var wantBuf bytes.Buffer
		if err := gob.NewEncoder(&wantBuf).Encode(value); err != nil {
			t.Fatalf("encode gob(%d): %v", value, err)
		}
		want := wantBuf.Bytes()

		miss := encodeScalarEntryForTest(cm, value)
		missCopy := bytes.Clone(miss.encoded)
		if !miss.valid || miss.value != value {
			t.Fatalf("value %d: miss entry = %+v, want valid value %d", value, miss, value)
		}
		if !bytes.Equal(miss.encoded, want) {
			t.Fatalf("value %d: miss bytes = %x, want %x", value, miss.encoded, want)
		}

		hit := encodeScalarEntryForTest(cm, value)
		if !hit.valid || hit.value != value {
			t.Fatalf("value %d: hit entry = %+v, want valid value %d", value, hit, value)
		}
		if !bytes.Equal(hit.encoded, want) || !bytes.Equal(hit.encoded, missCopy) {
			t.Fatalf("value %d: hit bytes = %x, miss copy = %x, want %x", value, hit.encoded, missCopy, want)
		}
		if !bytes.Equal(miss.encoded, missCopy) {
			t.Fatalf("value %d: hit changed miss bytes: %x != %x", value, miss.encoded, missCopy)
		}
		if len(miss.encoded) == 0 || len(hit.encoded) == 0 {
			t.Fatalf("value %d: empty encoded bytes", value)
		}
		if &miss.encoded[0] != &hit.encoded[0] {
			t.Fatalf("value %d: cache hit replaced encoded array", value)
		}
		if cm.cmState.currentTerm != 1 || cm.cmState.votedFor != -1 ||
			cm.cmState.lastSnapshotIndex != -1 || cm.cmState.lastSnapshotTerm != -1 {
			t.Fatalf("value %d: cmState changed: currentTerm=%d votedFor=%d lastSnapshotIndex=%d lastSnapshotTerm=%d",
				value, cm.cmState.currentTerm, cm.cmState.votedFor,
				cm.cmState.lastSnapshotIndex, cm.cmState.lastSnapshotTerm)
		}
	}
}
