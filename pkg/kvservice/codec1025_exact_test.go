package kvservice

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"
)

func TestCodec1025Exact(t *testing.T) {
	var rows []codecExactRecord
	for _, s := range []struct {
		name string
		k, v int
	}{{"p100000-k16v16", 16, 16}, {"p100000-k32v1024", 32, 1024}} {
		pairs := kvPairs(100000, s.k, s.v)
		keys := slices.Sorted(maps.Keys(pairs))
		for _, order := range []string{"asc", "desc"} {
			ds := NewDataStore()
			for i := range keys {
				k := keys[i]
				if order == "desc" {
					k = keys[len(keys)-1-i]
				}
				ds.Put(k, pairs[k])
			}
			for _, v := range []string{"base", "cand"} {
				var data []byte
				var err error
				if v == "base" {
					data, err = ds.Snapshot()
				} else {
					data, err = ds.snapshot1025()
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, op := range []string{"encode", "decode"} {
					codecExactAdd(t, &rows, "Kmicro-"+s.name+"-"+order+"-"+op, v, pairs, data)
				}
			}
		}
	}
	codecExactWrite(t, rows)
}

type codecExactRecord struct {
	Case       string `json:"case"`
	Variant    string `json:"variant"`
	InputSHA   string `json:"input_sha256"`
	EncodedSHA string `json:"encoded_sha256"`
	Bytes      int    `json:"bytes"`
}

func codecExactAdd(t *testing.T, rows *[]codecExactRecord, name, variant string, input any, data []byte) {
	t.Helper()
	source, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	*rows = append(*rows, codecExactRecord{Case: "T1025-" + name, Variant: variant,
		InputSHA: fmt.Sprintf("%x", sha256.Sum256(source)), EncodedSHA: fmt.Sprintf("%x", sha256.Sum256(data)), Bytes: len(data)})
}

func codecExactWrite(t *testing.T, rows []codecExactRecord) {
	t.Helper()
	if out := os.Getenv("CODEC1025_EXACT_OUT"); out != "" {
		data, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(out, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range rows {
		if row.Bytes <= 0 {
			t.Fatalf("empty encoding: %s", row.Case)
		}
	}
}
