package raft

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"
)

func TestCodec1025Exact(t *testing.T) {
	var rows []codecExactRecord
	for _, q := range []string{"Q3", "Q25", "Q1000"} {
		cfg := c1025Anchor(q)
		for _, v := range []string{"base", "cand"} {
			data, err := EncodeConfiguration(cfg)
			if v == "cand" {
				data, err = cfc1Encode(cfg)
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range []string{"encode", "decode"} {
				codecExactAdd(t, &rows, "Cmicro-"+q+"-"+op, v, cfg, data)
			}
		}
	}
	for _, x := range []int{-1, math.MaxInt64} {
		name := fmt.Sprint(x)
		if x == -1 {
			name = "m1"
		}
		for _, v := range []string{"base", "cand"} {
			var entry scalarCacheEntry
			data := encodeScalarLocked(&entry, x)
			if v == "cand" {
				data = gsi1Encode(x)
			}
			for _, op := range []string{"encode", "decode"} {
				codecExactAdd(t, &rows, "Smicro-"+name+"-"+op, v, x, data)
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
