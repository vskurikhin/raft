package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"os"
	"testing"
)

func TestCodec1025Exact(t *testing.T) {
	var rows []codecExactRecord
	for _, q := range []string{"Q3", "Q25", "Q1000"} {
		a := c1025Anchors[q]
		cfg := c1025Config(c1025QServers(a.comp, a.n, a.cls))
		fx := newWALFixture(t, cfg, 1, bytes.Repeat([]byte{'v'}, 128), contract.LogCommand)
		for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
			v := "base"
			if build == walBuildCFC1 {
				v = "cand"
			}
			data, err := encodeAtomicPacket1025(build, atomicState, fx.state, nil)
			if err != nil {
				t.Fatal(err)
			}
			codecExactAdd(t, &rows, "Wmicro-"+q+"-State-encode", v, fx.state, data)
			codecExactAdd(t, &rows, "Wmicro-"+q+"-State-decode", v, fx.state, data[logBatchHeaderSize:len(data)-logFooterSize])
		}
		meta := smd1GoldenMeta()
		meta.Configuration = cfg
		for _, build := range []metaBuild{metaBuildGob, metaBuildSMD1} {
			v := "base"
			if build == metaBuildSMD1 {
				v = "cand"
			}
			data, err := encodeMeta1025(build, meta)
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range []string{"encode", "decode"} {
				codecExactAdd(t, &rows, "Mmicro-"+q+"-"+op, v, meta, data)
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
