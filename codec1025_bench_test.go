package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math"
	"testing"
)

// c1025AnchorQ — опоры корпуса Q3/Q25/Q1000.
var c1025AnchorQ = map[string]struct {
	comp string
	n    int
	cls  string
}{
	"Q3": {"V", 3, "D32"}, "Q25": {"N", 25, "D96"}, "Q1000": {"N", 1000, "D240"},
}

func c1025Anchor(name string) Configuration {
	a := c1025AnchorQ[name]
	return c1025Config(c1025QServers(a.comp, a.n, a.cls))
}

// BenchmarkCodec1025 — micro-строки C и S: base — прежний gob, cand — прототип.
// Имя: BenchmarkCodec1025/<case>/<variant>; bytes пишутся метрикой bytes/op-out.
func BenchmarkCodec1025(b *testing.B) {
	for _, q := range []string{"Q3", "Q25", "Q1000"} {
		cfg := c1025Anchor(q)
		oldBytes, err := EncodeConfiguration(cfg)
		if err != nil {
			b.Fatal(err)
		}
		newBytes, err := cfc1Encode(cfg)
		if err != nil {
			b.Fatal(err)
		}
		b.Run("Cmicro-"+q+"-encode/base", func(b *testing.B) {
			c1025BenchBytes(b, func() ([]byte, error) { return EncodeConfiguration(cfg) })
		})
		b.Run("Cmicro-"+q+"-encode/cand", func(b *testing.B) {
			c1025BenchBytes(b, func() ([]byte, error) { return cfc1Encode(cfg) })
		})
		b.Run("Cmicro-"+q+"-decode/base", func(b *testing.B) {
			c1025BenchDecode(b, len(oldBytes), func() error { _, err := DecodeConfiguration(oldBytes); return err })
		})
		b.Run("Cmicro-"+q+"-decode/cand", func(b *testing.B) {
			c1025BenchDecode(b, len(newBytes), func() error { _, err := cfc1Decode(newBytes); return err })
		})
	}
	for _, v := range []int{-1, 0, 1, 63, 64, 127, 128, math.MaxInt32, math.MaxInt64} {
		name := fmt.Sprint(v)
		if v == -1 {
			name = "m1"
		}
		data := gsi1Encode(v)
		b.Run("Smicro-"+name+"-encode/base", func(b *testing.B) {
			c1025BenchBytes(b, func() ([]byte, error) {
				var entry scalarCacheEntry // промах кэша: прежнее кодирование
				return encodeScalarLocked(&entry, v), nil
			})
		})
		b.Run("Smicro-"+name+"-encode/cand", func(b *testing.B) {
			c1025BenchBytes(b, func() ([]byte, error) { return gsi1Encode(v), nil })
		})
		b.Run("Smicro-"+name+"-decode/base", func(b *testing.B) {
			c1025BenchDecode(b, len(data), func() error {
				var out int
				return gob.NewDecoder(bytes.NewBuffer(data)).Decode(&out)
			})
		})
		b.Run("Smicro-"+name+"-decode/cand", func(b *testing.B) {
			c1025BenchDecode(b, len(data), func() error { _, err := gsi1DecodeScalar(data, false); return err })
		})
	}
}

func c1025BenchBytes(b *testing.B, f func() ([]byte, error)) {
	b.ReportAllocs()
	var n int
	for b.Loop() {
		out, err := f()
		if err != nil {
			b.Fatal(err)
		}
		n = len(out)
	}
	b.ReportMetric(float64(n), "bytes/out")
}

func c1025BenchDecode(b *testing.B, n int, f func() error) {
	b.ReportAllocs()
	for b.Loop() {
		if err := f(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(n), "bytes/in")
}
