package store

import (
	"bytes"
	"encoding/gob"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// BenchmarkCodec1025 — micro-строки W и M. W: base и cand — тест-копии
// пакета с gob-R и CFC1-R; M: base — gob meta, cand — SMD1.
func BenchmarkCodec1025(b *testing.B) {
	for _, q := range []string{"Q3", "Q25", "Q1000"} {
		a := c1025Anchors[q]
		cfg := c1025Config(c1025QServers(a.comp, a.n, a.cls))
		cmd := bytes.Repeat([]byte{'v'}, 128)
		base1 := newWALFixture(b, cfg, 1, cmd, contract.LogCommand)
		append64 := newWALFixture(b, cfg, 74, cmd, contract.LogCommand)
		append64.entries = append64.entries[10:]
		shapes := map[string]struct {
			kind byte
			fx   walFixture
		}{
			"Base1": {atomicBase, base1}, "Append64": {atomicAppend, append64}, "State": {atomicState, walFixture{state: base1.state}},
		}
		for shape, sh := range shapes {
			for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
				variant := map[walBuild]string{walBuildGob: "base", walBuildCFC1: "cand"}[build]
				packet, err := encodeAtomicPacket1025(build, sh.kind, sh.fx.state, sh.fx.entries)
				if err != nil {
					b.Fatal(err)
				}
				body := packet[logBatchHeaderSize : len(packet)-logFooterSize]
				count := uint64(len(sh.fx.entries))
				b.Run("Wmicro-"+q+"-"+shape+"-encode/"+variant, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := encodeAtomicPacket1025(build, sh.kind, sh.fx.state, sh.fx.entries); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(packet)), "bytes/out")
				})
				b.Run("Wmicro-"+q+"-"+shape+"-decode/"+variant, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, _, err := decodeAtomicBody1025(build, body, count); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(body)), "bytes/in")
				})
			}
		}
		meta := smd1GoldenMeta()
		meta.Configuration = cfg
		for _, build := range []metaBuild{metaBuildGob, metaBuildSMD1} {
			variant := map[metaBuild]string{metaBuildGob: "base", metaBuildSMD1: "cand"}[build]
			data, err := encodeMeta1025(build, meta)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("Mmicro-"+q+"-encode/"+variant, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := encodeMeta1025(build, meta); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(data)), "bytes/out")
			})
			b.Run("Mmicro-"+q+"-decode/"+variant, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var err error
					if build == metaBuildSMD1 {
						_, err = smd1Decode(data, meta.ID)
					} else {
						var m fileSnapshotMeta
						err = gob.NewDecoder(bytes.NewReader(data)).Decode(&m)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(data)), "bytes/in")
			})
		}
	}
}
