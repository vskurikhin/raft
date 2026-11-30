package kvservice

import (
	"maps"
	"slices"
	"testing"
)

// BenchmarkCodec1025 — micro-строки K: base — DataStore.Snapshot/Restore,
// cand — копии с KVS1; порядок вставки влияет только на построение map.
// REV-034: приспособление строится внутри выбранного leaf до reset timer,
// родитель не готовит все 7 размеров × 2 порядка заранее (SA-1240).
func BenchmarkCodec1025(b *testing.B) {
	sizes := []struct {
		name                    string
		pairs, keyLen, valueLen int
	}{
		{"p0", 0, 0, 0}, {"p1-k16v16", 1, 16, 16}, {"p1-k32v1024", 1, 32, 1024},
		{"p1000-k16v16", 1000, 16, 16}, {"p1000-k32v1024", 1000, 32, 1024},
		{"p100000-k16v16", 100000, 16, 16}, {"p100000-k32v1024", 100000, 32, 1024},
	}
	for _, size := range sizes {
		for _, order := range []string{"asc", "desc"} {
			prefix := "Kmicro-" + size.name + "-" + order
			for _, op := range []string{"encode", "decode"} {
				for _, variant := range []string{"base", "cand"} {
					b.Run(prefix+"-"+op+"/"+variant, func(b *testing.B) {
						// REV-034: только выбранный leaf строит входы
						// (kvPairs/keys/datastore) до reset timer; родитель
						// не готовит данные всех размеров.
						pairs := kvPairs(size.pairs, size.keyLen, size.valueLen)
						keys := slices.Sorted(maps.Keys(pairs))
						ds := NewDataStore()
						for i := range keys {
							k := keys[i]
							if order == "desc" {
								k = keys[len(keys)-1-i]
							}
							ds.Put(k, pairs[k])
						}
						b.ResetTimer()
						if op == "encode" {
							f := ds.Snapshot
							if variant == "cand" {
								f = ds.snapshot1025
							}
							kvBenchEncode(b, f)
							return
						}
						var data []byte
						var restore func(*DataStore) error
						if variant == "base" {
							var err error
							if data, err = ds.Snapshot(); err != nil {
								b.Fatal(err)
							}
							restore = func(t *DataStore) error { return t.Restore(data) }
						} else {
							var err error
							if data, err = ds.snapshot1025(); err != nil {
								b.Fatal(err)
							}
							restore = func(t *DataStore) error { return t.restore1025(data) }
						}
						kvBenchDecode(b, len(data), restore)
					})
				}
			}
		}
	}
}

func kvBenchEncode(b *testing.B, f func() ([]byte, error)) {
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

func kvBenchDecode(b *testing.B, n int, f func(*DataStore) error) {
	b.ReportAllocs()
	target := NewDataStore()
	for b.Loop() {
		if err := f(target); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(n), "bytes/in")
}
