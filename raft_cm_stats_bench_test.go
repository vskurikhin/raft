package raft

import (
	"io"
	"os"
	"testing"
	"time"
)

// -- Узкие бенчмарки измерителя: путь трёх периодических строк целиком
// -- (снимок, сортировка, форматирование, запись) на одном и том же
// -- приспособлении. Бенчмарки сохранения секундную статистику не вызывают,
// -- поэтому её стоимость измеряется здесь отдельно. Пара Enabled/Disabled
// -- различается только выбором вывода: сбор и сброс латентности выполняются
// -- в обоих режимах, приспособление и приёмник совпадают. --

// statsBenchSink направляет вывод отчёта в os.DevNull и подсчитывает
// вызовы Write и записанные байты.
type statsBenchSink struct {
	file   *os.File
	writes int
	bytes  int
}

// Write учитывает вызов и число байтов, фактически записанных в файл.
func (s *statsBenchSink) Write(p []byte) (int, error) {
	n, err := s.file.Write(p)
	s.writes++
	s.bytes += n
	return n, err
}

// newStatsBenchSink открывает os.DevNull до начала измерений.
func newStatsBenchSink(b *testing.B) *statsBenchSink {
	b.Helper()
	file, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		b.Fatalf("открытие приёмника %s: %v", os.DevNull, err)
	}
	b.Cleanup(func() { _ = file.Close() })
	return &statsBenchSink{file: file}
}

// newStatsBenchCM задаёт режим вывода отчёта и заполняет статистику
// сохранений и периодов, когда в журнале оставались незаписанные изменения.
func newStatsBenchCM(disabled bool) *ConsensusModule {
	cm := newStatsTestCM()
	cm.disableStatsOutput = disabled
	for _, source := range []persistSource{persistSourceApply, persistSourceAEFinish, persistSourceAECommit} {
		cm.persistence.observe(source, true, time.Millisecond, 100, 4096, 1)
		cm.persistence.observe(source, false, 500*time.Microsecond, 0, 0, 0)
	}
	base := time.Now().Add(-time.Second)
	cm.dirty.markAt(dirtyCauseLeaderAppend, 16, base)
	cm.dirty.completeAt(base.Add(100*time.Millisecond), base.Add(300*time.Millisecond))
	cm.dirty.markAt(dirtyCauseFollowerAppend, 4, base)
	cm.dirty.completeAt(base.Add(50*time.Millisecond), base.Add(150*time.Millisecond))
	cm.dirty.markAt(dirtyCauseInitial, 0, base)
	cm.dirty.completeAt(base, base.Add(time.Second))
	return cm
}

// benchStatsPublish измеряет время и выделение памяти на один вызов
// publishStats. В обоих режимах узел собирает статистику под защитой cm.mu
// и сбрасывает накопленные измерения времени. При включённом выводе он
// также проверяет доступность диагностики хранилища, увеличивает номер
// отчёта, сортирует данные и записывает три строки в os.DevNull.
func benchStatsPublish(b *testing.B, disabled bool) {
	cm := newStatsBenchCM(disabled)
	sink := newStatsBenchSink(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cm.publishStats(sink, io.Discard)
	}
	b.StopTimer()
	b.ReportMetric(float64(sink.bytes)/float64(b.N), "bytes/op")
	b.ReportMetric(float64(sink.writes)/float64(b.N), "lines/op")
}

// BenchmarkStatsPublishEnabled измеряет сбор статистики, подготовку
// и запись трёх строк отчёта.
func BenchmarkStatsPublishEnabled(b *testing.B) {
	benchStatsPublish(b, false)
}

// BenchmarkStatsPublishDisabled измеряет сбор статистики и сброс
// накопленных измерений времени при выключенном выводе отчёта.
func BenchmarkStatsPublishDisabled(b *testing.B) {
	benchStatsPublish(b, true)
}
