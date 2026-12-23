package _init

import (
	"log"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/kvservice"
)

var Values config.Values

// configureTraceLogging настраивает трассировку пакетов raft и kvservice.
// Флаг -trace-log-level задаёт общий порог, а -trace-cm-log-file
// и -trace-kv-log-file задают отдельные файлы для каждого пакета.
func configureTraceLogging(values config.Values) error {
	err := raft.SetTrace(raft.TraceConfig{
		Level:   values.TraceLogLevel,
		LogFile: values.TraceCMLogFile,
	})
	if err != nil {
		return err
	}
	return kvservice.SetTrace(kvservice.TraceConfig{
		Level:   values.TraceLogLevel,
		LogFile: values.TraceKVLogFile,
	})
}

//nolint:gochecknoinits
func init() {
	Values = config.ParseFlags()
	if err := configureTraceLogging(Values); err != nil {
		log.Fatal(err)
	}
}
