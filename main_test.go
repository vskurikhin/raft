package raft

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// Переменные окружения для измерения производительности трассировки.
const (
	// traceBenchEnvFile — имя переменной окружения с путём к файлу трассировки.
	traceBenchEnvFile = "RAFT_TRACE_BENCH_FILE"

	// traceBenchEnvLevel — имя переменной окружения с порогом детализации.
	traceBenchEnvLevel = "RAFT_TRACE_BENCH_LEVEL"

	// traceBenchLevel задаёт порог 3, при котором в трассировку попадают
	// сообщения уровня _traceLevelProgress (2).
	traceBenchLevel = 3
)

// traceBenchConfig читает параметры трассировки из окружения.
// Если обе переменные отсутствуют, трассировка выключена. Для измерений
// требуются непустой путь к файлу и порог traceBenchLevel.
func traceBenchConfig() (TraceConfig, error) {
	file, fileSet := os.LookupEnv(traceBenchEnvFile)
	levelText, levelSet := os.LookupEnv(traceBenchEnvLevel)
	if !fileSet && !levelSet {
		return TraceConfig{}, nil
	}
	if !fileSet || !levelSet {
		return TraceConfig{}, fmt.Errorf(
			"%s and %s must be set together", traceBenchEnvFile, traceBenchEnvLevel)
	}
	if file == "" {
		return TraceConfig{}, fmt.Errorf("%s must not be empty", traceBenchEnvFile)
	}
	level, err := strconv.Atoi(levelText)
	if err != nil {
		return TraceConfig{}, fmt.Errorf("%s must be an integer: %w", traceBenchEnvLevel, err)
	}
	if level != traceBenchLevel {
		return TraceConfig{}, fmt.Errorf(
			"%s must be %d in the measurement mode, got %d",
			traceBenchEnvLevel, traceBenchLevel, level)
	}
	return TraceConfig{Level: level, LogFile: file}, nil
}

// traceShutdownTimeout — предельное время завершения записи трассировки
// при выходе из тестового процесса.
const traceShutdownTimeout = 2 * time.Second

// TestMain настраивает трассировку перед запуском тестов и измерений
// производительности. После прогона вызывает ShutdownTrace.
// При ошибке настройки или остановки процесс завершается с кодом 1.
func TestMain(m *testing.M) {
	cfg, err := traceBenchConfig()
	if err != nil {
		_, _ = os.Stderr.WriteString("raft: trace configuration failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	if err := SetTrace(cfg); err != nil {
		_, _ = os.Stderr.WriteString("raft: trace configuration failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	code := m.Run()
	ctx, cancel := context.WithTimeout(context.Background(), traceShutdownTimeout)
	if err := ShutdownTrace(ctx); err != nil {
		_, _ = os.Stderr.WriteString("raft: trace shutdown failed: " + err.Error() + "\n")
		code = 1
	}
	cancel()
	os.Exit(code)
}
