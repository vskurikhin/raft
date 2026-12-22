package raft

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"time"

	"github.com/vskurikhin/raft/internal/tracelog"
)

// _traceCM задаёт порог детализации трассировки для всех узлов
// процесса. Разрешены уровни ниже порога. По умолчанию порог равен
// нулю. Задать его можно один раз через SetTrace до создания первого
// ConsensusModule.
var _traceCM = 0

// traceQueueCapacity ограничивает число сообщений в очереди
// трассировки. Общий размер сообщений в байтах не ограничен этим
// параметром.
const traceQueueCapacity = 4096

// _traceWriter обслуживает общую очередь трассировки всех узлов
// процесса. SetTrace создаёт его при положительном пороге детализации.
// При выключенной трассировке значение равно nil.
var _traceWriter *tracelog.Writer

// traceEnabled сообщает, разрешена ли трассировка для указанного
// уровня детализации.
func traceEnabled(level int) bool { return level < _traceCM }

// Уровни сообщений трассировки консенсус-модуля (порог _traceCM:
// сообщение уровня l печатается, если l < _traceCM). Уровни — ступени
// подробности: увеличение порога добавляет новый слой сообщений,
// не отключая предыдущие. Значения и состав ступеней — операционный
// контракт вывода, они не меняются.
const (
	// _traceLevelKeyEvents — ключевые события: смена роли и терма,
	// отправка и приём RequestVote, TimeoutNow, отказы отправки
	// и создания снимка. Печатаются при пороге от 1.
	_traceLevelKeyEvents = 0

	// _traceLevelLoops — течение циклов выборов и лидера: таймер
	// выборов, входы и выходы из циклов, шаг вниз лидера.
	// Печатаются при пороге от 2.
	_traceLevelLoops = 1

	// _traceLevelProgress — результативные события: победа
	// в выборах, продвижение индекса фиксации, длительность
	// сохранения. Печатаются при пороге от 3.
	_traceLevelProgress = 2

	// _traceLevelPreVote — предварительное голосование: отправка
	// и отказы RequestPreVote, истечения лимитов времени, причины
	// отказов в голосах; детали отправки снимка ведомому. Печатаются
	// при пороге от 5.
	_traceLevelPreVote = 4

	// _traceLevelReplication — репликация: обработка RPC (handleRPC,
	// AppendEntries и ответы), отправка AppendEntries, пульс.
	// Печатаются при пороге от 9.
	_traceLevelReplication = 8

	// _traceLevelLogDump — полный дамп журнала после изменения.
	// Печатается при пороге от 17.
	_traceLevelLogDump = 16
)

// _traceConfigured — сторожевой флаг строгого set-once: единственная
// успешная конфигурация трассировки на процесс уже выполнена.
// Устанавливается только успешным вызовом SetTrace
// (вызов, завершившийся ошибкой I/O, окно не расходует).
var _traceConfigured atomic.Bool

// _traceCMCreated — сторожевой флаг: в процессе уже создавался
// ConsensusModule. Устанавливается конструктором.
var _traceCMCreated atomic.Bool

// TraceConfig — параметры трассировки консенсус-модуля, передаваемые
// SetTrace. Тип является простым носителем значений: у него нет методов
// и он не подразумевает расширения поведением.
type TraceConfig struct {
	// Level — порог детализации: сообщение уровня l печатается, если
	// l < Level. Level == 0 означает, что трассировка выключена;
	// нулевое значение НЕ трактуется как «уровень по умолчанию 1».
	Level int

	// LogFile — путь к файлу журнала трассировки. Файл открывается в
	// режиме добавления и создаётся при необходимости. Пустая строка
	// означает вывод в поток ошибок (os.Stderr), захваченный в момент
	// вызова SetTrace; перенастройка log.SetOutput на трассировку
	// консенсус-модуля больше не влияет.
	LogFile string
}

// SetTrace задаёт порог детализации cfg.Level и место вывода
// трассировки для всех узлов процесса. При пустом cfg.LogFile
// используется текущее значение os.Stderr. Иначе SetTrace открывает
// файл для добавления записей и при необходимости создаёт его, даже
// если трассировка выключена.
//
// При cfg.Level > 0 функция запускает горутину записи до возврата. При
// cfg.Level <= 0 трассировка выключена.
//
// Настройка допускается один раз до создания первого ConsensusModule.
// После успешной настройки или создания первого узла SetTrace
// возвращает ошибку. Ошибка открытия файла сохраняет прежние настройки
// и позволяет повторить попытку. FlushTrace и ShutdownTrace не меняют
// порог и место вывода.
func SetTrace(cfg TraceConfig) error {
	if _traceConfigured.Load() || _traceCMCreated.Load() {
		return errors.New(
			"raft: trace configuration must be set exactly once, " +
				"before the first ConsensusModule is created; repeated " +
				"calls are forbidden",
		)
	}
	if cfg.LogFile == "" {
		if cfg.Level > 0 {
			_traceWriter = tracelog.New(os.Stderr, traceQueueCapacity, time.Now)
		}
		_traceCM = cfg.Level
		_traceConfigured.Store(true)
		return nil
	}
	// Порог и писатель подключаются только после успешного открытия
	// файла: вызов, завершившийся ошибкой I/O, окно конфигурации не
	// расходует и обязан оставить состояние трассировки прежним.
	f, err := os.OpenFile(cfg.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if cfg.Level <= 0 {
		// Трассировка выключена: писатель не создаётся, дескриптор
		// вывода не нужен. Файл остаётся созданным, как и раньше.
		_ = f.Close()
		_traceCM = cfg.Level
		_traceConfigured.Store(true)
		return nil
	}
	_traceWriter = tracelog.New(f, traceQueueCapacity, time.Now)
	_traceCM = cfg.Level
	_traceConfigured.Store(true)
	return nil
}

// FlushTrace ждёт записи сообщений трассировки, принятых до вызова, и
// возвращает первую накопленную ошибку записи. Сообщения после маркера
// в очереди не продлевают ожидание. При выключенной трассировке
// функция возвращает nil.
//
// Контекст ctx должен быть отличен от nil. Его отмена прерывает
// ожидание, но оставляет установленный маркер в очереди. Нельзя
// вызывать FlushTrace при удержании cm.mu, из функций трассировки,
// получения времени или записи сообщений.
func FlushTrace(ctx context.Context) error {
	w := _traceWriter
	if w == nil {
		return nil
	}
	return w.Flush(ctx)
}

// ShutdownTrace останавливает горутину записи трассировки, ждёт записи
// ранее принятых сообщений и возвращает первую накопленную ошибку
// записи. Файл остаётся открытым для последующей синхронной записи.
// Повторные вызовы ждут завершения той же остановки. При выключенной
// трассировке функция возвращает nil.
//
// При аварийном завершении процесса сохранность последних сообщений не
// гарантируется.
func ShutdownTrace(ctx context.Context) error {
	w := _traceWriter
	if w == nil {
		return nil
	}
	return w.Shutdown(ctx)
}
