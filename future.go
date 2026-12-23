package raft

import (
	"errors"
	"sync"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

var (
	ErrNotLeader                    = errors.New("raft: not leader")
	ErrLeadershipLost               = errors.New("raft: leadership lost while committing")
	ErrUnsupportedProtocol          = errors.New("raft: unsupported protocol version")
	ErrLeadershipTransferInProgress = errors.New("raft: leadership transfer in progress")

	// ErrTooManyUncommittedEntries означает, что при добавлении записей
	// число незафиксированных записей превысило бы _maxUncommittedEntries.
	ErrTooManyUncommittedEntries = errors.New("raft: too many uncommitted log entries")

	// ErrNothingNewToSnapshot означает, что машина состояний ещё не применила
	// ни одной записи или её индекс не превышает индекс последнего снимка.
	ErrNothingNewToSnapshot = errors.New("raft: nothing new to snapshot")

	// ErrBatchFSMResponseMismatch означает, что число ответов ApplyBatch
	// не совпало с числом переданных записей. Клиент получает ошибку через
	// ApplyFuture.Error, а горутина runFSM продолжает работу.
	ErrBatchFSMResponseMismatch = errors.New("raft: ApplyBatch response count mismatch")
)

// Future представляет асинхронную операцию Raft.
type Future interface {
	Error() error
	// ErrorCh возвращает канал, по которому приходит ошибка выполнения.
	// Позволяет использовать select для ожидания без создания горутины.
	ErrorCh() <-chan error
}

// IndexFuture позволяет узнать индекс записи в журнале.
type IndexFuture interface {
	Future
	Index() int
}

// ApplyFuture позволяет получить результат применения команды к машине состояний.
type ApplyFuture interface {
	IndexFuture
	Response() any
}

// ConfigurationFuture позволяет получить конфигурацию кластера.
type ConfigurationFuture interface {
	IndexFuture
	Configuration() Configuration
}

// SnapshotFuture позволяет дождаться завершения создания снимка.
type SnapshotFuture struct {
	deferError
}

// deferError — базовая реализация Future с каналом завершения.
type deferError struct {
	err        error
	errCh      chan error
	once       sync.Once
	responded  bool
	mu         sync.Mutex
	shutdownCh chan struct{}
}

func (d *deferError) Error() error {
	d.once.Do(func() {
		select {
		case d.err = <-d.errCh:
		case <-d.shutdownCh:
			d.err = contract.ErrRaftShutdown
		}
	})
	return d.err
}

// ErrorCh возвращает канал результата операции для ожидания через select.
// При успешном завершении операции в канал поступает nil.
func (d *deferError) ErrorCh() <-chan error {
	return d.errCh
}

func (d *deferError) init(shutdownCh chan struct{}) {
	d.errCh = make(chan error, 1)
	d.shutdownCh = shutdownCh
}

func (d *deferError) respond(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.errCh == nil || d.responded {
		return
	}
	d.responded = true
	d.mu.Unlock()
	d.errCh <- err
	close(d.errCh)
	d.mu.Lock()
}

// logFuture хранит запись журнала и результат её обработки.
type logFuture struct {
	deferError

	log      LogEntry
	response any
	dispatch time.Time
}

var _ ApplyFuture = (*logFuture)(nil)

func (l *logFuture) Index() int {
	return l.log.Index
}

func (l *logFuture) Response() any {
	return l.response
}

// configurationsFuture хранит результат GetConfiguration.
type configurationsFuture struct {
	deferError

	config Configuration
}

var _ ConfigurationFuture = (*configurationsFuture)(nil)

func (f *configurationsFuture) Index() int {
	return 0
}

func (f *configurationsFuture) Configuration() Configuration {
	return f.config
}

// LeadershipTransferFuture используется для ожидания результата
// передачи лидерства от одного узла другому.
type LeadershipTransferFuture interface {
	Future
}

// leadershipTransferFuture хранит состояние операции передачи лидерства.
type leadershipTransferFuture struct {
	deferError

	targetID ServerID
}

var _ LeadershipTransferFuture = (*leadershipTransferFuture)(nil)

// errorFuture представляет операцию, завершившуюся ошибкой.
type errorFuture struct {
	err error
}

var _ ApplyFuture = errorFuture{}

func (e errorFuture) Error() error { return e.err }
func (e errorFuture) ErrorCh() <-chan error {
	ch := make(chan error, 1)
	ch <- e.err
	close(ch)
	return ch
}
func (e errorFuture) Index() int                   { return 0 }
func (e errorFuture) Response() any                { return nil }
func (e errorFuture) Configuration() Configuration { return Configuration{} }

// reqSnapshotFuture передаёт запрос на создание снимка в runFSM.
type reqSnapshotFuture struct {
	deferError

	index         int
	term          int
	snapshot      FSMSnapshot
	configuration Configuration
	configIndex   int
}

// verifyFuture собирает подтверждения лидерства для ReadIndex.
// Каждый голосующий узел учитывается один раз. Поля подсчёта голосов
// и номер раунда проверки защищены cm.mu.
type verifyFuture struct {
	deferError

	quorumSize int
	votes      int

	// voted — множество peerID, от которых голос уже учтён.
	// Обеспечивает дедупликацию: повторные подтверждения пульса одного
	// узла не накапливаются.
	voted map[int]struct{}

	// epoch — раунд верификации, к которому привязан запрос.
	// Присваивается в leaderLoop при обработке запроса; голос
	// засчитывается только от AE, отправленного с dispatchEpoch >= epoch
	// (AE отправлен не раньше запроса, Raft §8).
	epoch uint64

	// enqueuedAtHeartbeat — значение leaderState.heartbeatTicks в момент
	// постановки запроса в pendingVerify. При успешном завершении сравнивается
	// с текущим значением счётчика тиков пульса: если тик успел сработать
	// (значение больше), запрос «дождался пульса». Поле заполняется и читается
	// только под cm.mu.
	enqueuedAtHeartbeat uint64
}

var _ Future = (*verifyFuture)(nil)

// vote учитывает первое подтверждение от узла peerID.
// При достижении кворума проверка завершается успешно.
// Если leader равен false, проверка завершается с ошибкой ErrNotLeader.
// Требует удержания cm.mu.
func (v *verifyFuture) vote(peerID int, leader bool) {
	if !leader {
		v.respond(ErrNotLeader)
		return
	}
	if _, ok := v.voted[peerID]; ok {
		return
	}
	v.voted[peerID] = struct{}{}
	v.votes++
	if v.votes >= v.quorumSize {
		v.respond(nil)
	}
}
