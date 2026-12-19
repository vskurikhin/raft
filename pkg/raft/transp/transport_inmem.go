package transp

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// InmemTransport передаёт RPC между узлами в одном процессе через
// небуферизированный канал получателя. В тестах это позволяет обойтись
// без TCP и кодирования запросов.
//
// Мьютекс защищает список соседей и сохранённый обработчик пульса.
// Если транспорт закрыт, при отправке RPC он возвращает
// contract.ErrRaftShutdown.
type InmemTransport struct {
	consumerCh chan contract.RPC
	localAddr  contract.ServerAddress
	mu         sync.Mutex
	peers      map[contract.ServerID]*InmemTransport
	heartbeat  func(contract.RPC)
	shutdownCh chan struct{}
	timeout    time.Duration
}

var _ contract.Transport = (*InmemTransport)(nil)

// InmemTransportTimeout задаёт лимит времени по умолчанию отдельно
// для отправки запроса и для ожидания ответа. Тесты корневого пакета
// используют ту же константу для расчёта времени ожидания.
const InmemTransportTimeout = 500 * time.Millisecond

// NewInmemTransport создаёт транспорт с локальным адресом addr.
// На отправку запроса и ожидание ответа отводится по 500 мс.
func NewInmemTransport(addr contract.ServerAddress) *InmemTransport {
	return &InmemTransport{
		consumerCh: make(chan contract.RPC),
		localAddr:  addr,
		peers:      make(map[contract.ServerID]*InmemTransport),
		shutdownCh: make(chan struct{}),
		timeout:    InmemTransportTimeout,
	}
}

// Consumer возвращает небуферизированный канал входящих RPC.
func (t *InmemTransport) Consumer() <-chan contract.RPC {
	return t.consumerCh
}

// LocalAddr возвращает локальный адрес транспорта.
func (t *InmemTransport) LocalAddr() contract.ServerAddress {
	return t.localAddr
}

// AppendEntries отправляет узлу peerID копию запроса, включая записи
// журнала и их данные. Для передачи запроса и ожидания ответа действуют
// отдельные лимиты времени. При истечении любого из них метод возвращает
// contract.ErrEnqueueTimeout.
//
// Если сосед не подключён, метод возвращает contract.ErrNotReachable,
// при остановке одного из транспортов — contract.ErrRaftShutdown.
// Ошибку обработчика метод возвращает без изменений. Если ответ имеет
// неожиданный тип, метод возвращает ошибку с указанием этого типа.
//
//nolint:gocritic
func (t *InmemTransport) AppendEntries(
	peerID contract.ServerID, args contract.AppendEntriesArgs,
) (contract.AppendEntriesReply, error) {
	var zero contract.AppendEntriesReply
	select {
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	default:
	}
	peer, err := t.getPeer(peerID)
	if err != nil {
		return zero, err
	}
	respCh := make(chan contract.RPCResponse, 1)
	// Получатель не делит изменяемый граф отправителя: записи и байты
	// Data копируются на границе отправки, различие nil/пустой срез
	// сохраняется. Контракт владения одинаков с TCP-транспортом.
	sent := copyAppendEntriesArgs(&args)
	select {
	case peer.consumerCh <- contract.RPC{Command: sent, RespChan: respCh}:
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		// Таймаут защищает от вечной блокировки при остановленном получателе.
		return zero, contract.ErrEnqueueTimeout
	}
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			return zero, resp.Error
		}
		reply, ok := resp.Reply.(*contract.AppendEntriesReply)
		if !ok {
			return zero, fmt.Errorf("raft: unexpected reply type %T", resp.Reply)
		}
		return *reply, nil
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
}

// RequestVote запрашивает голос узла peerID. Лимиты времени и порядок
// обработки ошибок такие же, как у AppendEntries.
func (t *InmemTransport) RequestVote(
	peerID contract.ServerID, args contract.RequestVoteArgs,
) (contract.RequestVoteReply, error) {
	var zero contract.RequestVoteReply
	select {
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	default:
	}
	peer, err := t.getPeer(peerID)
	if err != nil {
		return zero, err
	}
	respCh := make(chan contract.RPCResponse, 1)
	select {
	case peer.consumerCh <- contract.RPC{Command: &args, RespChan: respCh}:
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		// Таймаут защищает от вечной блокировки при остановленном получателе.
		return zero, contract.ErrEnqueueTimeout
	}
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			return zero, resp.Error
		}
		reply, ok := resp.Reply.(*contract.RequestVoteReply)
		if !ok {
			return zero, fmt.Errorf("raft: unexpected reply type %T", resp.Reply)
		}
		return *reply, nil
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
}

// RequestPreVote отправляет узлу peerID запрос предварительного голосования.
// Лимиты времени и порядок обработки ошибок такие же, как у RequestVote.
func (t *InmemTransport) RequestPreVote(
	peerID contract.ServerID, args contract.RequestPreVoteArgs,
) (contract.RequestPreVoteReply, error) {
	var zero contract.RequestPreVoteReply
	select {
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	default:
	}
	peer, err := t.getPeer(peerID)
	if err != nil {
		return zero, err
	}
	respCh := make(chan contract.RPCResponse, 1)
	select {
	case peer.consumerCh <- contract.RPC{Command: &args, RespChan: respCh}:
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		// Ограничение блокировки отправителя:
		// при остановленном получателе с ещё открытым транспортом
		// enqueue не должен блокироваться навсегда — join в Stop()
		// обязан оставаться конечным.
		return zero, contract.ErrEnqueueTimeout
	}
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			return zero, resp.Error
		}
		reply, ok := resp.Reply.(*contract.RequestPreVoteReply)
		if !ok {
			return zero, fmt.Errorf("raft: unexpected reply type %T", resp.Reply)
		}
		return *reply, nil
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
}

// TimeoutNow передаёт запрос TimeoutNowRequest в канал узла peerID.
// Для отправки и ожидания ответа действуют отдельные лимиты времени.
func (t *InmemTransport) TimeoutNow(
	peerID contract.ServerID, args contract.TimeoutNowRequest,
) (contract.TimeoutNowResponse, error) {
	var zero contract.TimeoutNowResponse
	select {
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	default:
	}
	peer, err := t.getPeer(peerID)
	if err != nil {
		return zero, err
	}
	respCh := make(chan contract.RPCResponse, 1)
	select {
	case peer.consumerCh <- contract.RPC{Command: &args, RespChan: respCh}:
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		// Ограничение блокировки отправителя:
		// при остановленном получателе с ещё открытым транспортом
		// enqueue не должен блокироваться навсегда — join в Stop()
		// обязан оставаться конечным.
		return zero, contract.ErrEnqueueTimeout
	}
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			return zero, resp.Error
		}
		reply, ok := resp.Reply.(*contract.TimeoutNowResponse)
		if !ok {
			return zero, fmt.Errorf("raft: unexpected reply type %T", resp.Reply)
		}
		return *reply, nil
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
}

// InstallSnapshot передаёт узлу peerID запрос на установку снимка.
// Получатель читает данные из переданного источника data через RPC.Reader.
// Лимиты времени на отправку запроса и ожидание ответа действуют отдельно.
//
//nolint:gocritic
func (t *InmemTransport) InstallSnapshot(
	peerID contract.ServerID, req contract.InstallSnapshotRequest, data io.Reader,
) (contract.InstallSnapshotResponse, error) {
	var zero contract.InstallSnapshotResponse
	select {
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	default:
	}
	peer, err := t.getPeer(peerID)
	if err != nil {
		return zero, err
	}
	respCh := make(chan contract.RPCResponse, 1)
	select {
	case peer.consumerCh <- contract.RPC{Command: &req, Reader: data, RespChan: respCh}:
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			return zero, resp.Error
		}
		reply, ok := resp.Reply.(*contract.InstallSnapshotResponse)
		if !ok {
			return zero, fmt.Errorf("raft: unexpected reply type %T", resp.Reply)
		}
		return *reply, nil
	case <-peer.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-t.shutdownCh:
		return zero, contract.ErrRaftShutdown
	case <-time.After(t.timeout):
		return zero, contract.ErrEnqueueTimeout
	}
}

// AppendEntriesPipeline не реализован.
func (t *InmemTransport) AppendEntriesPipeline(_ contract.ServerID) (contract.AppendPipeline, error) {
	return nil, contract.ErrNotImplemented
}

// SetHeartbeatHandler сохраняет обработчик пульса. InmemTransport
// передаёт пульс через Consumer наравне с другими запросами AppendEntries,
// не вызывая сохранённый обработчик.
func (t *InmemTransport) SetHeartbeatHandler(h func(contract.RPC)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.heartbeat = h
}

// DisconnectAll удаляет всех соседей, разрывая логические соединения.
func (t *InmemTransport) DisconnectAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers = make(map[contract.ServerID]*InmemTransport)
}

// Connect связывает идентификатор соседа peerID с его транспортом.
// Для отправки запросов в обратном направлении соседу нужен свой вызов Connect.
func (t *InmemTransport) Connect(peerID contract.ServerID, transport *InmemTransport) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[peerID] = transport
}

// Disconnect удаляет соседа peerID из списка получателей этого транспорта.
func (t *InmemTransport) Disconnect(peerID contract.ServerID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.peers, peerID)
}

// IsDisconnected сообщает, отсутствует ли сосед peerID в списке получателей.
func (t *InmemTransport) IsDisconnected(peerID contract.ServerID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.peers[peerID]; !ok {
		return true
	}
	return false
}

// Close закрывает shutdownCh и очищает список соседей. Канал Consumer
// остаётся открытым. До очистки списка Close принимает и отбрасывает
// запросы, которые можно получить без ожидания. Модуль Raft прекращает
// чтение по собственному сигналу остановки.
//
// Повторный вызов Close безопасен после завершения предыдущего.
// При одновременных вызовах возможна попытка закрыть shutdownCh дважды.
func (t *InmemTransport) Close() {
	select {
	case <-t.shutdownCh:
	default:
		close(t.shutdownCh)
	}
	// Дренируем consumerCh: после закрытия shutdownCh отправители
	// не будут слать новые запросы, остаётся только обработать уже
	// отправленные, чтобы они не заблокировали отправителя навсегда.
	for {
		select {
		case _, ok := <-t.consumerCh:
			if !ok {
				return
			}
		default:
			goto done
		}
	}
done:
	t.mu.Lock()
	t.peers = make(map[contract.ServerID]*InmemTransport)
	t.mu.Unlock()
}

// getPeer возвращает транспорт соседа peerID или ошибку
// contract.ErrNotReachable, если сосед не подключён.
func (t *InmemTransport) getPeer(peerID contract.ServerID) (*InmemTransport, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	peer, ok := t.peers[peerID]
	if !ok {
		return nil, contract.ErrNotReachable
	}
	return peer, nil
}

// copyAppendEntriesArgs копирует запрос AppendEntries, срез записей
// и данные каждой записи. Для Entries и Data сохраняется различие
// между nil и пустым срезом, отличным от nil.
func copyAppendEntriesArgs(args *contract.AppendEntriesArgs) *contract.AppendEntriesArgs {
	if args.Entries == nil {
		return &contract.AppendEntriesArgs{
			RPCHeader:    args.RPCHeader,
			Term:         args.Term,
			LeaderID:     args.LeaderID,
			PrevLogIndex: args.PrevLogIndex,
			PrevLogTerm:  args.PrevLogTerm,
			Entries:      nil,
			LeaderCommit: args.LeaderCommit,
		}
	}
	entries := make([]contract.LogEntry, len(args.Entries))
	for i := range args.Entries {
		entry := &args.Entries[i]
		var data []byte
		if entry.Data != nil {
			data = make([]byte, len(entry.Data))
			copy(data, entry.Data)
		}
		entries[i] = contract.LogEntry{
			Index: entry.Index,
			Term:  entry.Term,
			Type:  entry.Type,
			Data:  data,
		}
	}
	return &contract.AppendEntriesArgs{
		RPCHeader:    args.RPCHeader,
		Term:         args.Term,
		LeaderID:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	}
}
