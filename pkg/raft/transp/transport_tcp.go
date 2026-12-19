package transp

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	// _connReceiveBufferSize — размер буфера чтения входящих RPC (256 КиБ).
	_connReceiveBufferSize = 256 * 1024

	// _connSendBufferSize — размер буфера записи исходящих RPC (256 КиБ).
	// Блоки такого же размера используются для расчёта лимита передачи снимка.
	_connSendBufferSize = 256 * 1024

	// _defaultMaxPool задаёт, сколько свободных исходящих соединений
	// по умолчанию можно хранить для каждого адреса.
	_defaultMaxPool = 2
)

// Числовые коды RPC записываются в поле Type структуры tcpRPCRequest.
// Поле имеет тип byte и кодируется в формате gob вместе с остальным запросом.
// Значения констант входят в сетевой формат.
const (
	_rpcAppendEntries byte = iota
	_rpcRequestVote
	_rpcInstallSnapshot
	_rpcTimeoutNow
	_rpcRequestPreVote
)

//nolint:gochecknoinits
func init() {
	// Метки закреплены полным путём импорта корневого пакета.
	// Метка AppendEntriesArgs сохранена только для явного отказа несовместимым
	// запросам: регистрация имени не означает совместимости представления.
	// Рабочее представление AppendEntries — AppendEntriesBytesV1.
	gob.RegisterName("github.com/vskurikhin/raft.AppendEntriesArgs", contract.AppendEntriesArgs{})
	gob.RegisterName("github.com/vskurikhin/raft.AppendEntriesBytesV1", appendEntriesBytesV1{})
	gob.RegisterName("github.com/vskurikhin/raft.AppendEntriesReply", contract.AppendEntriesReply{})
	gob.RegisterName("github.com/vskurikhin/raft.RequestVoteArgs", contract.RequestVoteArgs{})
	gob.RegisterName("github.com/vskurikhin/raft.RequestVoteReply", contract.RequestVoteReply{})
	gob.RegisterName("github.com/vskurikhin/raft.TimeoutNowRequest", contract.TimeoutNowRequest{})
	gob.RegisterName("github.com/vskurikhin/raft.TimeoutNowResponse", contract.TimeoutNowResponse{})
	gob.RegisterName("github.com/vskurikhin/raft.RequestPreVoteArgs", contract.RequestPreVoteArgs{})
	gob.RegisterName("github.com/vskurikhin/raft.RequestPreVoteReply", contract.RequestPreVoteReply{})
	gob.RegisterName("github.com/vskurikhin/raft.InstallSnapshotRequest", contract.InstallSnapshotRequest{})
	gob.RegisterName("github.com/vskurikhin/raft.InstallSnapshotResponse", contract.InstallSnapshotResponse{})
}

// tcpConn хранит исходящее TCP-соединение, буфер записи и средства
// кодирования запросов и декодирования ответов в формате gob.
// Декодер создаётся для net.Conn и сам обеспечивает буферизацию чтения.
// Входящие соединения обрабатывает handleConn без использования tcpConn.
type tcpConn struct {
	target contract.ServerAddress
	conn   net.Conn
	w      *bufio.Writer
	dec    *gob.Decoder
	enc    *gob.Encoder
}

// Release закрывает соединение и освобождает ресурсы.
func (t *tcpConn) Release() error {
	return t.conn.Close()
}

// TCPTransport передаёт RPC по TCP с кодированием в формате gob.
// Для каждого адреса транспорт хранит до maxPool свободных исходящих
// соединений. Первым используется последнее возвращённое соединение.
// Входящее соединение обслуживает несколько запросов до ошибки, закрытия
// или передачи снимка.
//
// Запросы можно отправлять параллельно. Вызовы Close должны выполняться
// последовательно. При закрытии транспорт удаляет адреса соседей.
type TCPTransport struct {
	consumerCh chan contract.RPC
	localAddr  contract.ServerAddress
	listener   net.Listener

	connectionTimeout      time.Duration
	genericRPCTimeout      time.Duration
	installSnapshotTimeout time.Duration
	responseTimeout        time.Duration

	mu    sync.Mutex
	peers map[contract.ServerID]string

	connPool     map[contract.ServerAddress][]*tcpConn
	connPoolLock sync.Mutex
	maxPool      int

	heartbeatFn     func(contract.RPC)
	heartbeatFnLock sync.Mutex

	activeConns     map[net.Conn]struct{}
	activeConnsLock sync.Mutex

	shutdownCh chan struct{}
	wg         sync.WaitGroup
}

var _ contract.Transport = (*TCPTransport)(nil)

// TCPTimeouts задаёт лимиты времени для установки соединения, обычного
// RPC, передачи снимка и ожидания ответа. Для каждого неположительного
// значения NewTCPTransport подставляет соответствующий лимит по умолчанию.
type TCPTimeouts struct {
	// ConnectionTimeout — лимит времени установки TCP-соединения;
	// нулевое значение заменяется константой.
	ConnectionTimeout time.Duration
	// GenericRPCTimeout — лимит времени обычного RPC (AppendEntries,
	// RequestVote и т. п.); нулевое значение заменяется константой.
	GenericRPCTimeout time.Duration
	// InstallSnapshotTimeout — база лимита времени передачи снимка,
	// масштабируется размером данных; нулевое значение заменяется константой.
	InstallSnapshotTimeout time.Duration
	// ResponseTimeout — лимит времени ожидания ответа на RPC;
	// нулевое значение заменяется константой.
	ResponseTimeout time.Duration
}

// NewTCPTransport начинает принимать TCP-соединения по адресу addr
// в отдельной горутине. Параметр maxPool ограничивает число свободных
// соединений на каждый адрес. При maxPool <= 0 лимит равен двум.
//
// Нулевые и отрицательные лимиты времени заменяются значениями по умолчанию.
// На установку соединения отводится 165 мс, на обычный RPC и на ожидание
// ответа сервером — по 200 мс. Базовый лимит для снимка составляет 310 мс
// и увеличивается в зависимости от размера данных.
func NewTCPTransport(addr string, timeouts TCPTimeouts, maxPool int) (*TCPTransport, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("raft: failed to listen on %s: %w", addr, err)
	}
	if maxPool <= 0 {
		maxPool = _defaultMaxPool
	}
	genRPCTimeout := timeouts.GenericRPCTimeout
	// Защитная проверка: нулевой тайм-аут (например, из нулевой конфигурации
	// или неявного нуля в литерале) заменяется дефолтом, чтобы транспорт всегда
	// имел действующие дедлайны соединения, отправки и чтения.
	if genRPCTimeout <= 0 {
		genRPCTimeout = contract.TCPRPCTimeout
	}
	connRPCTimeout := timeouts.ConnectionTimeout
	if connRPCTimeout <= 0 {
		connRPCTimeout = contract.ConnectionTCPRPCTimeout
	}
	isTimeout := timeouts.InstallSnapshotTimeout
	if isTimeout <= 0 {
		isTimeout = contract.InstallSnapshotTimeout
	}
	respTimeout := timeouts.ResponseTimeout
	if respTimeout <= 0 {
		respTimeout = contract.TCPRPCTimeout
	}
	t := &TCPTransport{
		consumerCh:             make(chan contract.RPC),
		localAddr:              contract.ServerAddress(listener.Addr().String()),
		listener:               listener,
		connectionTimeout:      connRPCTimeout,
		genericRPCTimeout:      genRPCTimeout,
		installSnapshotTimeout: isTimeout,
		responseTimeout:        respTimeout,
		peers:                  make(map[contract.ServerID]string),
		connPool:               make(map[contract.ServerAddress][]*tcpConn),
		maxPool:                maxPool,
		activeConns:            make(map[net.Conn]struct{}),
		shutdownCh:             make(chan struct{}),
	}
	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// tcpRPCRequest — заголовок запроса в формате gob. Поле Type содержит
// числовой код RPC, а Args — аргументы запроса с зарегистрированной меткой
// типа. Для InstallSnapshot за заголовком следуют байты снимка.
type tcpRPCRequest struct {
	Type byte
	Args any
}

// Consumer возвращает небуферизированный канал входящих RPC.
func (t *TCPTransport) Consumer() <-chan contract.RPC {
	return t.consumerCh
}

// LocalAddr возвращает адрес, на котором слушает транспорт.
func (t *TCPTransport) LocalAddr() contract.ServerAddress {
	return t.localAddr
}

// SetHeartbeatHandler задаёт обработчик пульса. Если обработчик установлен,
// транспорт вызывает его напрямую для AppendEntries с ненулевым Term,
// нулевым LeaderCommit и пустым списком Entries. Такой запрос не попадает
// в канал Consumer. Значение nil отключает прямой вызов.
func (t *TCPTransport) SetHeartbeatHandler(fn func(contract.RPC)) {
	t.heartbeatFnLock.Lock()
	defer t.heartbeatFnLock.Unlock()
	t.heartbeatFn = fn
}

// AppendEntries отправляет запрос узлу peerID через пул соединений.
// В сетевом представлении AppendEntriesBytesV1 исходные байты команды
// передаются без повторного кодирования её полей. Признак DataPresent
// позволяет получателю отличить nil от пустого среза Data.
//
//nolint:gocritic
func (t *TCPTransport) AppendEntries(
	peerID contract.ServerID, args contract.AppendEntriesArgs,
) (contract.AppendEntriesReply, error) {
	var reply contract.AppendEntriesReply
	wire := appendEntriesToWire(&args)
	err := t.genericRPC(peerID, _rpcAppendEntries, &wire, &reply)
	return reply, err
}

// RequestVote отправляет RequestVote указанному узлу через пул соединений.
func (t *TCPTransport) RequestVote(
	peerID contract.ServerID, args contract.RequestVoteArgs,
) (contract.RequestVoteReply, error) {
	var reply contract.RequestVoteReply
	err := t.genericRPC(peerID, _rpcRequestVote, &args, &reply)
	return reply, err
}

// RequestPreVote отправляет PreVote RPC узлу peerID через пул соединений.
func (t *TCPTransport) RequestPreVote(
	peerID contract.ServerID, args contract.RequestPreVoteArgs,
) (contract.RequestPreVoteReply, error) {
	var reply contract.RequestPreVoteReply
	err := t.genericRPC(peerID, _rpcRequestPreVote, &args, &reply)
	return reply, err
}

// TimeoutNow отправляет TimeoutNowRequest указанному узлу через пул соединений.
func (t *TCPTransport) TimeoutNow(
	peerID contract.ServerID, args contract.TimeoutNowRequest,
) (contract.TimeoutNowResponse, error) {
	var reply contract.TimeoutNowResponse
	err := t.genericRPC(peerID, _rpcTimeoutNow, &args, &reply)
	return reply, err
}

// InstallSnapshot отправляет узлу peerID заголовок запроса в формате gob,
// затем копирует данные из data до конца потока. Поле DataSize должно
// содержать размер снимка от 1 байта до 1 ГиБ включительно.
// По завершении вызова, в том числе при ошибке, метод закрывает
// использованное соединение без возврата в пул.
//
//nolint:gocritic
func (t *TCPTransport) InstallSnapshot(
	peerID contract.ServerID, args contract.InstallSnapshotRequest, data io.Reader,
) (contract.InstallSnapshotResponse, error) {
	return t.sendSnapshot(peerID, &args, data)
}

// AppendEntriesPipeline не реализован.
func (t *TCPTransport) AppendEntriesPipeline(_ contract.ServerID) (contract.AppendPipeline, error) {
	return nil, contract.ErrNotImplemented
}

// Connect сохраняет адрес для указанного соседа. Если адрес изменился —
// сбрасывает пул соединений для старого адреса.
func (t *TCPTransport) Connect(peerID contract.ServerID, addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if oldAddr, ok := t.peers[peerID]; ok && oldAddr != addr {
		t.removeConnPoolForTarget(contract.ServerAddress(oldAddr))
	}

	t.peers[peerID] = addr
}

// Disconnect удаляет адрес соседа peerID. Свободные соединения
// с этим адресом остаются в пуле.
func (t *TCPTransport) Disconnect(peerID contract.ServerID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.peers, peerID)
}

// DisconnectAll удаляет адреса всех соседей, сохраняя пул соединений.
func (t *TCPTransport) DisconnectAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers = make(map[contract.ServerID]string)
}

// Close прекращает приём соединений, удаляет адреса соседей и закрывает
// соединения в пуле, активные входящие соединения и отслеживаемые исходящие
// соединения для передачи снимков. Метод ждёт завершения горутин приёма
// и обработки входящих соединений. Канал Consumer остаётся открытым.
//
// Повторный вызов Close безопасен после завершения предыдущего.
// При одновременных вызовах возможна попытка закрыть shutdownCh дважды.
func (t *TCPTransport) Close() {
	select {
	case <-t.shutdownCh:
		return
	default:
		close(t.shutdownCh)
	}
	_ = t.listener.Close()
	t.DisconnectAll()
	t.CloseStreams()
	t.closeActiveConns()
	t.wg.Wait()
}

// CloseStreams закрывает все свободные соединения в пуле и очищает его.
// Соединения, занятые выполнением RPC, остаются открытыми.
func (t *TCPTransport) CloseStreams() {
	t.connPoolLock.Lock()
	defer t.connPoolLock.Unlock()
	for key, conns := range t.connPool {
		for _, conn := range conns {
			_ = conn.Release()
		}
		delete(t.connPool, key)
	}
}

// IsShutdown проверяет, закрыт ли транспорт.
func (t *TCPTransport) IsShutdown() bool {
	select {
	case <-t.shutdownCh:
		return true
	default:
		return false
	}
}

// closeActiveConns закрывает отслеживаемые входящие соединения
// и исходящие соединения, по которым передаются снимки.
func (t *TCPTransport) closeActiveConns() {
	t.activeConnsLock.Lock()
	defer t.activeConnsLock.Unlock()
	for conn := range t.activeConns {
		_ = conn.Close()
	}
}

// genericRPC отправляет обычный RPC через пул соединений и читает ответ.
// Для передачи снимков используется sendSnapshot.
func (t *TCPTransport) genericRPC(peerID contract.ServerID, rpcType byte, args, reply any) error {
	target, err := t.lookupPeer(peerID)
	if err != nil {
		return err
	}
	conn, err := t.getConn(target)
	if err != nil {
		return err
	}
	_ = conn.conn.SetDeadline(time.Now().Add(t.genericRPCTimeout))
	if err := t.sendRPC(conn, rpcType, args); err != nil {
		return err
	}
	canReturn, err := t.decodeResponse(conn, reply)
	if canReturn {
		t.returnConn(conn)
	}
	return err
}

// lookupPeer возвращает адрес соседа по его ID.
func (t *TCPTransport) lookupPeer(peerID contract.ServerID) (contract.ServerAddress, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	addr, ok := t.peers[peerID]
	if !ok {
		return "", fmt.Errorf("raft: unknown peer %d", peerID)
	}
	return contract.ServerAddress(addr), nil
}

// getConn возвращает соединение к указанному адресу из пула или создаёт новое.
func (t *TCPTransport) getConn(target contract.ServerAddress) (*tcpConn, error) {
	if conn := t.getPooledConn(target); conn != nil {
		return conn, nil
	}
	c, err := net.DialTimeout("tcp", string(target), t.connectionTimeout)
	if err != nil {
		return nil, err
	}
	w := bufio.NewWriterSize(c, _connSendBufferSize)
	return &tcpConn{
		target: target,
		conn:   c,
		w:      w,
		dec:    gob.NewDecoder(c),
		enc:    gob.NewEncoder(w),
	}, nil
}

// getPooledConn извлекает последнее возвращённое в пул соединение
// для адреса target или возвращает nil, если свободных соединений нет.
func (t *TCPTransport) getPooledConn(target contract.ServerAddress) *tcpConn {
	t.connPoolLock.Lock()
	defer t.connPoolLock.Unlock()

	conns := t.connPool[target]
	if len(conns) == 0 {
		return nil
	}
	var conn *tcpConn
	lastIdx := len(conns) - 1
	conn, conns[lastIdx] = conns[lastIdx], nil
	t.connPool[target] = conns[:lastIdx]
	return conn
}

// returnConn возвращает соединение в пул, если транспорт не закрыт
// и количество соединений в пуле для этого адреса < maxPool.
// Иначе закрывает соединение.
func (t *TCPTransport) returnConn(conn *tcpConn) {
	t.connPoolLock.Lock()
	defer t.connPoolLock.Unlock()

	key := conn.target
	conns := t.connPool[key]

	if !t.IsShutdown() && len(conns) < t.maxPool {
		t.connPool[key] = append(conns, conn)
	} else {
		_ = conn.Release()
	}
}

// sendRPC кодирует и отправляет RPC-запрос через соединение.
func (t *TCPTransport) sendRPC(conn *tcpConn, rpcType byte, args any) error {
	req := tcpRPCRequest{Type: rpcType, Args: args}
	if err := conn.enc.Encode(req); err != nil {
		_ = conn.Release()
		return fmt.Errorf("raft: failed to send RPC: %w", err)
	}
	if err := conn.w.Flush(); err != nil {
		_ = conn.Release()
		return fmt.Errorf("raft: failed to flush RPC: %w", err)
	}
	return nil
}

// decodeResponse читает строку с сообщением об ошибке RPC и сам ответ.
// Если оба значения декодированы, первый результат равен true. Соединение
// можно вернуть в пул даже в том случае, когда сосед сообщил об ошибке.
// При ошибке декодирования метод закрывает соединение и возвращает false.
func (t *TCPTransport) decodeResponse(conn *tcpConn, reply any) (bool, error) {
	var rpcError string
	if err := conn.dec.Decode(&rpcError); err != nil {
		_ = conn.Release()
		return false, fmt.Errorf("raft: failed to decode error: %w", err)
	}
	if err := conn.dec.Decode(reply); err != nil {
		_ = conn.Release()
		return false, fmt.Errorf("raft: failed to decode response: %w", err)
	}
	if rpcError != "" {
		switch rpcError {
		case contract.ErrRaftShutdown.Error():
			return true, contract.ErrRaftShutdown
		case contract.ErrEnqueueTimeout.Error():
			return true, contract.ErrEnqueueTimeout
		default:
			return true, fmt.Errorf("raft: RPC error from peer: %s", rpcError)
		}
	}
	return true, nil
}

// removeConnPoolForTarget удаляет из пула и закрывает свободные соединения
// для адреса target.
func (t *TCPTransport) removeConnPoolForTarget(target contract.ServerAddress) {
	t.connPoolLock.Lock()
	defer t.connPoolLock.Unlock()
	if conns, ok := t.connPool[target]; ok {
		for _, conn := range conns {
			_ = conn.Release()
		}
		delete(t.connPool, target)
	}
}

// acceptLoop принимает входящие TCP-соединения и запускает handleConn для каждого.
func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			select {
			case <-t.shutdownCh:
				return
			default:
				log.Printf("raft: accept error: %v", err)
				continue
			}
		}
		t.wg.Add(1)
		t.trackConn(conn)
		go t.handleConn(conn)
	}
}

// trackConn регистрирует соединение, чтобы при остановке транспорта
// его можно было закрыть. Учитываются входящие соединения и исходящие
// соединения для передачи снимков.
func (t *TCPTransport) trackConn(conn net.Conn) {
	t.activeConnsLock.Lock()
	defer t.activeConnsLock.Unlock()
	t.activeConns[conn] = struct{}{}
}

// untrackConn удаляет соединение из списка активных.
func (t *TCPTransport) untrackConn(conn net.Conn) {
	t.activeConnsLock.Lock()
	defer t.activeConnsLock.Unlock()
	delete(t.activeConns, conn)
}

// handleConn последовательно обрабатывает RPC в одном входящем соединении.
// При остановке транспорта, ошибке или завершении передачи снимка метод
// закрывает соединение.
func (t *TCPTransport) handleConn(conn net.Conn) {
	defer t.wg.Done()
	defer t.untrackConn(conn)
	defer func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			log.Printf("raft: close incoming connection: %v", err)
		}
	}()

	r := bufio.NewReaderSize(conn, _connReceiveBufferSize)
	w := bufio.NewWriter(conn)
	dec := gob.NewDecoder(r)
	enc := gob.NewEncoder(w)

	for {
		select {
		case <-t.shutdownCh:
			return
		default:
		}

		if err := t.handleCommand(r, conn, dec, enc); err != nil {
			if errors.Is(err, errSnapshotComplete) {
				if err := w.Flush(); err != nil {
					log.Printf("raft: flush snapshot response: %v", err)
				}
				return
			}
			if err != io.EOF {
				log.Printf("raft: handle conn error: %v", err)
			}
			return
		}
		if err := w.Flush(); err != nil {
			log.Printf("raft: flush error: %v", err)
			return
		}
	}
}

// errSnapshotComplete сообщает handleConn, что ответ на InstallSnapshot
// закодирован и его нужно отправить перед закрытием соединения.
var errSnapshotComplete = errors.New("snapshot response complete")

// normalizeRPCCommand восстанавливает запрос AppendEntries из сетевого
// представления. Неверный тип, включая прежний AppendEntriesArgs,
// неподдерживаемая версия и противоречие между DataPresent и длиной Data
// приводят к ошибке до вызова обработчика пульса или отправки в consumerCh.
// Аргументы остальных RPC функция возвращает без изменений.
func normalizeRPCCommand(reqType byte, cmd any) (any, error) {
	if reqType != _rpcAppendEntries {
		return cmd, nil
	}
	wire, ok := cmd.(appendEntriesBytesV1)
	if !ok {
		return nil, fmt.Errorf("raft: unsupported AppendEntries wire type %T", cmd)
	}
	args, err := appendEntriesFromWire(&wire)
	if err != nil {
		return nil, err
	}
	return args, nil
}

// handleCommand декодирует один запрос из входящего потока и кодирует
// ответ. Запрос передаётся обработчику пульса или в канал consumerCh.
// Если запрос не удалось декодировать или проверить, handleConn закрывает
// соединение без ответа.
//
// Для InstallSnapshot метод передаёт управление handleSnapshotCommand.
// После чтения заголовка только получатель снимка читает данные из общего
// буфера r через RPC.Reader.
func (t *TCPTransport) handleCommand(r *bufio.Reader, conn net.Conn, dec *gob.Decoder, enc *gob.Encoder) error {
	var req tcpRPCRequest
	if err := dec.Decode(&req); err != nil {
		return err
	}

	if req.Type == _rpcInstallSnapshot {
		args, ok := req.Args.(contract.InstallSnapshotRequest)
		if !ok {
			return fmt.Errorf("invalid InstallSnapshot envelope: %T", req.Args)
		}
		return t.handleSnapshotCommand(r, conn, enc, &args)
	}
	if _, ok := req.Args.(contract.InstallSnapshotRequest); ok {
		return errors.New("InstallSnapshot has invalid RPC type")
	}

	respCh := make(chan contract.RPCResponse, 1)

	cmd, err := normalizeRPCCommand(req.Type, req.Args)
	if err != nil {
		return err
	}

	switch v := cmd.(type) {
	case contract.RequestVoteArgs:
		cmd = &v
	case contract.TimeoutNowRequest:
		cmd = &v
	case contract.RequestPreVoteArgs:
		cmd = &v
	case contract.InstallSnapshotRequest:
		cmd = &v
	}

	// Heartbeat fast-path: если это heartbeat и установлен обработчик,
	// вызываем его напрямую, минуя consumerCh.
	if req.Type == _rpcAppendEntries {
		if args, ok := cmd.(*contract.AppendEntriesArgs); ok {
			if args.Term != 0 && args.LeaderCommit == 0 && len(args.Entries) == 0 {
				t.heartbeatFnLock.Lock()
				fn := t.heartbeatFn
				t.heartbeatFnLock.Unlock()
				if fn != nil {
					fn(contract.RPC{Command: cmd, RespChan: respCh})
					goto RESP
				}
			}
		}
	}

	select {
	case t.consumerCh <- contract.RPC{Command: cmd, RespChan: respCh}:
	case <-t.shutdownCh:
		return contract.ErrRaftShutdown
	}

RESP:
	var respErr string
	var respReply any
	select {
	case resp := <-respCh:
		if resp.Error != nil {
			respErr = resp.Error.Error()
		}
		respReply = resp.Reply
	case <-t.shutdownCh:
		return contract.ErrRaftShutdown
	case <-time.After(t.responseTimeout):
		respErr = contract.ErrEnqueueTimeout.Error()
	}

	if err := enc.Encode(respErr); err != nil {
		return err
	}
	if respReply == nil {
		respReply = &contract.AppendEntriesReply{}
	}
	if err := enc.Encode(respReply); err != nil {
		return err
	}
	return nil
}
