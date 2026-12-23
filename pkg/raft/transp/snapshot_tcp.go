package transp

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const maxSnapshotDataSize int64 = 1 << 30

func snapshotTimeout(base time.Duration, size int64) (time.Duration, error) {
	if size <= 0 || size > maxSnapshotDataSize {
		return 0, fmt.Errorf("invalid snapshot data size %d", size)
	}
	factor := max(int64(1), size/int64(_connSendBufferSize))
	if base <= 0 || int64(base) > math.MaxInt64/factor {
		return 0, errors.New("snapshot timeout overflow")
	}
	return base * time.Duration(factor), nil
}

func (t *TCPTransport) snapshotResponseTimeout(size int64) (time.Duration, error) {
	return snapshotTimeout(max(t.responseTimeout, t.installSnapshotTimeout), size)
}

func (t *TCPTransport) sendSnapshot(
	peerID contract.ServerID, args *contract.InstallSnapshotRequest, data io.Reader,
) (reply contract.InstallSnapshotResponse, err error) {
	timeout, err := snapshotTimeout(t.installSnapshotTimeout, args.DataSize)
	if err != nil {
		return reply, err
	}
	target, err := t.lookupPeer(peerID)
	if err != nil {
		return reply, err
	}
	conn, err := t.getConn(target)
	if err != nil {
		return reply, err
	}
	defer func() { err = errors.Join(err, conn.Release()) }()
	t.trackConn(conn.conn)
	defer t.untrackConn(conn.conn)
	select {
	case <-t.shutdownCh:
		return reply, contract.ErrRaftShutdown
	default:
	}
	if err := conn.conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return reply, err
	}
	if err := conn.enc.Encode(tcpRPCRequest{Type: _rpcInstallSnapshot, Args: args}); err != nil {
		return reply, err
	}
	if err := conn.w.Flush(); err != nil {
		return reply, err
	}
	if _, err := io.Copy(conn.w, data); err != nil {
		return reply, err
	}
	if err := conn.w.Flush(); err != nil {
		return reply, err
	}
	var message string
	if err := conn.dec.Decode(&message); err != nil {
		return reply, err
	}
	if err := conn.dec.Decode(&reply); err != nil {
		return reply, err
	}
	if message != "" {
		return reply, fmt.Errorf("raft: RPC error from peer: %s", message)
	}
	return reply, nil
}

// handleSnapshotCommand передаёт потребителю заголовок запроса и поток
// данных снимка. Через RPC.Reader можно прочитать не более DataSize байт
// из общего буфера соединения. После разбора заголовка данные из буфера
// читает только потребитель снимка.
//
// Передача запроса потребителю, чтение снимка, ожидание и запись ответа
// ограничены общим сроком. Сервер выбирает больший из двух лимитов
// responseTimeout и installSnapshotTimeout и умножает его на число полных
// блоков по 256 КиБ в снимке. Минимальный множитель равен единице.
//
// После успешного кодирования ответа функция возвращает errSnapshotComplete.
// Тогда handleConn отправляет ответ и закрывает соединение. При истечении
// срока ожидания handleConn закрывает соединение без ответа.
func (t *TCPTransport) handleSnapshotCommand(
	r *bufio.Reader, conn net.Conn, enc *gob.Encoder, req *contract.InstallSnapshotRequest,
) error {
	timeout, err := t.snapshotResponseTimeout(req.DataSize)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(timeout)
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	respCh := make(chan contract.RPCResponse, 1)
	rpc := contract.RPC{Command: req, Reader: io.NopCloser(io.LimitReader(r, req.DataSize)), RespChan: respCh}
	select {
	case t.consumerCh <- rpc:
	case <-timer.C:
		return contract.ErrEnqueueTimeout
	case <-t.shutdownCh:
		return contract.ErrRaftShutdown
	}
	select {
	case resp := <-respCh:
		message := ""
		if resp.Error != nil {
			message = resp.Error.Error()
		}
		if err := enc.Encode(message); err != nil {
			return err
		}
		if resp.Reply == nil {
			resp.Reply = &contract.InstallSnapshotResponse{}
		}
		if err := enc.Encode(resp.Reply); err != nil {
			return err
		}
		return errSnapshotComplete
	case <-timer.C:
		return contract.ErrEnqueueTimeout
	case <-t.shutdownCh:
		return contract.ErrRaftShutdown
	}
}
