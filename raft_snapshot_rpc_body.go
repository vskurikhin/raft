package raft

import (
	"errors"
	"io"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// snapshotRPCBody ограничивает чтение тела снимка объявленным размером,
// учитывает число оставшихся байтов и сохраняет последнюю ошибку чтения.
// Сокет закрывает транспорт.
type snapshotRPCBody struct {
	limited  io.LimitedReader
	shutdown <-chan struct{}
	err      error
}

func newSnapshotRPCBody(reader io.Reader, size int64, shutdown <-chan struct{}) *snapshotRPCBody {
	if reader == nil || size <= 0 || size > _maxSnapshotDataSize {
		return nil
	}
	return &snapshotRPCBody{limited: io.LimitedReader{R: reader, N: size}, shutdown: shutdown}
}

func (b *snapshotRPCBody) Read(p []byte) (int, error) {
	select {
	case <-b.shutdown:
		b.err = contract.ErrRaftShutdown
		return 0, b.err
	default:
	}
	n, err := b.limited.Read(p)
	if err != nil {
		b.err = err
	}
	return n, err
}

// finishInstallSnapshotRPC дочитывает остаток тела снимка без удержания
// cm.mu, если узел не останавливается и ранее не было ошибки чтения.
// Перед отправкой ответа метод указывает текущий терм и сбрасывает
// Success при ошибке, остановке узла или несовпадении терма с запросом.
func (cm *ConsensusModule) finishInstallSnapshotRPC(
	rpc RPC, req *InstallSnapshotRequest, resp *InstallSnapshotResponse, rpcErr error, body *snapshotRPCBody,
) {
	select {
	case <-cm.shutdownCh:
		rpcErr = errors.Join(rpcErr, contract.ErrRaftShutdown)
	default:
		if body != nil && body.limited.N > 0 {
			if body.err == nil {
				_, err := io.CopyN(io.Discard, body, body.limited.N)
				rpcErr = errors.Join(rpcErr, err)
			} else {
				rpcErr = errors.Join(rpcErr, body.err)
			}
		}
	}
	cm.mu.Lock()
	resp.Term = cm.cmState.currentTerm
	if cm.cmState.state == Dead || resp.Term != req.Term || rpcErr != nil {
		resp.Success = false
	}
	cm.mu.Unlock()
	cm.respondRPC(rpc, resp, rpcErr)
}
