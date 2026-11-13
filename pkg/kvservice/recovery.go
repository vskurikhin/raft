package kvservice

import (
	"context"

	"github.com/vskurikhin/raft"
)

// RecoveryControl передаёт локальную операцию обслуживания серверу Raft.
//
//nolint:gocritic // Публичный контракт принимает значение запроса.
func (kvs *KVService) RecoveryControl(ctx context.Context, r raft.RecoveryRequest) (raft.RecoveryResult, error) {
	return kvs.rs.RecoveryControl(ctx, r)
}
