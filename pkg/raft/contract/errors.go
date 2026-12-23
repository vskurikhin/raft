package contract

import "errors"

// ErrRaftShutdown — ошибка, возвращаемая операциями остановленного узла Raft.
var ErrRaftShutdown = errors.New("raft: raft is shutdown")

// ErrEnqueueTimeout означает, что истекло время ожидания постановки
// операции в очередь или получения ответа на RPC.
var ErrEnqueueTimeout = errors.New("raft: timeout enqueuing operation")

// ErrLogNotFound означает, что журнал ещё не создан. Если журнал создан,
// но пуст, LoadLog возвращает пустой срез и nil. Ошибки чтения
// и декодирования можно отличить от ErrLogNotFound с помощью errors.Is.
var ErrLogNotFound = errors.New("raft: log not found")

// ErrLegacyState означает, что хранилище содержит состояние в прежнем
// формате. Для перехода на атомарное хранение данные нужно преобразовать.
var ErrLegacyState = errors.New("legacy persistent state requires migration")
