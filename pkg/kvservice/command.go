package kvservice

// Command описывает операцию над ключом Key и результат её выполнения.
// KVService записывает в журнал Raft команду в формате KVC1 без полей
// результата. Машина состояний заполняет их при применении команды.
//
// Поле Kind задаёт операцию.
//
//   - CommandGet читает значение.
//   - CommandPut записывает Value, создавая ключ при необходимости.
//   - CommandCAS атомарно заменяет значение на Value, только если ключ
//     существует и его текущее значение равно CompareValue.
//   - CommandDelete удаляет ключ.
//
// При чтении и удалении машина состояний игнорирует Value.
// Только CommandCAS использует CompareValue.
//
// ResultFound показывает, существовал ли ключ до операции. ResultValue
// содержит прежнее значение ключа или пустую строку, если ключ отсутствовал.
// Для существующего ключа ResultFound равен true даже при неудачном
// сравнении в CommandCAS.
type Command struct {
	Kind CommandKind

	Key, Value string

	CompareValue string

	ResultValue string
	ResultFound bool

	// ID — идентификатор Raft-сервиса, отправившего данную команду.
	ID int
}

type CommandKind int

const (
	CommandInvalid CommandKind = iota
	CommandGet
	CommandPut
	CommandCAS
	CommandDelete
)

func (ck CommandKind) String() string {
	switch ck {
	case CommandInvalid:
		return "invalid"
	case CommandGet:
		return "get"
	case CommandPut:
		return "put"
	case CommandCAS:
		return "cas"
	case CommandDelete:
		return "delete"
	default:
		return ""
	}
}
