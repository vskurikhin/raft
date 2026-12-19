package transp

import (
	"fmt"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// appendEntriesWireVersion задаёт единственную поддерживаемую версию
// сетевого представления AppendEntries.
const appendEntriesWireVersion uint8 = 1

// appendEntriesWireEntry хранит индекс, терм, тип и данные записи журнала
// для передачи в AppendEntries. Признак DataPresent позволяет отличить nil
// от пустого среза после декодирования в формате gob.
//
// При нулевой длине Data значение DataPresent == false означает nil,
// а DataPresent == true — пустой срез, отличный от nil. При ненулевой длине
// Data получатель копирует байты, если DataPresent == true, и отклоняет
// запрос, если DataPresent == false.
type appendEntriesWireEntry struct {
	Index       int
	Term        int
	Type        contract.LogType
	DataPresent bool
	Data        []byte
}

// appendEntriesBytesV1 — сетевое представление запроса AppendEntries версии 1.
// EncodingVersion задаёт версию этого представления отдельно от версии
// протокола в RPCHeader. Остальные поля запроса сохраняют свои значения.
// В Entries передаются записи с исходными байтами Data без разбора
// и повторного кодирования полей команды.
type appendEntriesBytesV1 struct {
	EncodingVersion uint8

	RPCHeader    contract.RPCHeader
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	LeaderCommit int

	Entries []appendEntriesWireEntry
}

// appendEntriesToWire создаёт новый срез записей для передачи по сети.
// Каждая запись ссылается на исходный срез Data без копирования.
// До окончания кодирования запроса в формате gob эти байты нельзя изменять.
func appendEntriesToWire(args *contract.AppendEntriesArgs) appendEntriesBytesV1 {
	entries := make([]appendEntriesWireEntry, len(args.Entries))
	for i := range args.Entries {
		entry := &args.Entries[i]
		entries[i] = appendEntriesWireEntry{
			Index:       entry.Index,
			Term:        entry.Term,
			Type:        entry.Type,
			DataPresent: entry.Data != nil,
			Data:        entry.Data,
		}
	}
	return appendEntriesBytesV1{
		EncodingVersion: appendEntriesWireVersion,
		RPCHeader:       args.RPCHeader,
		Term:            args.Term,
		LeaderID:        args.LeaderID,
		PrevLogIndex:    args.PrevLogIndex,
		PrevLogTerm:     args.PrevLogTerm,
		LeaderCommit:    args.LeaderCommit,
		Entries:         entries,
	}
}

// appendEntriesFromWire восстанавливает запрос AppendEntries и копирует
// непустые данные записей в отдельные срезы. Если версия представления
// отличается от 1 или при DataPresent == false переданы непустые данные,
// функция возвращает ошибку. В этом случае транспорт закрывает соединение
// без отправки ответа AppendEntries.
func appendEntriesFromWire(wire *appendEntriesBytesV1) (*contract.AppendEntriesArgs, error) {
	if wire.EncodingVersion != appendEntriesWireVersion {
		return nil, fmt.Errorf("raft: unsupported AppendEntries wire version %d", wire.EncodingVersion)
	}
	entries := make([]contract.LogEntry, len(wire.Entries))
	for i := range wire.Entries {
		src := &wire.Entries[i]
		var data []byte
		switch {
		case !src.DataPresent && len(src.Data) == 0:
			data = nil
		case src.DataPresent && len(src.Data) == 0:
			data = make([]byte, 0)
		case src.DataPresent && len(src.Data) > 0:
			data = make([]byte, len(src.Data))
			copy(data, src.Data)
		default:
			return nil, fmt.Errorf("raft: inconsistent AppendEntries Data presence in entry %d", src.Index)
		}
		entries[i] = contract.LogEntry{
			Index: src.Index,
			Term:  src.Term,
			Type:  src.Type,
			Data:  data,
		}
	}
	return &contract.AppendEntriesArgs{
		RPCHeader:    wire.RPCHeader,
		Term:         wire.Term,
		LeaderID:     wire.LeaderID,
		PrevLogIndex: wire.PrevLogIndex,
		PrevLogTerm:  wire.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: wire.LeaderCommit,
	}, nil
}
