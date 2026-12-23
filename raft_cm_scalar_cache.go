package raft

import (
	"bytes"
	"encoding/gob"
	"log"
)

// scalarCacheEntry хранит последнее значение поля и его представление
// в формате gob. При valid == false первое обращение требует кодирования.
type scalarCacheEntry struct {
	valid   bool
	value   int
	encoded []byte
}

// scalarCache хранит представления currentTerm, votedFor, lastSnapshotIndex
// и lastSnapshotTerm в формате gob. Каждый экземпляр модуля начинает
// работу с пустым кэшем. Доступ к нему защищает cm.mu.
//
// При раздельном сохранении полей persistLegacyLocked вызывает Set
// для каждого ключа, даже если его значение уже закодировано.
// При атомарном сохранении через StoreState кэш не используется.
type scalarCache struct {
	currentTerm       scalarCacheEntry
	votedFor          scalarCacheEntry
	lastSnapshotIndex scalarCacheEntry
	lastSnapshotTerm  scalarCacheEntry
}

// encodeScalarLocked возвращает представление value в формате gob.
// Если значение совпадает с сохранённым, функция возвращает готовые
// байты. Иначе она кодирует значение и обновляет кэш. Изменять
// возвращённый срез нельзя. Ошибка кодирования завершает процесс.
// Требует удержания cm.mu.
func encodeScalarLocked(entry *scalarCacheEntry, value int) []byte {
	if entry.valid && entry.value == value {
		return entry.encoded
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(value); err != nil {
		log.Fatal(err)
	}
	entry.valid = true
	entry.value = value
	entry.encoded = buf.Bytes()
	return entry.encoded
}
