package kvservice

import (
	"bytes"
	"encoding/gob"
	"sync"
)

// DataStore — потокобезопасное хранилище пар «ключ — значение» для KVService.
type DataStore struct {
	mu   sync.Mutex
	data map[string]string
}

func NewDataStore() *DataStore {
	return &DataStore{
		data: make(map[string]string),
	}
}

// Snapshot возвращает снимок всех пар «ключ — значение» в формате gob.
func (ds *DataStore) Snapshot() ([]byte, error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(ds.data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Restore заменяет содержимое хранилища данными из снимка в формате gob.
// Метод очищает хранилище до декодирования. При ошибке прежние данные теряются.
func (ds *DataStore) Restore(data []byte) error {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.data = make(map[string]string)
	return gob.NewDecoder(bytes.NewBuffer(data)).Decode(&ds.data)
}

// Get получает значение по ключу из хранилища.
// Возвращает (v, true), если ключ найден, либо ("", false) в противном случае.
func (ds *DataStore) Get(key string) (string, bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	value, ok := ds.data[key]
	return value, ok
}

// Put записывает value по ключу key. Возвращает прежнее значение
// и признак существования ключа до записи.
func (ds *DataStore) Put(key, value string) (string, bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	v, ok := ds.data[key]
	ds.data[key] = value
	return v, ok
}

// CAS атомарно заменяет значение на value, только если ключ существует
// и его текущее значение равно compare. Возвращает прежнее значение
// и признак наличия ключа. Для существующего ключа этот признак равен
// true даже при несовпадении значений.
func (ds *DataStore) CAS(key, compare, value string) (string, bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	prevValue, ok := ds.data[key]
	if ok && prevValue == compare {
		ds.data[key] = value
	}
	return prevValue, ok
}

// Delete удаляет ключ из хранилища. Возвращает прежнее значение
// ключа и признак его существования до удаления.
func (ds *DataStore) Delete(key string) (string, bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	prev, found := ds.data[key]
	delete(ds.data, key)
	return prev, found
}
