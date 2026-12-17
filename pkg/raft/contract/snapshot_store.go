package contract

import "io"

// SnapshotStore создаёт снимки Raft и предоставляет доступ к ним.
// List перечисляет опубликованные снимки от новых к старым, Open
// открывает снимок по идентификатору.
//
// Create возвращает приёмник для записи нового снимка. Для публикации
// вызывают его метод Close. До публикации снимок скрыт от
// List и Open. Успешный вызов Cancel удаляет временные данные
// и сохраняет ранее опубликованные снимки.
//
// FileSnapshot допускает несколько независимых приёмников. После
// переименования каталога снимок может стать видимым даже при ошибке
// Close. В режиме атомарного хранения снимок становится активным
// после успешного сохранения ссылки на него.
//
// В обычном режиме InmemSnapshot опубликовать снимок может только
// последний приёмник, созданный через Create. У предыдущих приёмников
// Close возвращает nil без публикации. После EnableManagedRetention
// приёмники независимы.
type SnapshotStore interface {
	// Create создаёт новый снимок с указанными индексом, термом,
	// конфигурацией и индексом конфигурации. Возвращает SnapshotSink
	// для записи данных снимка.
	Create(index, term, configIndex int, configuration Configuration) (SnapshotSink, error)

	// List возвращает список доступных снимков.
	List() ([]*SnapshotMeta, error)

	// Open открывает снимок по ID. Возвращает метаданные и io.ReadCloser
	// для чтения данных снимка. Вызывающий обязан закрыть reader.
	Open(id string) (*SnapshotMeta, io.ReadCloser, error)
}

// ManagedSnapshotStore после вызова EnableManagedRetention сохраняет
// опубликованные снимки до явной очистки через ReapSnapshots. Каждый
// снимок получает уникальный идентификатор. После удаления снимка
// его можно дочитать через ранее открытый поток.
type ManagedSnapshotStore interface {
	SnapshotStore

	// EnableManagedRetention вызывается до Create и запуска горутин.
	// Режим необратим; Close больше не удаляет предыдущие снимки.
	EnableManagedRetention() error

	// ReapSnapshots сохраняет activeID и не более retain-1 новых объектов.
	// Пустой activeID допустим только без ссылки на снимок в постоянном
	// состоянии и при наличии полного журнала; тогда остаются retain новых.
	ReapSnapshots(activeID string) error
}
