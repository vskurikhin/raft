package contract

import "io"

// SnapshotSink принимает данные снимка через Write. При создании
// локального снимка машина состояний пишет во временный приёмник.
// Метод Close временного приёмника завершает ввод данных.
//
// После успешного завершения Persist модуль консенсуса проверяет
// актуальность снимка и публикует его вызовом Close у приёмника
// хранилища. При ошибке записи или отмене публикации он вызывает Cancel.
type SnapshotSink interface {
	io.WriteCloser
	ID() string
	Cancel() error
}

// SnapshotMeta хранит версию протокола и уникальный идентификатор снимка,
// индекс и терм последней включённой записи, конфигурацию кластера,
// её индекс и размер данных снимка в байтах.
type SnapshotMeta struct {
	Version       int
	ID            string
	Index         int
	Term          int
	Configuration Configuration
	ConfigIndex   int
	Size          int64
}
