package contract

// RecoverySet содержит состояние, журнал и метаданные снимка,
// прочитанные при проверке файлов остановленного узла. Проверка
// оставляет файлы без изменений. Если снимка нет, Snapshot равен nil.
//
// Directory содержит абсолютный путь к каталогу узла. В Files каждому
// относительному пути соответствует контрольная сумма SHA-256 файла
// в шестнадцатеричном виде. При кодировании в JSON поле Entries опускается.
type RecoverySet struct {
	Directory string            `json:"Directory"`
	State     PersistentState   `json:"State"`
	Entries   []LogEntry        `json:"-"`
	Snapshot  *SnapshotMeta     `json:"Snapshot"`
	Files     map[string]string `json:"Files"`
}
