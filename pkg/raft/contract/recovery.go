package contract

// RecoverySet описывает проверенные файлы остановленного источника.
// Files содержит относительные имена достаточного набора и SHA-256.
// Чтение набора не закрепляет и не исправляет исходные файлы.
type RecoverySet struct {
	Directory string            `json:"Directory"`
	State     PersistentState   `json:"State"`
	Entries   []LogEntry        `json:"-"`
	Snapshot  *SnapshotMeta     `json:"Snapshot"`
	Files     map[string]string `json:"Files"`
}
