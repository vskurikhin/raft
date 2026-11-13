package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// Ключи постоянного состояния в Storage. Имя файла данных на диске —
// <ключ>.dat (FileStorage), поэтому написание ключей — формат
// сохранения на диск: изменение ключа делает уже записанные данные
// нечитаемыми без переименования файлов.
const (
	_storageKeyCurrentTerm       = "currentTerm"
	_storageKeyVotedFor          = "votedFor"
	_storageKeyLastSnapshotIndex = "lastSnapshotIndex"
	_storageKeyLastSnapshotTerm  = "lastSnapshotTerm"
)

// logPersistMode — режим состояния журнала, определяющий стратегию следующего сохранения.
// Возможны три взаимоисключающих варианта:
// * журнал не изменялся;
// * изменён только суффикс (начиная с абсолютного индекса);
// * требуется полная замена журнала.
//
// Режим устанавливается при изменении журнала и сбрасывается только после успешной операции сохранения.
type logPersistMode int

const (
	// logPersistClean — журнал не изменялся: операция хранилища не
	// выполняется, сохраняются только скаляры.
	logPersistClean logPersistMode = iota
	// logPersistSuffix — изменён суффикс: хранилище заменяет сохранённый
	// суффикс от logDirtyFrom.
	logPersistSuffix
	// logPersistRewrite — журнал заменяется целиком: первое сохранение
	// свежего узла, уплотнение и установка снимка.
	logPersistRewrite
)

// markLogSuffixDirtyLocked отмечает изменение суффикса журнала начиная с
// абсолютного индекса fromIndex. Полная замена имеет приоритет и не
// понижается до суффикса; два изменения суффикса объединяются минимумом
// индекса, чтобы сохранённый суффикс охватывал оба изменения.
// Требует удержания cm.mu.
func (cm *ConsensusModule) markLogSuffixDirtyLocked(fromIndex int) {
	switch cm.cmState.logPersistMode {
	case logPersistRewrite:
		return
	case logPersistSuffix:
		if fromIndex < cm.cmState.logDirtyFrom {
			cm.cmState.logDirtyFrom = fromIndex
		}
	default:
		cm.cmState.logPersistMode = logPersistSuffix
		cm.cmState.logDirtyFrom = fromIndex
	}
}

// markLogRewriteDirtyLocked отмечает необходимость полной замены журнала.
// Переход в этот режим из любого другого безусловен: уплотнение и установка
// снимка удаляют префикс, не выразимый заменой суффикса.
// Требует удержания cm.mu.
func (cm *ConsensusModule) markLogRewriteDirtyLocked() {
	cm.cmState.logPersistMode = logPersistRewrite
	cm.cmState.logDirtyFrom = -1
}

// clearLogDirtyLocked завершает период незаписанных изменений журнала
// после успешного сохранения данных.
// Вызов требует удерживаемого мьютекса cm.mu.
func (cm *ConsensusModule) clearLogDirtyLocked() {
	cm.cmState.logPersistMode = logPersistClean
	cm.cmState.logDirtyFrom = -1
}

// persistToStorageLocked сохраняет полный переход состояния под cm.mu.
// Атомарный режим использует один StoreState; прежний — четыре Set перед
// операцией журнала. Кэш и отметки журнала обновляются после возврата хранилища.
// Метрики учитывают байты всего пакета, включая пакеты только метаданных;
// число пакетов не является числом записей Raft или системных вызовов.
// Требует удержания cm.mu.
func (cm *ConsensusModule) persistToStorageLocked(source persistSource) {
	start := time.Now()
	mode := cm.cmState.logPersistMode
	var result LogWriteResult
	if cm.atomicStorage != nil {
		result = cm.persistAtomicLocked()
	} else {
		result = cm.persistLegacyLocked()
	}
	if mode != logPersistClean {
		cm.dirty.completeAt(start, time.Now())
		cm.clearLogDirtyLocked()
	}
	journal := mode != logPersistClean || result.Writes != 0
	logLen := 0
	if journal {
		logLen = len(cm.cmState.log)
	}

	elapsed := time.Since(start)
	cm.persistence.observe(source, journal, elapsed, logLen, result.BytesWritten, result.Writes)
	if traceEnabled(_traceLevelProgress) {
		cm.traceLogfLocked("persistToStorage elapsed %s", elapsed)
	}
}

// Требует удержания cm.mu.
func (cm *ConsensusModule) persistAtomicLocked() LogWriteResult {
	write := StateWrite{
		State: PersistentState{
			CurrentTerm:         cm.cmState.currentTerm,
			VotedFor:            cm.cmState.votedFor,
			LastSnapshotIndex:   cm.cmState.lastSnapshotIndex,
			LastSnapshotTerm:    cm.cmState.lastSnapshotTerm,
			SnapshotConfigIndex: -1,
		},
		Mode: KeepLog,
	}
	if meta := cm.cmState.snapshotMeta; meta != nil {
		write.State.SnapshotID = meta.ID
		write.State.SnapshotConfigIndex = meta.ConfigIndex
		write.State.SnapshotConfiguration = meta.Configuration
	}
	switch cm.cmState.logPersistMode {
	case logPersistSuffix:
		write.Mode = ReplaceSuffix
		write.FromIndex = cm.cmState.logDirtyFrom
		write.Entries = cm.cmState.log[cm.logPositionLocked(write.FromIndex):]
	case logPersistRewrite:
		write.Mode = ReplaceLog
		write.Entries = cm.cmState.log
	}
	return cm.atomicStorage.StoreState(write)
}

// Требует удержания cm.mu.
func (cm *ConsensusModule) persistLegacyLocked() LogWriteResult {
	cache := cm.scalarCache
	cm.storage.Set(_storageKeyCurrentTerm,
		encodeScalarLocked(&cache.currentTerm, cm.cmState.currentTerm))
	cm.storage.Set(_storageKeyVotedFor,
		encodeScalarLocked(&cache.votedFor, cm.cmState.votedFor))
	cm.storage.Set(_storageKeyLastSnapshotIndex,
		encodeScalarLocked(&cache.lastSnapshotIndex, cm.cmState.lastSnapshotIndex))
	cm.storage.Set(_storageKeyLastSnapshotTerm,
		encodeScalarLocked(&cache.lastSnapshotTerm, cm.cmState.lastSnapshotTerm))
	var result LogWriteResult
	switch cm.cmState.logPersistMode {
	case logPersistSuffix:
		from := cm.cmState.logDirtyFrom
		result = cm.storage.StoreLogEntries(from, cm.cmState.log[cm.logPositionLocked(from):])
	case logPersistRewrite:
		result = cm.storage.RewriteLog(cm.cmState.log)
	}
	cm.scalarCache = cache
	return result
}

// initStorage выбирает режим и восстанавливает состояние до запуска горутин.
func (cm *ConsensusModule) initStorage(requireAtomic bool) error {
	atomicStorage, ok := cm.storage.(AtomicStorage)
	if !ok {
		if requireAtomic {
			return errors.New("storage does not support atomic state")
		}
		if cm.storage.HasData() {
			return cm.initLegacyStorage()
		}
		return nil
	}
	state, entries, err := atomicStorage.LoadState()
	loaded := err == nil
	switch {
	case err == nil:
		cm.atomicStorage = atomicStorage
	case errors.Is(err, contract.ErrLogNotFound):
		if !requireAtomic {
			return nil
		}
		cm.atomicStorage = atomicStorage
	case errors.Is(err, contract.ErrLegacyState):
		if requireAtomic {
			return errors.New("legacy storage requires explicit migration to atomic state")
		}
		return cm.initLegacyStorage()
	default:
		return fmt.Errorf("load atomic state: %w", err)
	}
	if err := cm.initAtomicSnapshots(); err != nil {
		return err
	}
	if !loaded {
		return nil
	}
	if state.SnapshotID == "" {
		if state.LastSnapshotIndex != -1 || state.LastSnapshotTerm != -1 || state.SnapshotConfigIndex != -1 ||
			len(state.SnapshotConfiguration.ConfigServers) != 0 {
			return errors.New("invalid empty snapshot reference")
		}
		if len(entries) > 0 && entries[0].Index != 0 {
			return errors.New("atomic log without snapshot must start at zero")
		}
	} else {
		cm.cmState.snapshotMeta = &SnapshotMeta{
			Version: ProtocolVersion, ID: state.SnapshotID,
			Index: state.LastSnapshotIndex, Term: state.LastSnapshotTerm,
			ConfigIndex: state.SnapshotConfigIndex, Configuration: copySnapshotConfiguration(state.SnapshotConfiguration),
		}
	}
	cm.cmState.lastSnapshotIndex, cm.cmState.lastSnapshotTerm = state.LastSnapshotIndex, state.LastSnapshotTerm
	cm.cmState.currentTerm = state.CurrentTerm
	cm.cmState.votedFor = state.VotedFor
	cm.cmState.log = entries
	cm.rebuildLastLogLocked()
	cm.rebuildTermIndexMapLocked()
	cm.rebuildConfigurations()
	if err := cm.restoreAtomicSnapshot(); err != nil {
		return err
	}
	cm.clearLogDirtyLocked()
	cm.dirty.cancelInitial()
	return nil
}

// initLegacyStorage восстанавливает прежний формат до запуска горутин.
func (cm *ConsensusModule) initLegacyStorage() error {
	restoreData(cm)
	if IsNilInterface(cm.snapshotStore) && cm.cmState.lastSnapshotIndex >= 0 {
		return errors.New("legacy state requires a snapshot store")
	}
	return nil
}

// loadLogForRestore читает журнал из хранилища. Преобразует маркерную ошибку
// «журнал не найден» в ошибку с прежним текстом и сохранённой причиной.
// Пустой журнал (в отличие от отсутствующего) возвращает пустой срез и nil.
// Вынесено в отдельную функцию для проверяемого отказа без завершения процесса.
func (cm *ConsensusModule) loadLogForRestore() ([]LogEntry, error) {
	entries, err := cm.storage.LoadLog()
	if errors.Is(err, contract.ErrLogNotFound) {
		return nil, fmt.Errorf("log not found in storage: %w", err)
	}
	return entries, err
}

// restoreFromStorage восстанавливает постоянное состояние данного CM
// из хранилища. Должен вызываться в конструкторе до запуска какой-либо
// конкурентной работы. Вызывает rebuildLastLogLocked и
// rebuildTermIndexMapLocked без удержания cm.mu: это допустимо только
// в однопоточном конструкторе, до запуска первой горутины.
func (cm *ConsensusModule) restoreFromStorage() {
	termData, found := cm.storage.Get(_storageKeyCurrentTerm)
	if !found {
		log.Fatal("currentTerm not found in storage")
	}
	d := gob.NewDecoder(bytes.NewBuffer(termData))
	if err := d.Decode(&cm.cmState.currentTerm); err != nil {
		log.Fatal(err)
	}
	votedData, found := cm.storage.Get(_storageKeyVotedFor)
	if !found {
		log.Fatal("votedFor not found in storage")
	}
	d = gob.NewDecoder(bytes.NewBuffer(votedData))
	if err := d.Decode(&cm.cmState.votedFor); err != nil {
		log.Fatal(err)
	}
	// Журнал читается операцией хранилища. Отсутствующий журнал при
	// HasData=true — прежний отказ старта с прежним смыслом «log not
	// found»; существующий пустой журнал допустим. Ошибка чтения или
	// декодирования не маскируется отсутствием.
	logEntries, err := cm.loadLogForRestore()
	if err != nil {
		log.Fatal(err)
	}
	cm.cmState.log = logEntries
	if err := cm.checkSnapshotKeysConsistency(); err != nil {
		log.Fatal(err)
	}
	cm.rebuildLastLogLocked()
	cm.rebuildTermIndexMapLocked()

	cm.rebuildConfigurations()

	if snapIdxData, found := cm.storage.Get(_storageKeyLastSnapshotIndex); found {
		d := gob.NewDecoder(bytes.NewBuffer(snapIdxData))
		if err := d.Decode(&cm.cmState.lastSnapshotIndex); err != nil {
			log.Fatal(err)
		}
	}
	if snapTermData, found := cm.storage.Get(_storageKeyLastSnapshotTerm); found {
		d := gob.NewDecoder(bytes.NewBuffer(snapTermData))
		if err := d.Decode(&cm.cmState.lastSnapshotTerm); err != nil {
			log.Fatal(err)
		}
	}
}

// checkSnapshotKeysConsistency проверяет, что для сжатого журнала
// (первая запись с Index > 0) в storage присутствуют ключи
// lastSnapshotIndex/lastSnapshotTerm. Их отсутствие означало бы тихую
// потерю метаданных снимка при усечённом журнале на диске.
// Для свежего узла (полный лог с первой записью Index == 0) отсутствие
// ключей допустимо (обратная совместимость данных). Выделена в отдельную
// функцию для тестирования fail-fast пути без завершения процесса.
func (cm *ConsensusModule) checkSnapshotKeysConsistency() error {
	if len(cm.cmState.log) == 0 || cm.cmState.log[0].Index == 0 {
		return nil
	}
	firstIndex := cm.cmState.log[0].Index
	if _, found := cm.storage.Get(_storageKeyLastSnapshotIndex); !found {
		return fmt.Errorf(
			"log compacted (first index %d) but lastSnapshotIndex missing in storage",
			firstIndex,
		)
	}
	if _, found := cm.storage.Get(_storageKeyLastSnapshotTerm); !found {
		return fmt.Errorf(
			"log compacted (first index %d) but lastSnapshotTerm missing in storage",
			firstIndex,
		)
	}
	return nil
}

// restoreFromSnapshotStore восстанавливает FSM из последнего снимка
// SnapshotStore и синхронизирует lastApplied/fsmAppliedIndex/commitIndex/
// lastLog* с метаданными снимка. Должен вызываться в конструкторе до запуска
// какой-либо конкурентной работы (однопоточный старт, cm.mu не требуется,
// как у restoreFromStorage). Все ошибки и нарушения инвариантов
// возвращаются вызывающему; решение о фатальности принимает вызывающий код.
func (cm *ConsensusModule) restoreFromSnapshotStore() error {
	if IsNilInterface(cm.snapshotStore) {
		return nil
	}
	snapshots, err := cm.snapshotStore.List()
	if err != nil {
		return fmt.Errorf("snapshot store List: %w", err)
	}
	if len(snapshots) == 0 {
		if cm.cmState.lastSnapshotIndex >= 0 {
			return fmt.Errorf("log compacted up to snapshot index %d but snapshot store is empty", cm.cmState.lastSnapshotIndex)
		}
		return cm.checkSnapshotLogContinuity()
	}
	latest := snapshots[0]
	if latest == nil || latest.ID == "" {
		return errors.New("snapshot store returned invalid snapshot meta")
	}
	if latest.Index < cm.cmState.lastSnapshotIndex {
		return fmt.Errorf("snapshot store is behind storage: snapshot index %d < lastSnapshotIndex %d",
			latest.Index, cm.cmState.lastSnapshotIndex)
	}
	meta, reader, err := cm.snapshotStore.Open(latest.ID)
	if err != nil {
		return fmt.Errorf("open snapshot %s: %w", latest.ID, err)
	}
	wrapped := &restoreReader{reader: reader}
	if err := cm.prepareStartupSnapshot(meta, latest); err != nil {
		return errors.Join(err, wrapped.Close())
	}
	if err := restoreFSM(cm.fsm, wrapped); err != nil {
		return fmt.Errorf("fsm restore from snapshot %s: %w", latest.ID, err)
	}
	cm.cmState.fsmAppliedIndex = meta.Index
	return nil
}

// prepareStartupSnapshot проверяет основу и сохраняет исправленные скаляры
// до необратимого Restore. Вызывается до запуска горутин.
func (cm *ConsensusModule) prepareStartupSnapshot(meta, listed *SnapshotMeta) error {
	if meta == nil || meta.ID != listed.ID || meta.Index != listed.Index || meta.Term != listed.Term ||
		meta.Index < 0 || meta.Term < 0 {
		return errors.New("snapshot metadata is inconsistent")
	}
	if meta.Index == cm.cmState.lastSnapshotIndex && meta.Term != cm.cmState.lastSnapshotTerm {
		return errors.New("snapshot term disagrees with stored boundary")
	}
	for _, entry := range cm.cmState.log {
		if entry.Index == meta.Index && entry.Term != meta.Term {
			return errors.New("snapshot term disagrees with retained boundary")
		}
	}
	if len(cm.cmState.log) > 0 && cm.cmState.log[0].Index > meta.Index+1 {
		return errors.New("gap between snapshot and log")
	}
	cfg := cm.cmState.configurations
	if len(meta.Configuration.ConfigServers) > 0 {
		if meta.ConfigIndex < 0 || meta.ConfigIndex > meta.Index {
			return errors.New("invalid snapshot configuration index")
		}
		if err := checkConfiguration(meta.Configuration); err != nil {
			return err
		}
		if err := checkRetainedSnapshotConfiguration(meta, cm.cmState.log); err != nil {
			return err
		}
		var err error
		cfg, err = snapshotConfigurations(meta, cm.cmState.log)
		if err != nil {
			return err
		}
	}
	changed := meta.Index != cm.cmState.lastSnapshotIndex
	cm.cmState.configurations = cfg
	copied := copySnapshotMeta(meta)
	cm.cmState.snapshotMeta = &copied
	cm.cmState.lastSnapshotIndex, cm.cmState.lastSnapshotTerm = meta.Index, meta.Term
	cm.cmState.commitIndex, cm.cmState.lastApplied = meta.Index, meta.Index
	if cm.cmState.lastLogIndex < meta.Index {
		cm.cmState.lastLogIndex, cm.cmState.lastLogTerm = meta.Index, meta.Term
	}
	if changed {
		cm.mu.Lock()
		defer cm.mu.Unlock()
		cm.persistToStorageLocked(persistSourceStartupRestore)
	}
	return nil
}

// checkSnapshotLogContinuity проверяет инварианты непрерывности лога
// относительно снимка. Выделена в отдельную функцию для тестирования
// fail-fast путей без завершения процесса.
func (cm *ConsensusModule) checkSnapshotLogContinuity() error {
	if len(cm.cmState.log) > 0 && cm.cmState.log[0].Index > cm.cmState.lastSnapshotIndex+1 {
		return fmt.Errorf(
			"gap between snapshot (index %d) and first log entry (index %d)",
			cm.cmState.lastSnapshotIndex, cm.cmState.log[0].Index,
		)
	}
	if cm.cmState.lastLogIndex < cm.cmState.lastSnapshotIndex {
		// Безусловная проверка, включая пустой журнал: guard выше при
		// len(log) == 0 молча пропускается. После синхронизации
		// lastLogIndex со снимком — defense-in-depth против регрессий.
		return fmt.Errorf(
			"lastLogIndex %d behind lastSnapshotIndex %d",
			cm.cmState.lastLogIndex, cm.cmState.lastSnapshotIndex,
		)
	}
	return nil
}
