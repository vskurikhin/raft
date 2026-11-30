package store

// Кандидатные измерительные пути (REV-040): тестовые копии production-пути
// с единственным отличием — выбранный бинарный кодек. R-поле журнала — CFC1
// (encodeWALConfig1025/decodeWALConfig1025, walBuildCFC1), метаданные
// снимка — SMD1, конфигурационные Data — CFC1. Карта соответствия копий
// production-функциям — в revision-REV-037-044/stop-a (equivalence-cand.md).
import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// candEncodePacket — копия encodeAtomicPacket (atomic_format.go:39);
// отличие: SnapshotConfiguration кодируется CFC1, не gob.
func candEncodePacket(kind byte, state contract.PersistentState, entries []encodedLogEntry) ([]byte, error) {
	var config bytes.Buffer
	if state.SnapshotID != "" {
		encoded, err := encodeWALConfig1025(walBuildCFC1, state.SnapshotConfiguration)
		if err != nil {
			return nil, err
		}
		config.Write(encoded)
	}
	if uint64(len(state.SnapshotID)) > math.MaxUint32 {
		return nil, fmt.Errorf("snapshot ID too long")
	}
	body := new(bytes.Buffer)
	fields := []int{state.CurrentTerm, state.VotedFor, state.LastSnapshotIndex, state.LastSnapshotTerm}
	for _, value := range fields {
		if err := binary.Write(body, binary.BigEndian, int64(value)); err != nil {
			return nil, err
		}
	}
	if err := binary.Write(body, binary.BigEndian, uint32(len(state.SnapshotID))); err != nil {
		return nil, err
	}
	if _, err := body.WriteString(state.SnapshotID); err != nil {
		return nil, err
	}
	if err := binary.Write(body, binary.BigEndian, int64(state.SnapshotConfigIndex)); err != nil {
		return nil, err
	}
	if err := binary.Write(body, binary.BigEndian, uint64(config.Len())); err != nil {
		return nil, err
	}
	if _, err := body.Write(config.Bytes()); err != nil {
		return nil, err
	}
	if _, err := body.Write(encodeLogBodyEncoded(entries)); err != nil {
		return nil, err
	}
	return encodeAtomicPacketShell(kind, body.Bytes(), uint64(len(entries)))
}

// encodeAtomicPacketShell — заголовок/итоговая часть encodeAtomicPacket.
func encodeAtomicPacketShell(kind byte, body []byte, count uint64) ([]byte, error) {
	header := encodeLogBatchHeader(uint64(len(body)), count)
	copy(header[:4], "RLB4")
	header[4] = kind
	sum := crc32.Checksum(header[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:])
	binary.BigEndian.PutUint32(header[24:28], sum)
	footer := encodeLogFooter(header[:], body)
	copy(footer[4:], "RLCMIT4\x00")
	packet := append(header[:], body...)
	return append(packet, footer[:]...), nil
}

// candDecodeBody — копия decodeAtomicBody (atomic_format.go:86); отличие:
// поле R читается CFC1 (точный префикс, без хвоста).
func candDecodeBody(body []byte, count uint64) (contract.PersistentState, []encodedLogEntry, error) {
	var state contract.PersistentState
	if len(body) < 52 {
		return state, nil, fmt.Errorf("short atomic state")
	}
	fields := []*int{&state.CurrentTerm, &state.VotedFor, &state.LastSnapshotIndex, &state.LastSnapshotTerm}
	for i, field := range fields {
		value := int64(binary.BigEndian.Uint64(body[i*8:]))
		if value < int64(math.MinInt) || value > int64(math.MaxInt) {
			return state, nil, fmt.Errorf("scalar exceeds platform range")
		}
		*field = int(value)
	}
	idLength := uint64(binary.BigEndian.Uint32(body[32:36]))
	body = body[36:]
	if idLength > uint64(len(body)-16) {
		return state, nil, fmt.Errorf("snapshot ID length")
	}
	state.SnapshotID = string(body[:int(idLength)])
	body = body[int(idLength):]
	index := int64(binary.BigEndian.Uint64(body[:8]))
	configLength := binary.BigEndian.Uint64(body[8:16])
	body = body[16:]
	if index < int64(math.MinInt) || index > int64(math.MaxInt) || configLength > uint64(len(body)) {
		return state, nil, fmt.Errorf("snapshot configuration length/index")
	}
	state.SnapshotConfigIndex = int(index)
	if configLength > 0 {
		cfg, err := decodeWALConfig1025(walBuildCFC1, body[:int(configLength)])
		if err != nil {
			return state, nil, err
		}
		state.SnapshotConfiguration = cfg
	} else if state.SnapshotID != "" {
		return state, nil, fmt.Errorf("missing configuration")
	}
	if state.SnapshotID == "" && configLength != 0 {
		return state, nil, fmt.Errorf("unexpected configuration")
	}
	body = body[int(configLength):]
	if count > uint64(len(body)/logEntryHeaderSize) {
		return state, nil, fmt.Errorf("entry count")
	}
	raw, err := parseLogBody(body, count)
	if err != nil {
		return state, nil, err
	}
	entries := make([]encodedLogEntry, len(raw))
	for i, entry := range raw {
		entries[i] = encodedLogEntry{index: entry.index, term: entry.term, typ: entry.typ, data: bytes.Clone(entry.data)}
	}
	return state, entries, nil
}

// candStoreBase — копия base-ветки writeAtomicLocked (atomic_storage.go:223);
// отличие: пакет строится candEncodePacket (CFC1-R).
func candStoreBase(dir string, ws writeSeam, state contract.PersistentState, entries []encodedLogEntry) (int, error) {
	packet, err := candEncodePacket(atomicBase, state, entries)
	if err != nil {
		return 0, err
	}
	path := filepath.Join(dir, _logFileName)
	tmp := path + _tmpFileSuffix
	f, err := ws.createTmp(dir, tmp)
	if err != nil {
		return 0, err
	}
	if err := ws.writeHeader(f, encodeAtomicHeader()); err != nil {
		return 0, errors.Join(err, ws.closeFile(f))
	}
	if err := ws.writePayload(f, packet); err != nil {
		return 0, errors.Join(err, ws.closeFile(f))
	}
	if err := ws.syncFile(f); err != nil {
		return 0, errors.Join(err, ws.closeFile(f))
	}
	if err := ws.closeFile(f); err != nil {
		return 0, err
	}
	if err := ws.rename(dir, tmp, path); err != nil {
		return 0, fmt.Errorf("publish atomic log: %w", err)
	}
	if err := ws.syncDir(dir); err != nil {
		return 0, err
	}
	return len(packet), nil
}

// candLoadFile — копия последовательности base-пакета scanAtomicFile
// (atomic_format.go:146); отличие: тело читается candDecodeBody (CFC1-R).
func candLoadFile(dir string) (contract.PersistentState, []encodedLogEntry, error) {
	data, err := readUpgradeFile(filepath.Join(dir, _logFileName))
	if err != nil {
		return contract.PersistentState{}, nil, err
	}
	if len(data) < logFileHeaderSize {
		return contract.PersistentState{}, nil, fmt.Errorf("short atomic header")
	}
	if binary.BigEndian.Uint16(data[8:10]) != 4 {
		return contract.PersistentState{}, nil, fmt.Errorf("unsupported atomic version")
	}
	kind, body, count, total, err := readAtomicPacket(data[logFileHeaderSize:])
	if err != nil {
		return contract.PersistentState{}, nil, err
	}
	if kind != atomicBase {
		return contract.PersistentState{}, nil, fmt.Errorf("cand scan supports a single base packet")
	}
	state, entries, err := candDecodeBody(body, count)
	if err != nil {
		return contract.PersistentState{}, nil, err
	}
	if err := validateAtomicState(state, entries); err != nil {
		return contract.PersistentState{}, nil, err
	}
	if total+logFileHeaderSize != len(data) {
		return contract.PersistentState{}, nil, fmt.Errorf("cand log has trailing data")
	}
	return state, entries, nil
}

// candEntries — копия decodeCachedEntries; конфигурационные Data остаются
// CFC1-bytes и проверяются candCheckConfigurations.
func candEntries(entries []encodedLogEntry) ([]contract.LogEntry, error) {
	out := make([]contract.LogEntry, len(entries))
	for i := range entries {
		entry := &entries[i]
		out[i] = contract.LogEntry{Index: entry.index, Term: entry.term, Type: entry.typ, Data: bytes.Clone(entry.data)}
	}
	return out, nil
}

func candCheckConfigurations(entries []contract.LogEntry) error {
	for _, entry := range entries {
		if entry.Type != contract.LogConfiguration {
			continue
		}
		cfg, err := decodeWALConfig1025(walBuildCFC1, entry.Data)
		if err != nil {
			return err
		}
		if err := validateStateConfiguration(cfg); err != nil {
			return err
		}
	}
	return nil
}

// candPublishSnapshot — копия последовательности FileSnapshot.createLocked +
// FileSnapshotSink.Close (file_snapshot_store.go:118, file_snapshot_sink.go:55);
// отличие: meta.dat пишется SMD1 (smd1Encode), не gob writeMeta.
func candPublishSnapshot(storePath string, ops snapshotFileOps, index, term int, cfg contract.Configuration, body []byte) (string, error) {
	snapDir := filepath.Join(storePath, _snapshotsSubdir)
	if err := ops.mkdirAll(snapDir, 0o700); err != nil {
		return "", err
	}
	stamp := timeNowUnixMilli()
	name := snapshotName(term, index, stamp)
	final := filepath.Join(snapDir, name)
	tmp := final + _tmpSuffix
	if err := ops.mkdir(tmp, 0o700); err != nil {
		return "", err
	}
	fh, err := ops.create(filepath.Join(tmp, _stateFileName))
	if err != nil {
		return "", err
	}
	if _, err := ops.write(fh, body); err != nil {
		return "", errors.Join(err, ops.closeFile(fh))
	}
	if err := errors.Join(ops.syncFile(fh), ops.closeFile(fh)); err != nil {
		return "", err
	}
	stateHash := crc32.NewIEEE()
	_, _ = stateHash.Write(body)
	meta := &fileSnapshotMeta{SnapshotMeta: contract.SnapshotMeta{
		Version: 3, ID: name, Index: index, Term: term, ConfigIndex: 0,
		Configuration: cfg, Size: int64(len(body)),
	}}
	meta.CRC = stateHash.Sum(nil)
	raw, err := smd1Encode(meta)
	if err != nil {
		return "", err
	}
	mh, err := ops.create(filepath.Join(tmp, _metaFileName))
	if err != nil {
		return "", err
	}
	if _, err := ops.write(mh, raw); err != nil {
		return "", errors.Join(err, ops.closeFile(mh))
	}
	if err := errors.Join(ops.syncFile(mh), ops.closeFile(mh)); err != nil {
		return "", err
	}
	if err := ops.syncDir(tmp); err != nil {
		return "", err
	}
	if err := ops.rename(tmp, final); err != nil {
		return "", err
	}
	if err := ops.syncDir(snapDir); err != nil {
		return "", err
	}
	return name, ops.syncDir(storePath)
}

// candInspectSource — копия InspectRecoverySource (recovery_source.go:20);
// отличия: журнал candLoadFile (CFC1-R), конфигурации CFC1, meta SMD1.
func candInspectSource(dir string) (contract.RecoverySet, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	state, encoded, err := candLoadFile(dir)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	entries, err := candEntries(encoded)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	if err := candCheckConfigurations(entries); err != nil {
		return contract.RecoverySet{}, err
	}
	set := contract.RecoverySet{
		Directory: dir, State: clonePersistentState(state), Entries: entries, Files: make(map[string]string),
	}
	raw, err := readUpgradeFile(filepath.Join(dir, _logFileName))
	if err != nil {
		return contract.RecoverySet{}, err
	}
	set.Files[_logFileName] = recoveryHash(raw)
	if state.SnapshotID != "" {
		if err := candInspectSnapshot(&set); err != nil {
			return contract.RecoverySet{}, err
		}
	}
	state2, encoded2, err := candLoadFile(dir)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	if !reflect.DeepEqual(state, state2) || !reflect.DeepEqual(encoded, encoded2) {
		return contract.RecoverySet{}, fmt.Errorf("recovery source changed during inspection")
	}
	for name, want := range set.Files {
		data, err := readUpgradeFile(filepath.Join(dir, name))
		if err != nil {
			return contract.RecoverySet{}, err
		}
		if recoveryHash(data) != want {
			return contract.RecoverySet{}, fmt.Errorf("recovery source bytes changed during inspection")
		}
	}
	return set, nil
}

// candInspectSnapshot — копия inspectRecoverySnapshot (recovery_source.go:97);
// отличие: meta читается SMD1 (smd1Decode), остальное — production-шаги.
func candInspectSnapshot(set *contract.RecoverySet) error {
	id := set.State.SnapshotID
	if filepath.Base(id) != id || id == "." || id == ".." {
		return fmt.Errorf("invalid recovery snapshot ID")
	}
	path := filepath.Join(set.Directory, _snapshotsSubdir)
	raw, err := readUpgradeFile(filepath.Join(path, id, _metaFileName))
	if err != nil {
		return err
	}
	disk, err := smd1Decode(raw, id)
	if err != nil {
		return err
	}
	s := set.State
	if disk.Index != s.LastSnapshotIndex || disk.Term != s.LastSnapshotTerm ||
		disk.ConfigIndex != s.SnapshotConfigIndex || !reflect.DeepEqual(disk.Configuration, s.SnapshotConfiguration) {
		return fmt.Errorf("recovery snapshot does not match WAL")
	}
	// Копия readUpgradeSnapshot без повторного gob-readMeta: тело читается
	// напрямую и сверяется Size/CRC с SMD1-метаданными.
	data, err := readUpgradeFile(filepath.Join(path, id, _stateFileName))
	if err != nil {
		return err
	}
	if disk.Size != int64(len(data)) || crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(disk.CRC) {
		return fmt.Errorf("cand snapshot body mismatch")
	}
	set.Snapshot = &disk.SnapshotMeta
	set.Files[filepath.Join(_snapshotsSubdir, id, _metaFileName)] = recoveryHash(raw)
	set.Files[filepath.Join(_snapshotsSubdir, id, _stateFileName)] = recoveryHash(data)
	return nil
}

// candLoadStateFor — LoadState-замена для cand-пути (R→CFC1): копия
// семантики NewFileStorage(dir).LoadState на cand-читателе.
func candLoadState(dir string) (contract.PersistentState, []contract.LogEntry, error) {
	state, encoded, err := candLoadFile(dir)
	if err != nil {
		return state, nil, err
	}
	entries, err := candEntries(encoded)
	if err != nil {
		return state, nil, err
	}
	return state, entries, nil
}

// Точки кандидатных читателей для replacement-реплики (REV-040): копия
// codec1025_replacement_copy_test.go вызывает эти переменные; cand-вариант
// подменяет их, а fixture готовится кандидатными писателями.
var (
	repDecodeConfig  = raftDecodeConfiguration
	repInspectSource = InspectRecoverySource
	repLoadState     = func(dir string) error {
		_, _, err := NewFileStorage(dir).LoadState()
		return err
	}
)

// candFixtureWriters готовит данные replacement-fixture кандидатными
// писателями (REV-040): снимок SMD1, v4-журнал CFC1-R, конфигурационные
// Data — CFC1. Вызывается вместо production-писателей при variant=cand.
func candReplacementData(t *testing.T, f *replacementFixture1025, base, xRepl contract.Configuration, configDataCFC1 []byte, body []byte) {
	t.Helper()
	t.Helper()
	name, err := candPublishSnapshot(f.source, defaultSnapshotFileOps(), 10, 2, base, body)
	if err != nil {
		t.Fatalf("candPublishSnapshot: %v", err)
	}
	entries := []contract.LogEntry{{Index: 11, Term: 2, Type: contract.LogConfiguration, Data: configDataCFC1}}
	cmd := c1025Cmd128KVC1(t)
	for i := 12; i <= 1034; i++ {
		entries = append(entries, contract.LogEntry{Index: i, Term: 2, Type: contract.LogCommand, Data: cmd})
	}
	state := contract.PersistentState{CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: name, SnapshotConfigIndex: 0, SnapshotConfiguration: base}
	if _, err := candStoreBase(f.source, defaultWriteSeam(), state, encodedFromContract(entries)); err != nil {
		t.Fatalf("candStoreBase: %v", err)
	}
}

// encodedFromContract конвертирует записи контракта в кодируемую форму.
func encodedFromContract(entries []contract.LogEntry) []encodedLogEntry {
	out := make([]encodedLogEntry, len(entries))
	for i := range entries {
		out[i] = encodedLogEntry{index: entries[i].Index, term: entries[i].Term, typ: entries[i].Type, data: entries[i].Data}
	}
	return out
}

// timeNowUnixMilli изолирует время для имени снимка (копия поведения Create).
func timeNowUnixMilli() int64 { return time.Now().UnixMilli() }

// scalarFieldValue — значение скалярного поля по ключу (для GSI1-кодека).
func scalarFieldValue(st contract.PersistentState, key string) int {
	switch key {
	case stateTermKey:
		return st.CurrentTerm
	case stateVoteKey:
		return st.VotedFor
	case stateSnapshotIndexKey:
		return st.LastSnapshotIndex
	case stateSnapshotTermKey:
		return st.LastSnapshotTerm
	}
	return 0
}

// candReapKeep — копия ReapSnapshots(keep) для SMD1-набора: чтение meta
// через smd1Decode, удаление неактивных, syncDir.
func candReapKeep(storePath string, keep string) error {
	ops := defaultSnapshotFileOps()
	dir := filepath.Join(storePath, _snapshotsSubdir)
	entries, err := ops.readDir(dir)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		raw, err := readUpgradeFile(filepath.Join(dir, e.Name(), _metaFileName))
		if err != nil {
			return err
		}
		meta, err := smd1Decode(raw, e.Name())
		if err != nil {
			return err
		}
		ids = append(ids, meta.ID)
	}
	sortStringsDesc(ids)
	for _, id := range ids {
		if id == keep {
			continue
		}
		if err := ops.removeAll(filepath.Join(dir, id)); err != nil {
			return err
		}
	}
	return ops.syncDir(dir)
}

func sortStringsDesc(items []string) {
	for i := 1; i < len(items); i++ {
		for j := i; j > 0 && items[j] > items[j-1]; j-- {
			items[j], items[j-1] = items[j-1], items[j]
		}
	}
}

// mustCFC1 кодирует конфигурацию CFC1 для cand-данных.
func mustCFC1(t *testing.T, cfg contract.Configuration) []byte {
	t.Helper()
	raw, err := encodeWALConfig1025(walBuildCFC1, cfg)
	if err != nil {
		t.Fatalf("cfc1Encode: %v", err)
	}
	return raw
}

// candSnapshotID возвращает единственный идентификатор снимка каталога.
func candSnapshotID(t *testing.T, storePath string) string {
	t.Helper()
	entries, err := defaultSnapshotFileOps().readDir(filepath.Join(storePath, _snapshotsSubdir))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			return e.Name()
		}
	}
	t.Fatal("no cand snapshot published")
	return ""
}

// candUpgradeV3 — копия upgradeStorage (upgrade_storage.go:60) с единственным
// отличием: финальный base-пакет журнала v4 пишется candStoreBase (CFC1-R);
// чтение источника, закрепление и резервная копия — production-шаги.
func candUpgradeV3(dir string, snapshots contract.SnapshotStore, write writeSeam) error {
	fs := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := fs.loadAll(); err != nil {
		return err
	}
	if !fs.journal.exists {
		return fmt.Errorf("legacy log.dat is missing")
	}
	parents, err := storageParents(dir)
	if err != nil {
		return err
	}
	fs.parents = parents
	if fs.atomic {
		_, _, err := fs.LoadState()
		return err
	}
	source, err := readUpgradeSource(fs, snapshots)
	if err != nil {
		return err
	}
	check := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := check.loadAll(); err != nil {
		return err
	}
	again, err := readUpgradeSource(check, snapshots)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(source, again) {
		return fmt.Errorf("migration source changed")
	}
	if err := anchorUpgradeSnapshot(dir, source, write); err != nil {
		return err
	}
	for _, parent := range parents {
		if err := write.syncDir(parent); err != nil {
			return err
		}
	}
	if err := createUpgradeBackup(dir, source, write); err != nil {
		return err
	}
	_, err = candStoreBase(dir, write, source.state, source.entries)
	return err
}

// raftDecodeConfiguration — прямая ссылка для base-хука.
func raftDecodeConfiguration(data []byte) (raft.Configuration, error) {
	return raft.DecodeConfiguration(data)
}

// candDecodeConfiguration — CFC1-декод конфигурационных Data.
func candDecodeConfiguration(data []byte) (raft.Configuration, error) {
	return decodeWALConfig1025(walBuildCFC1, data)
}

// candReplacementFixture переписывает источник base-fixture кандидатными
// писателями (SMD1/CFC1) и переключает хуки реплики цепочки на cand-читатели.
func candReplacementFixture(t *testing.T, f *replacementFixture1025) (restore func()) {
	t.Helper()
	a := c1025Anchors["Q1000"]
	base := c1025Config(c1025QServers(a.comp, a.n, a.cls))
	if err := os.RemoveAll(f.source); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(f.source, 0o700); err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte{'s'}, 64<<10)
	cfgCFC1 := mustCFC1(t, f.xRepl)
	candReplacementData(t, f, base, f.xRepl, cfgCFC1, body)
	set, err := candInspectSource(f.source)
	if err != nil {
		t.Fatalf("candInspectSource: %v", err)
	}
	manifest := raft.RecoveryManifest{
		Version: 1, RequestID: "codec1025", SourceID: 1, ReplacementID: a.n + 1,
		ProgramRevision: "task-1025-1-fixture", CreatedUTC: time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC),
		Source: set, FirstLogIndex: 11, LastLogIndex: 1034,
		Checkpoint: raft.RecoveryStatus{Role: raft.Leader.String(), Term: 3, CommitIndex: 1034, AppliedIndex: 1034,
			Committed: f.xRepl, Latest: f.xRepl, CommittedIndex: 11, LatestIndex: 11},
	}
	raw := c1025WriteJSON(t, f.manifest, &manifest)
	f.inventory.ManifestSHA256 = replacementHash(raw)
	c1025WriteJSON(t, f.invPath, &f.inventory)
	prevInspect, prevLoad, prevDecode := repInspectSource, repLoadState, repDecodeConfig
	repInspectSource = candInspectSource
	repLoadState = func(dir string) error {
		_, _, err := candLoadState(dir)
		return err
	}
	repDecodeConfig = candDecodeConfiguration
	return func() {
		repInspectSource, repLoadState, repDecodeConfig = prevInspect, prevLoad, prevDecode
	}
}
