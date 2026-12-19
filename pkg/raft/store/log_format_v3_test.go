package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// v2LogFixtureHex — шестнадцатеричное представление журнала версии 2,
// созданного методом FileStorage.RewriteLog. В журнале три записи —
// LogNoop с nil, LogCommand с []byte("cmd") и LogConfiguration с []byte{1, 2}.
const v2LogFixtureHex = "52414654505354000002001800000000000000005a43f8c8524c4232" +
	"0000000000000000000000fd0000000000000003b32577f30000000000000000" +
	"0000000000000000000000000100000000000000000000000000002a257f0301" +
	"010f6c6f6744617461456e76656c6f706501ff80000101010444617461011000" +
	"000003ff8000000000000000000100000000000000010000000000000000000000" +
	"000000003a257f0301010f6c6f6744617461456e76656c6f706501ff80000101" +
	"010444617461011000000013ff8001075b5d75696e74380a050003636d640000" +
	"00000000000002000000000000000102000000000000000000000000000039257f" +
	"0301010f6c6f6744617461456e76656c6f706501ff8000010101044461746101" +
	"1000000012ff8001075b5d75696e74380a0400020102000dad9936524c434d49" +
	"543200"

// v2LogFixtureSHA — контрольная сумма SHA-256 файла журнала версии 2.
const v2LogFixtureSHA = "bae917fd6db5705ea0d64b93342ac848fd0c53ee59650c791ee3b4e82d1770f2"

// v2LogFrame декодирует v2LogFixtureHex, сверяет контрольную сумму SHA-256
// и возвращает байты журнала версии 2.
func v2LogFrame(t *testing.T) []byte {
	t.Helper()
	raw, err := hex.DecodeString(v2LogFixtureHex)
	if err != nil {
		t.Fatalf("декодирование фикстуры v2: %v", err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != v2LogFixtureSHA {
		t.Fatalf("SHA-256 фикстуры v2 = %s, want %s", got, v2LogFixtureSHA)
	}
	return raw
}

// Декодер Data версии 1 отклоняет зарезервированные теги прежнего формата.
// Тег 0 обозначал интерфейс со значением nil, тег 4 — значение в формате gob.
const (
	reservedTagNil byte = 0
	reservedTagGob byte = 4
)

// dataTag возвращает тег закодированной Data.
func dataTag(t *testing.T, data []byte) byte {
	t.Helper()
	if len(data) < logDataHeaderSize || data[0] != logDataVersion {
		t.Fatalf("Data %x без заголовка версии 1", data)
	}
	return data[1]
}

// logDataTagCase — значение Data, ожидаемый тег и ожидаемое значение после
// чтения.
type logDataTagCase struct {
	name string
	typ  contract.LogType
	data []byte
	tag  byte
	want []byte
}

// logDataTagCases охватывает все поддерживаемые теги, различие между nil
// и пустым срезом, а также одинаковые данные в записях разных типов.
func logDataTagCases() []logDataTagCase {
	return []logDataTagCase{
		{"nil []byte у команды", contract.LogCommand, nil, logDataTagNilBytes, nil},
		{"nil []byte у noop", contract.LogNoop, nil, logDataTagNilBytes, nil},
		{"nil []byte у конфигурации", contract.LogConfiguration, nil, logDataTagNilBytes, nil},
		{"пустой []byte у команды", contract.LogCommand, []byte{}, logDataTagBytes, []byte{}},
		{"пустой []byte у noop", contract.LogNoop, []byte{}, logDataTagBytes, []byte{}},
		{"непустой []byte конфигурации", contract.LogConfiguration, []byte{1, 2, 3}, logDataTagBytes, []byte{1, 2, 3}},
		{"непустой []byte noop", contract.LogNoop, []byte{0}, logDataTagBytes, []byte{0}},
		{"непустой []byte команды", contract.LogCommand, []byte{0, 0xff, 7}, logDataTagCommand, []byte{0, 0xff, 7}},
	}
}

// requireSameData сравнивает значения Data с учётом различия nil []byte и
// пустого []byte.
func requireSameData(t *testing.T, got, want []byte) {
	t.Helper()
	if (got == nil) != (want == nil) || !bytes.Equal(got, want) {
		t.Fatalf("Data = %#v, want %#v", got, want)
	}
}

// TestLogDataTagsRoundTrip проверяет выбор тега при кодировании
// и восстановление значения Data с сохранением различия между nil
// и пустым срезом.
func TestLogDataTagsRoundTrip(t *testing.T) {
	for _, tc := range logDataTagCases() {
		t.Run(tc.name, func(t *testing.T) {
			encoded := encodeLogData(tc.typ, tc.data)
			if tag := dataTag(t, encoded); tag != tc.tag {
				t.Fatalf("тег = %d, want %d", tag, tc.tag)
			}
			got, err := decodeLogData(tc.typ, encoded)
			if err != nil {
				t.Fatalf("decodeLogData: %v", err)
			}
			requireSameData(t, got, tc.want)
		})
	}
}

// TestLogDataBytesAreOwned проверяет, что изменение исходного среза
// или результата декодирования не затрагивает закодированные байты Data.
func TestLogDataBytesAreOwned(t *testing.T) {
	for _, typ := range []contract.LogType{contract.LogCommand, contract.LogConfiguration} {
		source := []byte{1, 2, 3}
		encoded := encodeLogData(typ, source)
		source[0] = 0xee
		got, err := decodeLogData(typ, encoded)
		if err != nil {
			t.Fatalf("decodeLogData: %v", err)
		}
		if !bytes.Equal(got, []byte{1, 2, 3}) {
			t.Fatalf("тип %d: Data = %x после изменения входа кодировщика", typ, got)
		}
		got[1] = 0xdd
		again, err := decodeLogData(typ, encoded)
		if err != nil {
			t.Fatalf("decodeLogData: %v", err)
		}
		if !bytes.Equal(again, []byte{1, 2, 3}) {
			t.Fatalf("тип %d: изменение результата попало в закодированную Data %x", typ, again)
		}
	}
}

// TestLogDataDecodeRejects проверяет, что при нарушении формата Data
// декодер возвращает nil и ошибку. Тест охватывает неполный заголовок,
// неизвестную версию, неизвестные и зарезервированные теги и недопустимые
// сочетания тега, длины данных и типа записи.
func TestLogDataDecodeRejects(t *testing.T) {
	cases := []struct {
		name    string
		typ     contract.LogType
		data    []byte
		corrupt bool
	}{
		{"пустая Data", contract.LogCommand, nil, true},
		{"только версия", contract.LogCommand, []byte{logDataVersion}, true},
		{"версия 0", contract.LogCommand, []byte{0, logDataTagNilBytes}, true},
		{"версия 2", contract.LogCommand, []byte{2, logDataTagNilBytes}, true},
		{"неизвестный тег 5", contract.LogCommand, []byte{logDataVersion, 5}, true},
		{"неизвестный тег 255", contract.LogCommand, []byte{logDataVersion, 255, 1}, true},
		{"зарезервированный тег 0", contract.LogCommand, []byte{logDataVersion, reservedTagNil}, true},
		{"зарезервированный тег 4", contract.LogCommand, []byte{logDataVersion, reservedTagGob, 0xff}, true},
		{"лишний байт у nil []byte", contract.LogCommand, []byte{logDataVersion, logDataTagNilBytes, 0}, true},
		{"пустой тег 3", contract.LogCommand, []byte{logDataVersion, logDataTagCommand}, true},
		{"тег 3 у noop", contract.LogNoop, []byte{logDataVersion, logDataTagCommand, 'x'}, true},
		{"тег 3 у конфигурации", contract.LogConfiguration, []byte{logDataVersion, logDataTagCommand, 'x'}, true},
		{"неканонический тег 2 у команды", contract.LogCommand, []byte{logDataVersion, logDataTagBytes, 'x'}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decodeLogData(tc.typ, tc.data)
			if err == nil {
				t.Fatalf("decodeLogData принял %x как %x", tc.data, got)
			}
			if got != nil {
				t.Fatalf("вместе с ошибкой возвращено значение %#v", got)
			}
			if tc.corrupt && !errors.Is(err, errLogCorrupt) {
				t.Fatalf("ошибка %v не помечена как повреждение", err)
			}
		})
	}
}

// TestLogCommandBytesSkipGob сверяет поле Data после RewriteLog в FileStorage
// и MapStorage. За версией 1 и тегом 3 должны следовать исходные байты команды.
// Для FileStorage тест также проверяет, что повтор суффикса обходится без
// записи на диск, а его замена требует одной записи.
func TestLogCommandBytesSkipGob(t *testing.T) {
	first := []contract.LogEntry{
		{Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte("c1")},
		{Index: 2, Term: 1, Type: contract.LogCommand, Data: []byte("c2")},
	}
	conflict := []contract.LogEntry{
		{Index: 2, Term: 2, Type: contract.LogCommand, Data: []byte("c2-new")},
		{Index: 3, Term: 2, Type: contract.LogCommand, Data: []byte("c3")},
	}

	fs := newTestFileStorage(t, t.TempDir())
	fs.RewriteLog(nil)
	fs.StoreLogEntries(1, first)
	if res := fs.StoreLogEntries(1, first); res.Writes != 0 || res.BytesWritten != 0 {
		t.Fatalf("повтор суффикса записал на диск: %+v", res)
	}
	if res := fs.StoreLogEntries(2, conflict); res.Writes != 1 {
		t.Fatalf("замена суффикса: %+v, want одну запись", res)
	}
	fs.RewriteLog(append(first[:1:1], conflict...))

	ms := NewMapStorage()
	ms.RewriteLog(nil)
	ms.StoreLogEntries(1, first)
	ms.StoreLogEntries(2, conflict)
	ms.RewriteLog(append(first[:1:1], conflict...))

	want := [][]byte{[]byte("c1"), []byte("c2-new"), []byte("c3")}
	for name, entries := range map[string][]encodedLogEntry{"file": fs.journal.entries, "map": ms.logEntries} {
		if len(entries) != len(want) {
			t.Fatalf("%s: %d записей, want %d", name, len(entries), len(want))
		}
		for i, e := range entries {
			wantData := append([]byte{logDataVersion, logDataTagCommand}, want[i]...)
			if !bytes.Equal(e.data, wantData) {
				t.Fatalf("%s: Data записи %d = %x, want %x", name, e.index, e.data, wantData)
			}
		}
	}
}

// newTestFileStorage открывает хранилище в dir и завершает тест,
// если loadAll возвращает ошибку.
func newTestFileStorage(t *testing.T, dir string) *FileStorage {
	t.Helper()
	fs := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	if err := fs.loadAll(); err != nil {
		t.Fatalf("loadAll: %v", err)
	}
	return fs
}

// tagSetEntries — записи со всеми тегами Data для сверки реализаций.
func tagSetEntries() []contract.LogEntry {
	cases := logDataTagCases()
	entries := make([]contract.LogEntry, len(cases))
	for i, tc := range cases {
		entries[i] = contract.LogEntry{Index: i + 1, Term: 1, Type: tc.typ, Data: tc.data}
	}
	return entries
}

// TestFileAndMapStorageSameTags сравнивает кодирование всех поддерживаемых
// тегов Data в FileStorage и MapStorage. Результат LoadLog сверяется
// с исходными записями, в том числе после повторного открытия FileStorage.
func TestFileAndMapStorageSameTags(t *testing.T) {
	entries := tagSetEntries()
	cases := logDataTagCases()

	dir := t.TempDir()
	fs := newTestFileStorage(t, dir)
	fs.RewriteLog(entries[:1])
	fs.StoreLogEntries(2, entries[1:])
	ms := NewMapStorage()
	ms.RewriteLog(entries[:1])
	ms.StoreLogEntries(2, entries[1:])

	if len(fs.journal.entries) != len(ms.logEntries) {
		t.Fatalf("число записей file=%d map=%d", len(fs.journal.entries), len(ms.logEntries))
	}
	for i := range ms.logEntries {
		f, m := fs.journal.entries[i], ms.logEntries[i]
		if f.index != m.index || f.term != m.term || f.typ != m.typ || !bytes.Equal(f.data, m.data) {
			t.Fatalf("запись %d: file %+v, map %+v", i, f, m)
		}
		if tag := dataTag(t, m.data); tag != cases[i].tag {
			t.Fatalf("%s: тег %d, want %d", cases[i].name, tag, cases[i].tag)
		}
	}

	reopened := newTestFileStorage(t, dir)
	for name, ls := range map[string]contract.LogStorage{"file": fs, "map": ms, "reopened": reopened} {
		got, err := ls.LoadLog()
		if err != nil {
			t.Fatalf("%s: LoadLog: %v", name, err)
		}
		if len(got) != len(cases) {
			t.Fatalf("%s: %d записей, want %d", name, len(got), len(cases))
		}
		for i := range got {
			if got[i].Index != entries[i].Index || got[i].Term != 1 || got[i].Type != entries[i].Type {
				t.Fatalf("%s: служебные поля записи %d = %+v", name, i, got[i])
			}
			requireSameData(t, got[i].Data, cases[i].want)
		}
	}
}

// TestRestoredCommandBytesAreStable проверяет, что декодирование и повторное
// кодирование команды сохраняют поле Data с точностью до байта.
func TestRestoredCommandBytesAreStable(t *testing.T) {
	live := encodeLogData(contract.LogCommand, []byte("KVC1\x01\x02-same"))
	restored, err := decodeLogData(contract.LogCommand, live)
	if err != nil {
		t.Fatalf("decodeLogData: %v", err)
	}
	again := encodeLogData(contract.LogCommand, restored)
	if !bytes.Equal(live, again) {
		t.Fatalf("Data живых байтов %x и восстановленных %x различаются", live, again)
	}
}

// fileState хранит контрольную сумму SHA-256, время изменения и размер файла.
type fileState struct {
	sum   [sha256.Size]byte
	mtime int64
	size  int64
}

func readFileState(t *testing.T, path string) fileState {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("чтение %s: %v", path, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return fileState{sum: sha256.Sum256(raw), mtime: info.ModTime().UnixNano(), size: info.Size()}
}

// TestRestartedSuffixIsNoop проверяет повторную передачу совпадающего
// суффикса после перезапуска лидера. Если в журнале ведомого нет обрыва,
// файл остаётся прежним, а Writes и BytesWritten равны нулю. Изменение
// байта команды, терма или типа записи приводит к перезаписи журнала.
func TestRestartedSuffixIsNoop(t *testing.T) {
	live := []contract.LogEntry{
		{Index: 0, Term: 0, Type: contract.LogNoop, Data: nil},
		{Index: 1, Term: 1, Type: contract.LogConfiguration, Data: []byte{1, 2}},
		{Index: 2, Term: 1, Type: contract.LogCommand, Data: []byte("cmd-2")},
		{Index: 3, Term: 1, Type: contract.LogCommand, Data: []byte("cmd-3")},
	}

	// Лидер пишет живые команды и перезапускается.
	leaderDir := t.TempDir()
	leader := newTestFileStorage(t, leaderDir)
	leader.RewriteLog(live)
	restored, err := newTestFileStorage(t, leaderDir).LoadLog()
	if err != nil {
		t.Fatalf("LoadLog лидера: %v", err)
	}
	if string(restored[2].Data) != "cmd-2" {
		t.Fatalf("восстановленная команда = %x, want cmd-2", restored[2].Data)
	}

	// Ведомый получил те же записи.
	followerDir := t.TempDir()
	path := filepath.Join(followerDir, _logFileName)
	follower := newTestFileStorage(t, followerDir)
	follower.RewriteLog(live[:1])
	follower.StoreLogEntries(1, live[1:])
	state := readFileState(t, path)

	for from := 1; from <= 3; from++ {
		res := follower.StoreLogEntries(from, restored[from:])
		if res.Writes != 0 || res.BytesWritten != 0 {
			t.Fatalf("повтор суффикса с %d: %+v, want Writes=0 BytesWritten=0", from, res)
		}
	}
	if got := readFileState(t, path); got != state {
		t.Fatal("повтор совпадающего суффикса изменил файл ведомого")
	}

	// LoadLog → StoreLogEntries того же хранилища — тоже no-op.
	own, err := follower.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog ведомого: %v", err)
	}
	if res := follower.StoreLogEntries(0, own); res.Writes != 0 || res.BytesWritten != 0 {
		t.Fatalf("LoadLog→StoreLogEntries: %+v, want no-op", res)
	}

	changes := []struct {
		name   string
		mutate func(e *contract.LogEntry)
	}{
		{"байт команды", func(e *contract.LogEntry) { e.Data = []byte("cmd-X") }},
		{"терм", func(e *contract.LogEntry) { e.Term = 2 }},
		{"тип", func(e *contract.LogEntry) { e.Type = contract.LogNoop }},
	}
	for _, ch := range changes {
		t.Run(ch.name, func(t *testing.T) {
			dir := t.TempDir()
			fs := newTestFileStorage(t, dir)
			fs.RewriteLog(live)
			before := readFileState(t, filepath.Join(dir, _logFileName))
			suffix := slices.Clone(restored[3:])
			ch.mutate(&suffix[0])
			if res := fs.StoreLogEntries(3, suffix); res.Writes != 1 || res.BytesWritten == 0 {
				t.Fatalf("изменённый суффикс: %+v, want перезапись", res)
			}
			if readFileState(t, filepath.Join(dir, _logFileName)).sum == before.sum {
				t.Fatal("изменённый суффикс не изменил файл")
			}
			got, err := newTestFileStorage(t, dir).LoadLog()
			if err != nil {
				t.Fatalf("LoadLog: %v", err)
			}
			if !reflect.DeepEqual(got[3], suffix[0]) {
				t.Fatalf("запись после перезаписи = %#v, want %#v", got[3], suffix[0])
			}
		})
	}
}

// TestEncodedSuffixEqualDetectsEveryField проверяет, что при сравнении
// суффиксов учитываются индекс, терм, тип записи и байты Data.
func TestEncodedSuffixEqualDetectsEveryField(t *testing.T) {
	base, err := encodeLogEntries([]contract.LogEntry{
		{Index: 5, Term: 2, Type: contract.LogCommand, Data: []byte("abc")},
	})
	if err != nil {
		t.Fatalf("encodeLogEntries: %v", err)
	}
	if !encodedSuffixEqual(base, 0, []encodedLogEntry{{index: 5, term: 2, typ: contract.LogCommand, data: slices.Clone(base[0].data)}}) {
		t.Fatal("одинаковые записи не признаны совпадающими")
	}
	changes := map[string]encodedLogEntry{
		"индекс": {index: 6, term: 2, typ: contract.LogCommand, data: base[0].data},
		"терм":   {index: 5, term: 3, typ: contract.LogCommand, data: base[0].data},
		"тип":    {index: 5, term: 2, typ: contract.LogNoop, data: base[0].data},
	}
	for i := range base[0].data {
		data := slices.Clone(base[0].data)
		data[i] ^= 0x01
		changes["байт "+strconv.Itoa(i)] = encodedLogEntry{index: 5, term: 2, typ: contract.LogCommand, data: data}
	}
	for name, proposed := range changes {
		if encodedSuffixEqual(base, 0, []encodedLogEntry{proposed}) {
			t.Fatalf("изменение (%s) признано совпадением", name)
		}
	}
}

// TestMapStorageLogMemoryIsIndependent проверяет, что изменение исходных
// или прочитанных срезов не затрагивает журнал MapStorage. Повторное
// сохранение записей из LoadLog оставляет журнал без изменений.
func TestMapStorageLogMemoryIsIndependent(t *testing.T) {
	source := []byte("command")
	ms := NewMapStorage()
	ms.RewriteLog([]contract.LogEntry{{Index: 1, Term: 1, Type: contract.LogCommand, Data: source}})
	source[0] = 'X'

	loaded, err := ms.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	ms.StoreLogEntries(1, loaded)
	loaded[0].Data[1] = 'Y'

	again, err := ms.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if got := again[0].Data; string(got) != "command" {
		t.Fatalf("журнал MapStorage = %q, want command", got)
	}
}

// TestLoadAllRejectsLogV2Unchanged проверяет, что loadAll отклоняет журнал
// версии 2 без загрузки записей в кэш. Контрольная сумма SHA-256, размер
// и время изменения файла должны остаться прежними.
func TestLoadAllRejectsLogV2Unchanged(t *testing.T) {
	dir := t.TempDir()
	writeDatFile(t, dir, _logFileName, v2LogFrame(t))
	path := filepath.Join(dir, _logFileName)
	before := readFileState(t, path)

	fs := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	err := fs.loadAll()
	if err == nil {
		t.Fatal("loadAll принял журнал версии 2")
	}
	if !errors.Is(err, errLogCorrupt) || !strings.Contains(err.Error(), "unsupported log version 2") {
		t.Fatalf("ошибка %v не описывает версию 2", err)
	}
	if fs.journal.exists || len(fs.journal.entries) != 0 {
		t.Fatalf("после отказа журнал загружен: %+v", fs.journal)
	}
	if got := readFileState(t, path); got != before {
		t.Fatal("отказ версии 2 изменил файл")
	}
}

// TestLoadAllRejectsUnknownLogVersions проверяет, что decodeLogFile
// для формата версии 3 отклоняет заголовки с версиями 0, 1, 2, 4 и 0xffff
// даже после пересчёта CRC. Журнал версии 4 в FileStorage разбирает
// отдельная функция scanAtomicFile.
func TestLoadAllRejectsUnknownLogVersions(t *testing.T) {
	file := mustEncodeFile(t, []contract.LogEntry{{Index: 0, Term: 0, Type: contract.LogNoop}})
	for _, version := range []uint16{0, 1, 2, 4, 0xffff} {
		bad := slices.Clone(file)
		binary.BigEndian.PutUint16(bad[8:10], version)
		binary.BigEndian.PutUint32(bad[20:24], crc32.Checksum(bad[0:20], _crc32c))
		_, _, err := decodeLogFile(bad)
		requireCorruption(t, err)
		if !strings.Contains(err.Error(), "unsupported log version") {
			t.Fatalf("версия %d: ошибка %v", version, err)
		}
	}
}

// TestLogV2BatchInV3FileRejected проверяет, что decodeLogFile считает
// файл повреждённым, если за заголовком версии 3 следует пакет версии 2.
func TestLogV2BatchInV3FileRejected(t *testing.T) {
	v2 := v2LogFrame(t)
	header := encodeLogFileHeader()
	mixed := append(header[:], v2[logFileHeaderSize:]...)
	_, _, err := decodeLogFile(mixed)
	requireCorruption(t, err)
}

// TestNewFileStorageFatalOnLogV2 проверяет, что при открытии журнала версии 2
// NewFileStorage завершает процесс с сообщением о версии и сохраняет файл
// без изменений.
func TestNewFileStorageFatalOnLogV2(t *testing.T) {
	if os.Getenv("STORE_LOG_V2_HELPER") == "1" {
		NewFileStorage(os.Getenv("STORE_LOG_V2_DIR"))
		return
	}
	dir := t.TempDir()
	writeDatFile(t, dir, _logFileName, v2LogFrame(t))
	path := filepath.Join(dir, _logFileName)
	before := readFileState(t, path)

	cmd := exec.Command(os.Args[0], "-test.run=^TestNewFileStorageFatalOnLogV2$")
	cmd.Env = append(os.Environ(), "STORE_LOG_V2_HELPER=1", "STORE_LOG_V2_DIR="+dir)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("дочерний процесс завершился успешно, want отказ:\n%s", out)
	}
	if !strings.Contains(string(out), "unsupported log version 2") {
		t.Fatalf("сообщение не описывает версию 2:\n%s", out)
	}
	if got := readFileState(t, path); got != before {
		t.Fatal("отказ версии 2 изменил файл")
	}
}

// rawLogFile собирает файл версии 3 с одним пакетом, записями заданного
// типа и произвольным содержимым Data. Все контрольные суммы верны.
func rawLogFile(t *testing.T, typ contract.LogType, data ...[]byte) []byte {
	t.Helper()
	var body []byte
	for i, d := range data {
		body = append(body, buildEntryRecord(i, 1, typ, uint64(len(d)))...)
		body = append(body, d...)
	}
	header := encodeLogFileHeader()
	return append(header[:], buildLogPacket(t, body, uint64(len(data)))...)
}

// TestLoadLogRejectsBadDataTags проверяет отложенное декодирование Data
// в журнале версии 3. Если структура пакета верна, хранилище открывается
// даже при повреждённом поле Data. В этом случае LoadLog возвращает
// ошибку errLogCorrupt без записей, в том числе для тегов 0 и 4.
func TestLoadLogRejectsBadDataTags(t *testing.T) {
	cases := []struct {
		name string
		typ  contract.LogType
		data []byte
	}{
		{"неканонический тег 2 у команды", contract.LogCommand, []byte{logDataVersion, logDataTagBytes, 'x'}},
		{"неизвестный тег", contract.LogCommand, []byte{logDataVersion, 9}},
		{"неизвестная версия Data", contract.LogCommand, []byte{7, logDataTagNilBytes}},
		{"зарезервированный тег 0", contract.LogCommand, []byte{logDataVersion, reservedTagNil}},
		{"зарезервированный тег 4", contract.LogCommand, []byte{logDataVersion, reservedTagGob, 0xff, 0xff}},
		{"пустой тег 3", contract.LogCommand, []byte{logDataVersion, logDataTagCommand}},
		{"тег 3 у конфигурации", contract.LogConfiguration, []byte{logDataVersion, logDataTagCommand, 1}},
		{"Data из одного байта", contract.LogCommand, []byte{logDataVersion}},
		{"пустая Data", contract.LogCommand, []byte{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			file := rawLogFile(t, tc.typ, []byte{logDataVersion, logDataTagNilBytes}, tc.data)
			writeDatFile(t, dir, _logFileName, file)
			fs := newTestFileStorage(t, dir)
			got, err := fs.LoadLog()
			if err == nil || !errors.Is(err, errLogCorrupt) {
				t.Fatalf("LoadLog = %#v, %v; want ошибку повреждения", got, err)
			}
			if got != nil {
				t.Fatalf("вместе с ошибкой возвращены записи %#v", got)
			}
			_, _, err = decodeLogFile(file)
			requireCorruption(t, err)
		})
	}
}

// TestLogV3CorruptTagByteFailsCRC проверяет, что изменение тега без
// пересчёта CRC приводит к ошибке повреждения пакета уже при загрузке файла.
func TestLogV3CorruptTagByteFailsCRC(t *testing.T) {
	dir := t.TempDir()
	fs := newTestFileStorage(t, dir)
	fs.RewriteLog([]contract.LogEntry{{Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte("cmd")}})
	raw := readDatFile(t, dir, _logKey)
	tagOffset := logFileHeaderSize + logBatchHeaderSize + logEntryHeaderSize + 1
	if raw[tagOffset] != logDataTagCommand {
		t.Fatalf("байт %d = %d, want тег 3", tagOffset, raw[tagOffset])
	}
	raw[tagOffset] = logDataTagBytes
	writeDatFile(t, dir, _logFileName, raw)
	if err := loadAllWithDefaultSeams(dir); err == nil || !errors.Is(err, errLogCorrupt) {
		t.Fatalf("loadAll = %v, want повреждение", err)
	}
}
