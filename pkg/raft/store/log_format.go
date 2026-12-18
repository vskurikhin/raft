package store

// Файл пакетного журнала версии 3. Формат состоит из неизменяемого
// заголовка файла и последовательности пакетов; все многобайтовые
// числовые поля заголовков записаны в порядке big-endian, контрольная
// сумма — CRC-32C. От версии 2 отличаются номер версии, сигнатуры пакета
// и footer и представление Data.
//
//	заголовок файла, 24 байта:
//	  0..7   magic = "RAFTPST\0"
//	  8..9   version = 3 (uint16)
//	  10..11 headerSize = 24 (uint16)
//	  12..19 reserved = 0 (8 байт)
//	  20..23 CRC-32C байт 0..19
//	пакет: заголовок 32 байта, тело и footer 12 байт
//	  заголовок пакета, 32 байта:
//	    0..3   magic = "RLB3"
//	    4..7   reserved = 0
//	    8..15  bodyLength (uint64)
//	    16..23 entryCount (uint64)
//	    24..27 CRC-32C(байты 0..23 || байты 28..31)
//	    28..31 reserved = 0
//	  тело: entryCount записей по 32 байта плюс Data:
//	    index int64 | term int64 | type uint8 | reserved[7]=0 |
//	    dataLength uint64 | data
//	  footer, 12 байт:
//	    CRC-32C(весь заголовок пакета 32 байта || тело) uint32 |
//	    marker[8] = "RLCMIT3\0"
//
// Data версии 1: version uint8 = 1, tag uint8, затем payload; длину payload
// задаёт dataLength записи. Поддерживаются только байтовые теги:
//
//	1 — nil []byte, payload пуст;
//	2 — не-nil []byte (в том числе пустой); непустой — только у записей,
//	    отличных от LogCommand;
//	3 — непустые байты команды записи LogCommand.
//
// Теги 0 и 4 зарезервированы историческим форматом и отвергаются: encoder
// их не пишет, декодер считает повреждением.
//
// Кодирование каноническое: одно и то же значение с тем же типом записи
// всегда даёт одни и те же байты, поэтому живые и восстановленные байты
// команды сравниваются побайтово. Тип записи хранится в заголовке записи
// и при чтении Data проверяется. Байты тега 3 store не разбирает: их
// формат проверяет FSM приложения. Кодек не выполняет ввода-вывода и не
// зависит от корневого пакета или пакета kvservice.
//
// CRC-32C — полином Кастаньоли:
// f(x) = x³² + x²⁸ + x²⁷ + x²⁶ + x²⁵ + x²³ + x²² + x²⁰ + x¹⁹ + x¹⁸ + x¹⁴ + x¹³ + x¹¹ + x¹⁰ + x⁹ + x⁸ + x⁶ + 1

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"slices"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	// logFileHeaderSize — размер неизменяемого заголовка файла журнала.
	logFileHeaderSize = 24

	// logBatchHeaderSize — размер заголовка пакета.
	logBatchHeaderSize = 32

	// logEntryHeaderSize — размер служебных полей записи без Data.
	logEntryHeaderSize = 32

	// logFooterSize — размер завершающего блока пакета с CRC и маркером конца.
	logFooterSize = 12

	// logFileVersion — версия формата журнала.
	logFileVersion uint16 = 3

	// logDataVersion — версия представления Data внутри записи.
	logDataVersion byte = 1

	// logDataHeaderSize — размер заголовка Data в байтах. Первый байт
	// задаёт версию, второй — тег.
	logDataHeaderSize = 2
)

// Теги Data версии 1. Теги 0 и 4 зарезервированы и не поддерживаются.
const (
	// logDataTagNilBytes обозначает срез со значением nil.
	logDataTagNilBytes byte = 1

	// logDataTagBytes обозначает срез, отличный от nil. Для LogCommand
	// этот тег допустим только при нулевой длине среза.
	logDataTagBytes byte = 2

	// logDataTagCommand обозначает непустые данные команды LogCommand.
	logDataTagCommand byte = 3
)

// logFileMagic — сигнатура заголовка файла: "RAFTPST" и завершающий ноль.
var logFileMagic = [8]byte{'R', 'A', 'F', 'T', 'P', 'S', 'T', 0x00}

// logBatchMagic — сигнатура заголовка пакета.
var logBatchMagic = [4]byte{'R', 'L', 'B', '3'}

// logCommitMarker — маркер конца пакета: "RLCMIT3" и завершающий ноль.
// Смысл слова COMMIT в маркере не связан с индексом фиксации Raft.
var logCommitMarker = [8]byte{'R', 'L', 'C', 'M', 'I', 'T', '3', 0x00}

var (
	// errLogCorrupt — маркерная ошибка повреждения журнала. Сюда относятся
	// неверные сигнатуры, версия, зарезервированные поля и контрольные суммы,
	// несогласованные длины и число записей, разрыв индексов, недопустимый
	// тип записи и недекодируемая Data.
	errLogCorrupt = errors.New("log corruption")

	// errLogIncomplete означает, что пакет оборвался в заголовке, теле
	// или завершающем блоке. В конце файла такой обрыв допустим,
	// если перед ним есть хотя бы один полный пакет.
	errLogIncomplete = errors.New("incomplete log batch")
)

// logPacketClass обозначает результат разбора одного пакета.
type logPacketClass int

const (
	// logPacketComplete — пакет разобран и проверен целиком.
	logPacketComplete logPacketClass = iota

	// logPacketIncompleteTail обозначает обрыв пакета в конце файла.
	logPacketIncompleteTail

	// logPacketCorrupt обозначает нарушение формата пакета.
	logPacketCorrupt
)

// logEntryRaw хранит разобранные служебные поля записи. Срез data
// ссылается на закодированные байты Data в исходном буфере файла.
type logEntryRaw struct {
	index int
	term  int
	typ   contract.LogType
	data  []byte
}

// logFileScan — результат структурного разбора файла журнала.
type logFileScan struct {
	// entries — записи всех целых пакетов.
	entries []logEntryRaw

	// validEnd — граница валидного префикса в файле (в байтах).
	// Если файл заканчивается ровно на границе пакета, validEnd == len(file).
	// Иначе validEnd указывает на начало неполного пакета, который не был включён в entries.
	// Это значение позволяет безопасно обрезать файл или продолжить чтение.
	validEnd int

	// tail — признак отброшенного неполного последнего пакета.
	tail bool
}

// encodeLogFileHeader возвращает неизменяемый 24-байтовый заголовок файла
// журнала. Заголовок не зависит от содержимого и никогда не перезаписывается
// после публикации файла.
func encodeLogFileHeader() [logFileHeaderSize]byte {
	var header [logFileHeaderSize]byte
	copy(header[0:8], logFileMagic[:])
	binary.BigEndian.PutUint16(header[8:10], logFileVersion)
	binary.BigEndian.PutUint16(header[10:12], logFileHeaderSize)
	// Байты 12..19 — зарезервированное поле, остаётся нулевым.
	binary.BigEndian.PutUint32(header[20:24], crc32.Checksum(header[0:20], _crc32c))
	return header
}

// encodeLogBatch проверяет записи до кодирования Data и собирает пакет
// из заголовка, тела с записями и завершающего блока.
func encodeLogBatch(entries []contract.LogEntry) ([]byte, error) {
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return nil, err
	}
	return encodeLogBatchEncoded(encoded), nil
}

// encodeLogFile собирает файл журнала из заголовка и одного пакета.
// Если записей нет, за заголовком следует пустой пакет.
func encodeLogFile(entries []contract.LogEntry) ([]byte, error) {
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return nil, err
	}
	return encodeLogFileEncoded(encoded), nil
}

// encodedLogEntry хранит запись журнала с закодированным полем Data.
// При повторной сборке пакета хранилище использует готовые байты из кэша.
type encodedLogEntry struct {
	index int
	term  int
	typ   contract.LogType
	data  []byte
}

// encodeLogEntries сначала проверяет все записи, затем выделяет память
// для результата и кодирует поле Data с учётом типа каждой записи.
func encodeLogEntries(entries []contract.LogEntry) ([]encodedLogEntry, error) {
	if err := checkLogEntries(entries); err != nil {
		return nil, err
	}
	encoded := make([]encodedLogEntry, len(entries))
	for i := range entries {
		entry := &entries[i]
		encoded[i] = encodedLogEntry{
			index: entry.Index,
			term:  entry.Term,
			typ:   entry.Type,
			data:  encodeLogData(entry.Type, entry.Data),
		}
	}
	return encoded, nil
}

// encodeLogBatchEncoded собирает полный пакет из записей с готовой Data.
// Вызывающий обязан заранее проверить записи: индексы идут подряд, тип и
// длины допустимы.
func encodeLogBatchEncoded(entries []encodedLogEntry) []byte {
	body := encodeLogBodyEncoded(entries)
	header := encodeLogBatchHeader(uint64(len(body)), uint64(len(entries)))
	footer := encodeLogFooter(header[:], body)
	packet := make([]byte, 0, logBatchHeaderSize+len(body)+logFooterSize)
	packet = append(packet, header[:]...)
	packet = append(packet, body...)
	packet = append(packet, footer[:]...)
	return packet
}

// encodeLogFileEncoded собирает файл журнала из заголовка и одного пакета
// записей с готовой Data.
func encodeLogFileEncoded(entries []encodedLogEntry) []byte {
	header := encodeLogFileHeader()
	packet := encodeLogBatchEncoded(entries)
	file := make([]byte, 0, len(header)+len(packet))
	file = append(file, header[:]...)
	file = append(file, packet...)
	return file
}

// encodeLogBatchHeader собирает заголовок пакета: сигнатуру, нулевые
// зарезервированные поля, длину тела, число записей и CRC байт 0..23 и
// 28..31.
func encodeLogBatchHeader(bodyLength, entryCount uint64) [logBatchHeaderSize]byte {
	var header [logBatchHeaderSize]byte
	copy(header[0:4], logBatchMagic[:])
	// Байты 4..7 — зарезервированное поле, остаётся нулевым.
	binary.BigEndian.PutUint64(header[8:16], bodyLength)
	binary.BigEndian.PutUint64(header[16:24], entryCount)
	// Байты 28..31 — зарезервированное поле, остаётся нулевым.
	sum := crc32.Checksum(header[0:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:32])
	binary.BigEndian.PutUint32(header[24:28], sum)
	return header
}

// encodeLogBodyEncoded собирает тело пакета. Для каждой записи за 32 байтами
// служебных полей следуют закодированные байты Data.
func encodeLogBodyEncoded(entries []encodedLogEntry) []byte {
	size := 0
	for i := range entries {
		size += logEntryHeaderSize + len(entries[i].data)
	}
	body := make([]byte, 0, size)
	for i := range entries {
		entry := &entries[i]
		var record [logEntryHeaderSize]byte
		binary.BigEndian.PutUint64(record[0:8], uint64(entry.index))
		binary.BigEndian.PutUint64(record[8:16], uint64(entry.term))
		record[16] = byte(entry.typ)
		// Байты 17..23 — зарезервированное поле, остаётся нулевым.
		binary.BigEndian.PutUint64(record[24:32], uint64(len(entry.data)))
		body = append(body, record[:]...)
		body = append(body, entry.data...)
	}
	return body
}

// encodeLogFooter собирает завершающий блок пакета. Первые 4 байта
// содержат CRC-32C всего заголовка и тела, следующие 8 — маркер конца.
func encodeLogFooter(header, body []byte) [logFooterSize]byte {
	var footer [logFooterSize]byte
	sum := crc32.Checksum(header, _crc32c)
	sum = crc32.Update(sum, _crc32c, body)
	binary.BigEndian.PutUint32(footer[0:4], sum)
	copy(footer[4:12], logCommitMarker[:])
	return footer
}

// encodeLogData выбирает тег поля Data по значению и типу записи.
// Для nil используется тег 1, для непустой команды LogCommand — тег 3.
// Остальные срезы, включая пустой срез, отличный от nil, получают тег 2.
// За версией и тегом следуют исходные байты без дополнительного кодирования.
func encodeLogData(typ contract.LogType, data []byte) []byte {
	switch {
	case data == nil:
		return logDataFrame(logDataTagNilBytes, nil)
	case typ == contract.LogCommand && len(data) > 0:
		return logDataFrame(logDataTagCommand, data)
	default:
		return logDataFrame(logDataTagBytes, data)
	}
}

// logDataFrame записывает в новый срез версию Data, тег и копию данных.
func logDataFrame(tag byte, payload []byte) []byte {
	data := make([]byte, logDataHeaderSize+len(payload))
	data[0] = logDataVersion
	data[1] = tag
	copy(data[logDataHeaderSize:], payload)
	return data
}

// decodeLogData восстанавливает поле Data версии 1. Тег 1 без последующих
// байтов означает nil. Для тегов 2 и 3 функция копирует данные в отдельный
// срез, который даже при нулевой длине отличен от nil. В записи LogCommand
// тег 2 допустим только для пустого среза. Тег 3 допустим только для
// непустой команды LogCommand.
//
// При неполном заголовке, неизвестной версии, другом теге (включая 0 и 4)
// или нарушении этих правил функция возвращает ошибку errLogCorrupt.
func decodeLogData(typ contract.LogType, data []byte) ([]byte, error) {
	if len(data) < logDataHeaderSize {
		return nil, fmt.Errorf("decode log Data: %w: Data is %d bytes, shorter than the %d-byte header",
			errLogCorrupt, len(data), logDataHeaderSize)
	}
	if data[0] != logDataVersion {
		return nil, fmt.Errorf("decode log Data: %w: unsupported Data version %d", errLogCorrupt, data[0])
	}
	tag, payload := data[1], data[logDataHeaderSize:]
	switch tag {
	case logDataTagNilBytes:
		if len(payload) != 0 {
			return nil, fmt.Errorf("decode log Data: %w: Data tag %d has %d extra bytes", errLogCorrupt, tag, len(payload))
		}
		return nil, nil
	case logDataTagBytes:
		if typ == contract.LogCommand && len(payload) > 0 {
			return nil, fmt.Errorf("decode log Data: %w: non-canonical Data tag %d for non-empty command bytes",
				errLogCorrupt, tag)
		}
		return cloneBytes(payload), nil
	case logDataTagCommand:
		if typ != contract.LogCommand {
			return nil, fmt.Errorf("decode log Data: %w: Data tag %d in entry of type %d", errLogCorrupt, tag, typ)
		}
		if len(payload) == 0 {
			return nil, fmt.Errorf("decode log Data: %w: empty command bytes", errLogCorrupt)
		}
		return cloneBytes(payload), nil
	default:
		return nil, fmt.Errorf("decode log Data: %w: unsupported Data tag %d", errLogCorrupt, tag)
	}
}

// cloneBytes копирует данные в новый срез. При нулевой длине результат
// остаётся пустым срезом, отличным от nil.
func cloneBytes(payload []byte) []byte {
	out := make([]byte, len(payload))
	copy(out, payload)
	return out
}

// checkLogEntries проверяет записи перед кодированием: неотрицательные
// индекс и терм, допустимый тип и непрерывность индексов внутри пакета.
func checkLogEntries(entries []contract.LogEntry) error {
	for i := range entries {
		entry := &entries[i]
		if entry.Index < 0 {
			return fmt.Errorf("invalid log entry index %d", entry.Index)
		}
		if entry.Term < 0 {
			return fmt.Errorf("invalid log entry term %d", entry.Term)
		}
		if entry.Type < contract.LogCommand || entry.Type > contract.LogConfiguration {
			return fmt.Errorf("invalid log entry type %d", entry.Type)
		}
		if i > 0 && entry.Index != entries[i-1].Index+1 {
			return fmt.Errorf("log entry index gap: %d after %d",
				entry.Index, entries[i-1].Index)
		}
	}
	return nil
}

// scanLogFile проверяет структуру журнала версии 3 без декодирования Data.
// Проверяются заголовок файла, заголовки и завершающие блоки пакетов,
// контрольные суммы, длины, число записей, служебные поля и непрерывность
// индексов. Первый пакет обязателен, и только он может быть пустым.
//
// После хотя бы одного полного пакета функция допускает обрыв последнего.
// Она отбрасывает оборванный пакет целиком, устанавливает tail и записывает
// смещение начала пакета в validEnd. При нарушении формата функция
// возвращает ошибку errLogCorrupt.
func scanLogFile(data []byte) (logFileScan, error) {
	if len(data) < logFileHeaderSize {
		return logFileScan{}, fmt.Errorf("%w: file header is shorter than %d bytes",
			errLogCorrupt, logFileHeaderSize)
	}
	if err := checkLogFileHeader(data[:logFileHeaderSize]); err != nil {
		return logFileScan{}, err
	}

	var scan logFileScan
	scan.validEnd = len(data)
	offset := logFileHeaderSize
	base := false
	var lastIndex int
	hasIndex := false
	for offset < len(data) {
		entries, size, class := decodeLogPacket(data[offset:])
		switch class {
		case logPacketIncompleteTail:
			if !base {
				return logFileScan{}, fmt.Errorf("%w: incomplete first batch at offset %d",
					errLogCorrupt, offset)
			}
			scan.tail = true
			scan.validEnd = offset
			return scan, nil
		case logPacketCorrupt:
			return logFileScan{}, fmt.Errorf("%w: batch at offset %d", errLogCorrupt, offset)
		}
		if base && len(entries) == 0 {
			return logFileScan{}, fmt.Errorf("%w: empty batch after first batch at offset %d",
				errLogCorrupt, offset)
		}
		updated, updatedHasIndex, err := checkLogIndexes(entries, lastIndex, hasIndex)
		if err != nil {
			return logFileScan{}, err
		}
		lastIndex = updated
		hasIndex = updatedHasIndex
		scan.entries = append(scan.entries, entries...)
		base = true
		offset += size
	}
	if !base {
		return logFileScan{}, fmt.Errorf("%w: file contains no batches", errLogCorrupt)
	}
	return scan, nil
}

// checkLogIndexes проверяет непрерывность индексов внутри пакета
// и на границе с предыдущим пакетом. При hasIndex == true первая запись
// должна иметь индекс lastIndex + 1. Иначе отсчёт начинается с первого
// индекса, уже проверенного в checkLogEntryFields. Функция возвращает
// последний индекс и признак наличия записей.
func checkLogIndexes(entries []logEntryRaw, lastIndex int, hasIndex bool) (int, bool, error) {
	for i := range entries {
		if hasIndex && entries[i].index != lastIndex+1 {
			return 0, false, fmt.Errorf("%w: index gap: %d after %d",
				errLogCorrupt, entries[i].index, lastIndex)
		}
		lastIndex = entries[i].index
		hasIndex = true
	}
	return lastIndex, hasIndex, nil
}

// decodeLogFile структурно разбирает файл и декодирует Data всех целых
// пакетов. Возвращает записи, смещение конца годного префикса и ошибку.
// Неполный последний пакет не даёт ни одной записи, а его начало — это
// validEnd. Неполный первый пакет — ошибка.
func decodeLogFile(data []byte) ([]contract.LogEntry, int, error) {
	scan, err := scanLogFile(data)
	if err != nil {
		return nil, 0, err
	}
	entries := make([]contract.LogEntry, 0, len(scan.entries))
	for i := range scan.entries {
		raw := &scan.entries[i]
		value, err := decodeLogData(raw.typ, raw.data)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: entry at index %d: %w", errLogCorrupt, raw.index, err)
		}
		entries = append(entries, contract.LogEntry{
			Index: raw.index,
			Term:  raw.term,
			Type:  raw.typ,
			Data:  value,
		})
	}
	return entries, scan.validEnd, nil
}

// decodeLogPacket разбирает первый пакет в data. При успехе возвращает
// записи, размер пакета и logPacketComplete. При обрыве возвращает
// logPacketIncompleteTail, при нарушении формата — logPacketCorrupt.
func decodeLogPacket(data []byte) ([]logEntryRaw, int, logPacketClass) {
	entries, size, err := parseLogPacket(data)
	switch {
	case err == nil:
		return entries, size, logPacketComplete
	case errors.Is(err, errLogIncomplete):
		return nil, 0, logPacketIncompleteTail
	default:
		return nil, 0, logPacketCorrupt
	}
}

// parseLogPacket проверяет заголовок и размеры пакета, затем завершающий
// блок и структуру записей. Если заголовок короче 32 байт, функция возвращает
// errLogIncomplete. Та же ошибка возникает, если заголовок и размеры верны,
// но не хватает байтов тела или 12-байтового завершающего блока.
// Неверная CRC заголовка означает повреждение даже при завышенной длине тела.
func parseLogPacket(data []byte) ([]logEntryRaw, int, error) {
	if len(data) < logBatchHeaderSize {
		return nil, 0, errLogIncomplete
	}
	header := data[:logBatchHeaderSize]
	if err := checkLogBatchHeader(header); err != nil {
		return nil, 0, err
	}
	bodyLength := binary.BigEndian.Uint64(header[8:16])
	entryCount := binary.BigEndian.Uint64(header[16:24])
	if err := checkLogBatchSizes(bodyLength, entryCount); err != nil {
		return nil, 0, err
	}
	total := logBatchHeaderSize + int(bodyLength) + logFooterSize
	if total > len(data) {
		return nil, 0, errLogIncomplete
	}
	body := data[logBatchHeaderSize : logBatchHeaderSize+int(bodyLength)]
	footer := data[logBatchHeaderSize+int(bodyLength) : total]
	// Контрольные суммы полного кадра проверяются до декодирования Data.
	if err := checkLogFooter(header, body, footer); err != nil {
		return nil, 0, err
	}
	entries, err := parseLogBody(body, entryCount)
	if err != nil {
		return nil, 0, err
	}
	return entries, total, nil
}

// checkLogFileHeader проверяет сигнатуру, версию, размер заголовка,
// зарезервированное поле и контрольную сумму заголовка файла.
func checkLogFileHeader(header []byte) error {
	if !bytes.Equal(header[0:8], logFileMagic[:]) {
		return fmt.Errorf("%w: invalid log file signature", errLogCorrupt)
	}
	if version := binary.BigEndian.Uint16(header[8:10]); version != logFileVersion {
		return fmt.Errorf("%w: unsupported log version %d", errLogCorrupt, version)
	}
	if size := binary.BigEndian.Uint16(header[10:12]); size != logFileHeaderSize {
		return fmt.Errorf("%w: invalid file header size %d", errLogCorrupt, size)
	}
	if hasNonZero(header[12:20]) {
		return fmt.Errorf("%w: non-zero reserved file header field", errLogCorrupt)
	}
	want := binary.BigEndian.Uint32(header[20:24])
	if got := crc32.Checksum(header[0:20], _crc32c); got != want {
		return fmt.Errorf("%w: file header CRC mismatch", errLogCorrupt)
	}
	return nil
}

// checkLogBatchHeader проверяет сигнатуру, зарезервированные поля и CRC
// заголовка пакета.
func checkLogBatchHeader(header []byte) error {
	if !bytes.Equal(header[0:4], logBatchMagic[:]) {
		return fmt.Errorf("%w: invalid log batch signature", errLogCorrupt)
	}
	if binary.BigEndian.Uint32(header[4:8]) != 0 {
		return fmt.Errorf("%w: non-zero reserved batch header field", errLogCorrupt)
	}
	if binary.BigEndian.Uint32(header[28:32]) != 0 {
		return fmt.Errorf("%w: non-zero reserved batch header field", errLogCorrupt)
	}
	want := binary.BigEndian.Uint32(header[24:28])
	sum := crc32.Checksum(header[0:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:32])
	if got := sum; got != want {
		return fmt.Errorf("%w: batch header CRC mismatch", errLogCorrupt)
	}
	return nil
}

// checkLogBatchSizes проверяет размеры перед преобразованием в int.
// Полный размер пакета (32 байта заголовка, тело и 12 байт завершающего
// блока) и число записей не должны превышать math.MaxInt. В теле должно
// быть не менее 32 байт на служебные поля каждой заявленной записи.
func checkLogBatchSizes(bodyLength, entryCount uint64) error {
	if bodyLength > uint64(math.MaxInt)-logBatchHeaderSize-logFooterSize {
		return fmt.Errorf("%w: batch body length %d exceeds platform limit",
			errLogCorrupt, bodyLength)
	}
	if entryCount > bodyLength/logEntryHeaderSize {
		return fmt.Errorf("%w: entry count %d is inconsistent with body length %d",
			errLogCorrupt, entryCount, bodyLength)
	}
	if entryCount > uint64(math.MaxInt) {
		return fmt.Errorf("%w: entry count %d exceeds platform limit",
			errLogCorrupt, entryCount)
	}
	return nil
}

// checkLogFooter сверяет CRC-32C заголовка и тела с контрольной суммой
// в завершающем блоке пакета и проверяет маркер конца.
func checkLogFooter(header, body, footer []byte) error {
	want := binary.BigEndian.Uint32(footer[0:4])
	sum := crc32.Checksum(header, _crc32c)
	sum = crc32.Update(sum, _crc32c, body)
	if got := sum; got != want {
		return fmt.Errorf("%w: batch CRC mismatch", errLogCorrupt)
	}
	if !bytes.Equal(footer[4:12], logCommitMarker[:]) {
		return fmt.Errorf("%w: missing batch end marker", errLogCorrupt)
	}
	return nil
}

// parseLogBody разбирает ровно entryCount записей, проверяет служебные
// поля каждой записи и выделяет в теле пакета срез Data указанной длины.
// Лишние или недостающие байты означают повреждение пакета.
func parseLogBody(body []byte, entryCount uint64) ([]logEntryRaw, error) {
	entries := make([]logEntryRaw, 0, entryCount)
	offset := 0
	for i := range entryCount {
		if len(body)-offset < logEntryHeaderSize {
			return nil, fmt.Errorf("%w: entry %d is truncated", errLogCorrupt, i)
		}
		record := body[offset : offset+logEntryHeaderSize]
		index := int64(binary.BigEndian.Uint64(record[0:8]))
		term := int64(binary.BigEndian.Uint64(record[8:16]))
		logType := contract.LogType(record[16])
		dataLength := binary.BigEndian.Uint64(record[24:32])
		if err := checkLogEntryFields(index, term, logType, record[17:24]); err != nil {
			return nil, err
		}
		offset += logEntryHeaderSize
		if dataLength > uint64(len(body)-offset) {
			return nil, fmt.Errorf("%w: entry %d Data length exceeds remaining body",
				errLogCorrupt, i)
		}
		end := offset + int(dataLength)
		entries = append(entries, logEntryRaw{
			index: int(index),
			term:  int(term),
			typ:   logType,
			data:  body[offset:end],
		})
		offset = end
	}
	if offset != len(body) {
		return nil, fmt.Errorf("%w: batch body contains extra bytes", errLogCorrupt)
	}
	return entries, nil
}

// checkLogEntryFields проверяет, что индекс и терм лежат в диапазоне
// от 0 до math.MaxInt, тип записи известен, а все зарезервированные байты
// равны нулю.
func checkLogEntryFields(index, term int64, logType contract.LogType, reserved []byte) error {
	if index < 0 || index > math.MaxInt {
		return fmt.Errorf("%w: invalid entry index %d", errLogCorrupt, index)
	}
	if term < 0 || term > math.MaxInt {
		return fmt.Errorf("%w: invalid entry term %d", errLogCorrupt, term)
	}
	if logType < contract.LogCommand || logType > contract.LogConfiguration {
		return fmt.Errorf("%w: invalid entry type %d", errLogCorrupt, logType)
	}
	if hasNonZero(reserved) {
		return fmt.Errorf("%w: non-zero reserved entry field", errLogCorrupt)
	}
	return nil
}

// hasNonZero сообщает, есть ли среди байт хотя бы один ненулевой.
func hasNonZero(data []byte) bool {
	return slices.ContainsFunc(data, func(value byte) bool { return value != 0 })
}
