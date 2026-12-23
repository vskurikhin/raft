package store

// Файл пакетного журнала log.dat версии 4. Неизменяемый заголовок файла
// сопровождается пакетами с полным постоянным состоянием S, ссылкой на
// снимок R и записями журнала L. В отличие от версии 3, метаданные и записи
// принимаются совместно, только после проверки всего пакета.
// Все многобайтовые числа собственного формата записаны в порядке big-endian;
// вложенное представление конфигурации задаётся encoding/gob отдельно.
// Контрольная сумма — CRC-32C (полином Кастаньоли), не криптографическая защита.
// Смещения ниже отсчитываются от начала соответствующего заголовка,
// тела, записи или завершения; диапазоны включают обе границы.
// Знак || обозначает соединение последовательностей байтов.
//
//	заголовок файла, 24 байта:
//	  0..7   magic = "RAFTPST\0"
//	  8..9   version = 4 (uint16)
//	  10..11 headerSize = 24 (uint16)
//	  12..19 reserved = 0 (8 байт)
//	  20..23 CRC-32C(байты 0..19) uint32
//	пакет: заголовок 32 байта, тело и завершение 12 байт
//	  заголовок пакета, 32 байта:
//	    0..3   magic = "RLB4"
//	    4      kind uint8: 1 — Base, 2 — Append, 3 — State
//	    5..7   reserved = 0 (3 байта)
//	    8..15  bodyLength uint64 (только тело)
//	    16..23 entryCount uint64 (число записей в этом пакете)
//	    24..27 CRC-32C(байты 0..23 || байты 28..31) uint32
//	    28..31 reserved = 0 (4 байта)
//	  тело, S/R/L; I = idLength, C = configLength:
//	    0..7           currentTerm int64
//	    8..15          votedFor int64
//	    16..23         lastSnapshotIndex int64
//	    24..31         lastSnapshotTerm int64
//	    32..35         idLength uint32
//	    36             начало ID, I байт
//	    36+I..43+I     configIndex int64
//	    44+I..51+I     configLength uint64
//	    52+I           начало gob(SnapshotConfiguration), C байт
//	    52+I+C         начало entryCount записей L
//	  запись L, 32 байта плюс Data (представление v3 сохранено):
//	    0..7   index int64
//	    8..15  term int64
//	    16     type uint8
//	    17..23 reserved = 0 (7 байт)
//	    24..31 dataLength uint64 (включая версию и тег Data)
//	    32     начало Data, dataLength байт
//	  завершение пакета, 12 байт:
//	    0..3  CRC-32C(весь заголовок пакета 32 байта || тело) uint32
//	    4..11 marker = "RLCMIT4\0"
//
// Data версии 1: version uint8 = 1, tag uint8, затем payload длиной
// dataLength-2. Версия Data не является версией файла. Допустимые теги:
//
//	1 — nil []byte, payload пуст;
//	2 — не-nil []byte, включая пустой; непустой payload допустим
//	    только у записей, отличных от LogCommand;
//	3 — непустые байты команды LogCommand.
//
// Остальные теги отвергаются. Тип записи проверяется вместе с тегом Data.
// Содержимое команды проверяет FSM приложения, а не этот кодек. KVC1 —
// представление команд KV-приложения, не формат всего файла журнала.
// Каноничность Data1 не означает каноничность вложенного gob и всего v4.
//
// S занимает 32 байта, R — 20 + I + C. Без снимка ID и config пусты (I = C = 0),
// configIndex = -1, lastSnapshotIndex=lastSnapshotTerm = -1. При наличии снимка
// ID непуст, конфигурация содержит допустимый набор серверов, а её индекс
// находится между 0 и lastSnapshotIndex включительно. Конфигурация хранится
// как одно gob-значение без дополнительных значений или байтов после него.
// Минимальное тело — 52 байта. Размер пакета равен
// 96 + I + C + сумма(32 + dataLength); заголовок файла 24 байта в него не входит.
// Длины, число записей и представимость чисел в int проверяются при чтении.
//
// Base содержит полные S/R и весь сохраняемый журнал L, в том числе пустой.
// Он обязателен первым; второй Base в том же файле запрещён. Append содержит
// непустое непрерывное продолжение L. State содержит полные S/R без записей
// (entryCount=0), оставляя L прежним. Append и State повторяют прежние R
// и границу снимка; терм не уменьшается, предоставленный голос нельзя
// заменить или сбросить в том же терме. Смена основы снимка, конфликт
// и замена журнала требуют нового файла с Base. Порог 4096 State-пакетов
// относится к политике переписывания хранилища, не к допустимому размеру
// или числу пакетов в формате.
//
// Сканер принимает S/R и изменение L только после проверки пакета и
// согласованности состояния. Короткий последний пакет после целого Base
// оставляет принятый префикс: это неполный заголовок либо пакет с проверенным
// заголовком, которому не хватает заявленных байтов. Неверный полный
// заголовок, полный повреждённый пакет или отсутствие целого Base вызывают
// отказ; поиск следующего маркера и откат через повреждённый пакет запрещены.
// FileStorage.LoadState нормализует неполный хвост новым Base с последними
// принятыми S/R/L, затем возвращает согласованное состояние. Сканер сам
// не выполняет файлового ввода-вывода и не смешивает поля неполного пакета
// с принятым состоянием.
//
// Маркер COMMIT не означает commitIndex Raft, фиксацию кворумом или
// сохранность без синхронизации носителя. Закрепление файла, атомарная
// публикация нового Base и синхронизация каталогов — обязанности хранилища,
// а не байтового кодека. Внешние заголовки и пакеты v4 несовместимы с v3,
// хотя представление записей и Data1 сохранено. Переход v3 → v4 выполняется
// явно; обычное чтение не мигрирует данные и не возвращается к старому формату.

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	atomicBase       byte = 1
	atomicAppend     byte = 2
	atomicState      byte = 3
	atomicStateLimit      = 4096
)

type atomicScan struct {
	state    contract.PersistentState
	entries  []encodedLogEntry
	validEnd int
	tail     bool
	states   int
}

func encodeAtomicHeader() []byte {
	header := encodeLogFileHeader()
	binary.BigEndian.PutUint16(header[8:10], 4)
	binary.BigEndian.PutUint32(header[20:24], crc32.Checksum(header[:20], _crc32c))
	return header[:]
}

//nolint:gocritic // Кодируем копию состояния, не изменяя элементы общего среза ConfigServers.
func encodeAtomicPacket(kind byte, state contract.PersistentState, entries []encodedLogEntry) ([]byte, error) {
	var config bytes.Buffer
	if state.SnapshotID != "" {
		if err := gob.NewEncoder(&config).Encode(state.SnapshotConfiguration); err != nil {
			return nil, err
		}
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
	header := encodeLogBatchHeader(uint64(body.Len()), uint64(len(entries)))
	copy(header[:4], "RLB4")
	header[4] = kind
	sum := crc32.Checksum(header[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:])
	binary.BigEndian.PutUint32(header[24:28], sum)
	footer := encodeLogFooter(header[:], body.Bytes())
	copy(footer[4:], "RLCMIT4\x00")
	packet := append(header[:], body.Bytes()...)
	return append(packet, footer[:]...), nil
}

func decodeAtomicBody(body []byte, count uint64) (contract.PersistentState, []encodedLogEntry, error) {
	var state contract.PersistentState
	if len(body) < 52 {
		return state, nil, fmt.Errorf("%w: short atomic state", errLogCorrupt)
	}
	fields := []*int{&state.CurrentTerm, &state.VotedFor, &state.LastSnapshotIndex, &state.LastSnapshotTerm}
	for i, field := range fields {
		value := int64(binary.BigEndian.Uint64(body[i*8:]))
		if value < int64(math.MinInt) || value > int64(math.MaxInt) {
			return state, nil, fmt.Errorf("%w: scalar exceeds platform range", errLogCorrupt)
		}
		*field = int(value)
	}
	idLength := uint64(binary.BigEndian.Uint32(body[32:36]))
	body = body[36:]
	if idLength > uint64(len(body)-16) {
		return state, nil, fmt.Errorf("%w: snapshot ID length", errLogCorrupt)
	}
	state.SnapshotID = string(body[:int(idLength)])
	body = body[int(idLength):]
	index := int64(binary.BigEndian.Uint64(body[:8]))
	configLength := binary.BigEndian.Uint64(body[8:16])
	body = body[16:]
	if index < int64(math.MinInt) || index > int64(math.MaxInt) || configLength > uint64(len(body)) {
		return state, nil, fmt.Errorf("%w: snapshot configuration length/index", errLogCorrupt)
	}
	state.SnapshotConfigIndex = int(index)
	if configLength > 0 {
		decoder := gob.NewDecoder(bytes.NewReader(body[:int(configLength)]))
		if err := decoder.Decode(&state.SnapshotConfiguration); err != nil {
			return state, nil, fmt.Errorf("%w: configuration: %w", errLogCorrupt, err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			return state, nil, fmt.Errorf("%w: trailing configuration data", errLogCorrupt)
		}
	} else if state.SnapshotID != "" {
		return state, nil, fmt.Errorf("%w: missing configuration", errLogCorrupt)
	}
	if state.SnapshotID == "" && configLength != 0 {
		return state, nil, fmt.Errorf("%w: unexpected configuration", errLogCorrupt)
	}
	body = body[int(configLength):]
	if count > uint64(len(body)/logEntryHeaderSize) {
		return state, nil, fmt.Errorf("%w: entry count", errLogCorrupt)
	}
	raw, err := parseLogBody(body, count)
	if err != nil {
		return state, nil, err
	}
	entries := make([]encodedLogEntry, len(raw))
	for i, entry := range raw {
		if _, err := decodeLogData(entry.typ, entry.data); err != nil {
			return state, nil, err
		}
		entries[i] = encodedLogEntry{index: entry.index, term: entry.term, typ: entry.typ, data: bytes.Clone(entry.data)}
	}
	return state, entries, nil
}

func scanAtomicFile(data []byte) (atomicScan, error) {
	var scan atomicScan
	if len(data) < logFileHeaderSize {
		return scan, fmt.Errorf("%w: short atomic header", errLogCorrupt)
	}
	header := bytes.Clone(data[:logFileHeaderSize])
	if binary.BigEndian.Uint16(header[8:10]) != 4 {
		return scan, fmt.Errorf("%w: unsupported atomic version", errLogCorrupt)
	}
	want := binary.BigEndian.Uint32(header[20:])
	if crc32.Checksum(header[:20], _crc32c) != want {
		return scan, fmt.Errorf("%w: atomic header checksum", errLogCorrupt)
	}
	binary.BigEndian.PutUint16(header[8:10], logFileVersion)
	binary.BigEndian.PutUint32(header[20:], crc32.Checksum(header[:20], _crc32c))
	if err := checkLogFileHeader(header); err != nil {
		return scan, err
	}
	offset := logFileHeaderSize
	base := false
	for offset < len(data) {
		remaining := data[offset:]
		kind, body, count, total, err := readAtomicPacket(remaining)
		if errors.Is(err, io.ErrUnexpectedEOF) && base {
			scan.tail = true
			break
		}
		if err != nil {
			return atomicScan{}, err
		}
		if (!base && kind != atomicBase) || (base && kind == atomicBase) {
			return atomicScan{}, fmt.Errorf("%w: atomic packet sequence", errLogCorrupt)
		}
		state, entries, err := decodeAtomicBody(body, count)
		if err != nil {
			return atomicScan{}, err
		}
		if base {
			if err := validateStateTransition(scan.state, state); err != nil {
				return atomicScan{}, fmt.Errorf("%w: %w", errLogCorrupt, err)
			}
			if !sameSnapshot(scan.state, state) {
				return atomicScan{}, fmt.Errorf("%w: changed snapshot in incremental packet", errLogCorrupt)
			}
			entries = append(scan.entries, entries...)
		}
		if err := validateAtomicState(state, entries); err != nil {
			return atomicScan{}, fmt.Errorf("%w: %w", errLogCorrupt, err)
		}
		scan.state, scan.entries = state, entries
		if kind == atomicState {
			scan.states++
		}
		base = true
		offset += total
	}
	if !base {
		return atomicScan{}, fmt.Errorf("%w: missing atomic base", errLogCorrupt)
	}
	scan.validEnd = offset
	return scan, nil
}

func readAtomicPacket(data []byte) (byte, []byte, uint64, int, error) {
	if len(data) < logBatchHeaderSize {
		return 0, nil, 0, 0, io.ErrUnexpectedEOF
	}
	h := data[:logBatchHeaderSize]
	kind := h[4]
	if !bytes.Equal(h[:4], []byte("RLB4")) || hasNonZero(h[5:8]) || hasNonZero(h[28:]) || kind < atomicBase || kind > atomicState {
		return 0, nil, 0, 0, fmt.Errorf("%w: atomic packet header", errLogCorrupt)
	}
	sum := crc32.Checksum(h[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, h[28:])
	if sum != binary.BigEndian.Uint32(h[24:28]) {
		return 0, nil, 0, 0, fmt.Errorf("%w: atomic packet header checksum", errLogCorrupt)
	}
	length, count := binary.BigEndian.Uint64(h[8:16]), binary.BigEndian.Uint64(h[16:24])
	if length > uint64(math.MaxInt-logBatchHeaderSize-logFooterSize) || length < 52 || count > (length-52)/logEntryHeaderSize {
		return 0, nil, 0, 0, fmt.Errorf("%w: atomic packet lengths", errLogCorrupt)
	}
	if (kind == atomicAppend && count == 0) || (kind == atomicState && count != 0) {
		return 0, nil, 0, 0, fmt.Errorf("%w: atomic packet count", errLogCorrupt)
	}
	total := logBatchHeaderSize + int(length) + logFooterSize
	if total > len(data) {
		return 0, nil, 0, 0, io.ErrUnexpectedEOF
	}
	body := data[logBatchHeaderSize : total-logFooterSize]
	footer := data[total-logFooterSize : total]
	sum = crc32.Checksum(h, _crc32c)
	sum = crc32.Update(sum, _crc32c, body)
	if sum != binary.BigEndian.Uint32(footer[:4]) || !bytes.Equal(footer[4:], []byte("RLCMIT4\x00")) {
		return 0, nil, 0, 0, fmt.Errorf("%w: atomic packet checksum/marker", errLogCorrupt)
	}
	return kind, body, count, total, nil
}
