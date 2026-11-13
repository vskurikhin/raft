package store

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

//nolint:gocritic // Копия значения отделяет метаданные вызывающего от рабочего состояния.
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
