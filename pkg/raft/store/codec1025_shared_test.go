package store

// Общая часть тестовых прототипов CFC1 (состав кластера) и GSI1 (скаляр
// gob(int)). Текст файла после строки package совпадает с копией в
// pkg/raft/store; совпадение проверяет тест хранилища по SHA-256.
// Типы c1025Configuration и c1025ConfigServer задаются в каждом пакете
// отдельно, чтобы текст оставался общим.

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
)

const (
	cfc1HeaderSize    = 13
	cfc1MinServerSize = 24
	// cfc1ServerMemSize — размер элемента среза ConfigServer на 64-битной
	// платформе (int, string, int); нужен только для предела count.
	cfc1ServerMemSize = 32
)

var cfc1Magic = []byte{0x00, 'C', 'F', 'C', '1'}

var (
	errCFC1Empty     = errors.New("cfc1: empty input")
	errCFC1Short     = errors.New("cfc1: truncated input")
	errCFC1Magic     = errors.New("cfc1: bad magic")
	errCFC1Version   = errors.New("cfc1: unknown version")
	errCFC1Count     = errors.New("cfc1: server count exceeds input")
	errCFC1Length    = errors.New("cfc1: address length exceeds input")
	errCFC1Range     = errors.New("cfc1: value exceeds platform int")
	errCFC1Trailing  = errors.New("cfc1: trailing data")
	errCFC1Oversize  = errors.New("cfc1: encoded size overflows int")
	errCFC1Semantics = errors.New("cfc1: invalid configuration")
)

// cfc1Encode пишет состав в исходном порядке серверов. Выход принадлежит
// вызывающему; вход не сохраняется.
func cfc1Encode(cfg c1025Configuration) ([]byte, error) {
	size := cfc1HeaderSize
	for _, server := range cfg.ConfigServers {
		record := len(server.Address)
		if record > math.MaxInt-cfc1MinServerSize || size > math.MaxInt-cfc1MinServerSize-record {
			return nil, errCFC1Oversize
		}
		size += cfc1MinServerSize + record
	}
	out := make([]byte, 0, size)
	out = append(out, cfc1Magic...)
	out = binary.BigEndian.AppendUint64(out, uint64(len(cfg.ConfigServers)))
	for _, server := range cfg.ConfigServers {
		out = binary.BigEndian.AppendUint64(out, uint64(int64(server.ID)))
		out = binary.BigEndian.AppendUint64(out, uint64(int64(server.Suffrage)))
		out = binary.BigEndian.AppendUint64(out, uint64(len(server.Address)))
		out = append(out, server.Address...)
	}
	return out, nil
}

// cfc1Decode — структурный разбор без семантических проверок. При ошибке
// возвращается нулевое значение, частичный состав не публикуется.
func cfc1Decode(data []byte) (c1025Configuration, error) {
	if len(data) == 0 {
		return c1025Configuration{}, errCFC1Empty
	}
	if len(data) < len(cfc1Magic) {
		return c1025Configuration{}, errCFC1Short
	}
	if !bytes.Equal(data[:4], cfc1Magic[:4]) {
		return c1025Configuration{}, errCFC1Magic
	}
	if data[4] != cfc1Magic[4] {
		return c1025Configuration{}, errCFC1Version
	}
	if len(data) < cfc1HeaderSize {
		return c1025Configuration{}, errCFC1Short
	}
	count := binary.BigEndian.Uint64(data[5:13])
	rest := data[cfc1HeaderSize:]
	if count > uint64(len(rest))/cfc1MinServerSize || count > uint64(math.MaxInt/cfc1ServerMemSize) {
		return c1025Configuration{}, errCFC1Count
	}
	var servers []c1025ConfigServer
	if count > 0 {
		servers = make([]c1025ConfigServer, 0, int(count))
	}
	for range count {
		if len(rest) < cfc1MinServerSize {
			return c1025Configuration{}, errCFC1Short
		}
		id, okID := c1025IntFromInt64(int64(binary.BigEndian.Uint64(rest[0:8])), strconv.IntSize)
		suffrage, okSuffrage := c1025IntFromInt64(int64(binary.BigEndian.Uint64(rest[8:16])), strconv.IntSize)
		if !okID || !okSuffrage {
			return c1025Configuration{}, errCFC1Range
		}
		length := binary.BigEndian.Uint64(rest[16:24])
		rest = rest[cfc1MinServerSize:]
		if length > uint64(len(rest)) {
			return c1025Configuration{}, errCFC1Length
		}
		server := c1025ConfigServer{Address: c1025Address(string(rest[:int(length)]))}
		server.ID = c1025ServerID(id)
		server.Suffrage = c1025Suffrage(suffrage)
		servers = append(servers, server)
		rest = rest[int(length):]
	}
	if len(rest) != 0 {
		return c1025Configuration{}, errCFC1Trailing
	}
	return c1025Configuration{ConfigServers: servers}, nil
}

// cfc1ValidateSemantic — граница W/M/recovery: непустой состав, уникальные
// ID и адреса, непустой адрес, Suffrage только Voter/Nonvoter, есть Voter.
func cfc1ValidateSemantic(cfg c1025Configuration) error {
	if len(cfg.ConfigServers) == 0 {
		return fmt.Errorf("%w: no servers", errCFC1Semantics)
	}
	ids := make(map[c1025ServerID]bool, len(cfg.ConfigServers))
	addresses := make(map[c1025Address]bool, len(cfg.ConfigServers))
	voter := false
	for _, server := range cfg.ConfigServers {
		if server.Address == "" || ids[server.ID] || addresses[server.Address] {
			return fmt.Errorf("%w: server %d", errCFC1Semantics, server.ID)
		}
		if server.Suffrage != c1025Voter && server.Suffrage != c1025Nonvoter {
			return fmt.Errorf("%w: suffrage %d", errCFC1Semantics, server.Suffrage)
		}
		ids[server.ID], addresses[server.Address] = true, true
		voter = voter || server.Suffrage == c1025Voter
	}
	if !voter {
		return fmt.Errorf("%w: no voters", errCFC1Semantics)
	}
	return nil
}

// c1025IntFromInt64 проверяет представимость значения в int заданной
// разрядности; разрядность — параметр, чтобы проверить и 32-битный случай.
func c1025IntFromInt64(v int64, bits int) (int, bool) {
	if bits == 32 && (v < math.MinInt32 || v > math.MaxInt32) {
		return 0, false
	}
	return int(v), true
}

var (
	errGSI1Framing  = errors.New("gsi1: malformed gob message framing")
	errGSI1Type     = errors.New("gsi1: value is not a gob int")
	errGSI1Marker   = errors.New("gsi1: bad singleton marker")
	errGSI1Value    = errors.New("gsi1: malformed int value")
	errGSI1Range    = errors.New("gsi1: value exceeds platform int")
	errGSI1Trailing = errors.New("gsi1: trailing gob message")
)

// gsi1Encode выдаёт каноническое сообщение gob(int): длина, тип int (2),
// маркер одиночного значения и само значение.
func gsi1Encode(v int) []byte {
	u := uint64(v) << 1
	if v < 0 {
		u = ^(uint64(v) << 1)
	}
	payload := make([]byte, 0, 11)
	payload = gsi1AppendUint(payload, 4)
	payload = append(payload, 0x00)
	payload = gsi1AppendUint(payload, u)
	out := make([]byte, 0, len(payload)+1)
	out = gsi1AppendUint(out, uint64(len(payload)))
	return append(out, payload...)
}

func gsi1AppendUint(out []byte, n uint64) []byte {
	if n < 128 {
		return append(out, byte(n))
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], n)
	k := 8
	for k > 1 && buf[8-k] == 0 {
		k--
	}
	out = append(out, byte(-k))
	return append(out, buf[8-k:]...)
}

// gsi1ReadUint читает беззнаковое число gob; допускает неканонические
// записи с лишними старшими нулями, как прежний декодер.
func gsi1ReadUint(data []byte) (uint64, int, bool) {
	if len(data) == 0 {
		return 0, 0, false
	}
	first := data[0]
	if first < 128 {
		return uint64(first), 1, true
	}
	k := int(-int8(first))
	if k > 8 || k < 1 || len(data) < 1+k {
		return 0, 0, false
	}
	var n uint64
	for _, b := range data[1 : 1+k] {
		n = n<<8 | uint64(b)
	}
	return n, 1 + k, true
}

func gsi1Signed(u uint64) int64 {
	if u&1 != 0 {
		return ^int64(u >> 1)
	}
	return int64(u >> 1)
}

// gsi1Frame разбирает рамку первого сообщения без изменения буфера.
func gsi1Frame(data []byte) (message, rest []byte, err error) {
	length, n, ok := gsi1ReadUint(data)
	if !ok || length == 0 || length > uint64(len(data)-n) {
		return nil, nil, errGSI1Framing
	}
	return data[n : n+int(length)], data[n+int(length):], nil
}

// gsi1DecodeScalar — диспетчер чтения скаляра. Тип 2 разбирает собственный
// разборщик без запасного пути; отрицательный тип (определения перед int)
// передаётся прежнему gob-декодеру. strictEOF требует ровно одно сообщение.
func gsi1DecodeScalar(data []byte, strictEOF bool) (int, error) {
	return gsi1DecodeScalarBits(data, strictEOF, strconv.IntSize)
}

func gsi1DecodeScalarBits(data []byte, strictEOF bool, bits int) (int, error) {
	message, rest, err := gsi1Frame(data)
	if err != nil {
		return 0, err
	}
	typeID, n, ok := gsi1ReadUint(message)
	if !ok {
		return 0, errGSI1Framing
	}
	id := gsi1Signed(typeID)
	switch {
	case id == 2:
		v, err := gsi1ParseInt(message[n:], bits)
		if err != nil {
			return 0, err
		}
		if strictEOF && len(rest) != 0 {
			return 0, errGSI1Trailing
		}
		return v, nil
	case id < 0:
		return gsi1LegacyDecode(data, strictEOF, bits)
	default:
		return 0, errGSI1Type
	}
}

// gsi1ParseInt разбирает тело после типа: дельта поля равна нулю (запись
// может быть неканонической), затем значение. Остаток внутри сообщения
// допускается, как у прежнего декодера.
func gsi1ParseInt(body []byte, bits int) (int, error) {
	delta, n, ok := gsi1ReadUint(body)
	if !ok || delta != 0 {
		return 0, errGSI1Marker
	}
	u, _, ok := gsi1ReadUint(body[n:])
	if !ok {
		return 0, errGSI1Value
	}
	v, ok := c1025IntFromInt64(gsi1Signed(u), bits)
	if !ok {
		return 0, errGSI1Range
	}
	return v, nil
}

// gsi1LegacyDecode — единственный путь совместимости: gob.Decode в int.
func gsi1LegacyDecode(data []byte, strictEOF bool, bits int) (int, error) {
	decoder := gob.NewDecoder(bytes.NewReader(data))
	var v int64
	if err := decoder.Decode(&v); err != nil {
		return 0, err
	}
	if strictEOF {
		var extra any
		if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
			return 0, errGSI1Trailing
		}
	}
	out, ok := c1025IntFromInt64(v, bits)
	if !ok {
		return 0, errGSI1Range
	}
	return out, nil
}
