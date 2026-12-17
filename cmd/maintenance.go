package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/kvservice"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

const (
	maintenanceLineLimit      = 64 * 1024
	maintenanceStatus         = "status"
	maintenanceVerify         = "verify"
	maintenanceSeal           = "seal-source"
	maintenanceError          = "error"
	maintenanceAddress        = "address"
	maintenanceTermField      = "expectedTerm"
	maintenanceConfigField    = "expectedConfigIndex"
	maintenanceIDField        = "serverID"
	maintenanceRequestIDField = "requestID"
	maintenanceTimeoutField   = "timeout"
	maintenanceOperationField = "operation"
)

// maintenanceRequest описывает запрос управления узлом в формате JSON Lines.
// Каждая строка содержит один объект JSON размером до 64 КиБ. Поле timeout
// задаёт время ожидания в миллисекундах от 1 до 300000 включительно.
// Набор допустимых полей зависит от операции.
//
//nolint:tagliatelle // JSON Lines использует согласованные имена lowerCamelCase.
type maintenanceRequest struct {
	Operation           string  `json:"operation"`
	RequestID           string  `json:"requestID"`
	ExpectedTerm        *int    `json:"expectedTerm"`
	ExpectedConfigIndex *int    `json:"expectedConfigIndex"`
	ServerID            *int    `json:"serverID"`
	Address             *string `json:"address"`
	Timeout             *int64  `json:"timeout"`
}

func parseMaintenanceRequest(line []byte) (raft.RecoveryRequest, error) {
	var wire maintenanceRequest
	var request raft.RecoveryRequest
	if len(line) > maintenanceLineLimit {
		return request, errors.New("maintenance line exceeds 64 KiB")
	}
	d := json.NewDecoder(bytes.NewReader(line))
	d.DisallowUnknownFields()
	err := d.Decode(&wire)
	request.RequestID = wire.RequestID
	if err != nil {
		return request, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return request, errors.New("expected one JSON object per line")
	}
	if wire.Timeout == nil || *wire.Timeout < 1 || *wire.Timeout > 300000 {
		return request, errors.New("timeout must be an integer in 1..300000 milliseconds")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(line, &fields); err != nil {
		return request, err
	}
	for name := range fields {
		switch name {
		case maintenanceOperationField, maintenanceRequestIDField, maintenanceTimeoutField,
			maintenanceTermField, maintenanceConfigField, maintenanceIDField, maintenanceAddress:
		default:
			return request, fmt.Errorf("unknown maintenance field %q", name)
		}
	}
	for _, name := range []string{maintenanceTermField, maintenanceConfigField, maintenanceIDField, maintenanceAddress} {
		_, present := fields[name]
		if present && (wire.Operation == maintenanceStatus || wire.Operation == maintenanceVerify ||
			name == maintenanceAddress && (wire.Operation == "remove" || wire.Operation == maintenanceSeal)) {
			return request, fmt.Errorf("unexpected operation field %q", name)
		}
	}
	request.Operation, request.ExpectedTerm = wire.Operation, wire.ExpectedTerm
	request.ExpectedConfigIndex, request.ServerID = wire.ExpectedConfigIndex, wire.ServerID
	request.Timeout = time.Duration(*wire.Timeout) * time.Millisecond
	if wire.Address != nil {
		request.Address = *wire.Address
	}
	return request, request.Validate()
}

type maintenanceController interface {
	RecoveryControl(context.Context, raft.RecoveryRequest) (raft.RecoveryResult, error)
}

// maintenanceLines последовательно обрабатывает запросы в формате JSON Lines.
// Перед разбором следующего запроса записывает ответ на предыдущий.
// Закрывает reader при отмене контекста или выходе из функции.
func maintenanceLines(ctx context.Context, reader io.ReadCloser, writer io.Writer, control maintenanceController) (err error) {
	done := make(chan struct{})
	var closeErr error
	closeReader := func() { closeErr = reader.Close(); close(done) }
	stop := context.AfterFunc(ctx, closeReader)
	defer func() {
		if stop() {
			closeReader()
		}
		<-done
		if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 1024), maintenanceLineLimit+2)
	encoder := json.NewEncoder(writer)
	for scanner.Scan() {
		request, parseErr := parseMaintenanceRequest(scanner.Bytes())
		result := raft.RecoveryResult{RequestID: request.RequestID, Outcome: maintenanceError}
		if parseErr != nil {
			result.Error = parseErr.Error()
		} else {
			result, err = control.RecoveryControl(ctx, request)
			if err != nil {
				result.Error = err.Error()
			}
		}
		if writeErr := encoder.Encode(result); writeErr != nil {
			return writeErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if request.Operation == maintenanceSeal && result.Status.Role == raft.Dead.String() {
			return nil
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := scanner.Err(); err != nil {
		result := raft.RecoveryResult{Outcome: maintenanceError, Error: "maintenance input read failed or exceeds 64 KiB"}
		return errors.Join(err, encoder.Encode(result))
	}
	return nil
}

func runMaintenance(values *config.Values) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	input, err := maintenanceInput()
	if err != nil {
		return err
	}
	kvs, err := startMaintenance(values)
	if err != nil {
		return errors.Join(err, input.Close())
	}
	err = maintenanceLines(ctx, input, os.Stdout, kvs)
	// Только одиночная отмена штатна; присоединённая ошибка Close сохраняется.
	//nolint:errorlint // Точное равенство отличает отмену от errors.Join с ошибкой закрытия.
	if err == context.Canceled {
		err = nil
	}
	return errors.Join(err, kvs.Shutdown())
}

// maintenanceInput создаёт копию дескриптора стандартного ввода,
// чтобы при получении SIGTERM можно было прервать чтение вызовом Close.
func maintenanceInput() (*os.File, error) {
	fd, err := syscall.Dup(int(os.Stdin.Fd()))
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(fd)
	if err := syscall.SetNonblock(fd, true); err != nil {
		return nil, errors.Join(err, syscall.Close(fd))
	}
	input := os.NewFile(uintptr(fd), "maintenance-stdin")
	if err := os.Stdin.Close(); err != nil {
		return nil, errors.Join(err, input.Close())
	}
	return input, nil
}

func startMaintenance(v *config.Values) (*kvservice.KVService, error) {
	if err := checkReplacementStartup(v); err != nil {
		return nil, err
	}
	if v.UpgradeStorage || v.Number < 0 || v.PprofAddress != "" {
		return nil, errors.New("maintenance requires a valid server ID and forbids upgrade-storage and pprof")
	}
	dir := v.DataDir
	if dir == "" {
		dir = filepath.Join("data", fmt.Sprintf("node-%d", v.Number))
	}
	set, err := store.InspectRecoverySource(dir)
	if err != nil {
		return nil, err
	}
	if set.Snapshot == nil && len(set.Entries) == 0 {
		return nil, errors.New("maintenance cannot start an empty node")
	}
	snaps, err := store.NewFileSnapshot(dir, 2)
	if err != nil {
		return nil, err
	}
	pool := v.MaxPool
	if pool <= 0 {
		pool = config.DefaultMaxPool
	}
	transport, err := transp.NewTCPTransport(v.RPCAddress.String(), transportTimeouts(v), pool)
	if err != nil {
		return nil, err
	}
	ready := make(chan any)
	cfg := kvservice.Config{Config: raft.Config{
		ServerID: v.Number, PeerIds: slices.Collect(maps.Keys(v.Peers)), PeerAddresses: v.Peers,
		RequireAtomicStorage: true, DisableStatsOutput: true,
		Storage: store.NewFileStorage(dir), SnapshotStore: snaps, Transport: transport,
		ApplyBatchInterval: v.ApplyBatchInterval, HeartbeatTimeout: v.HeartbeatTimeout,
		ReelectionTimeout: v.ReelectionTimeout, TickerTimeout: v.TickerTimeout,
		SnapshotInterval: v.SnapshotInterval, SnapshotThreshold: v.SnapshotThreshold,
	}}
	kvs := kvservice.New(&cfg, ready)
	for id, addr := range v.Peers {
		if err := kvs.ConnectToRaftPeer(id, addr); err != nil {
			close(ready)
			return nil, errors.Join(err, kvs.Shutdown())
		}
	}
	close(ready)
	return kvs, nil
}
