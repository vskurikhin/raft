package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func newContractRecoverySource(t *testing.T) (string, contract.PersistentState) {
	t.Helper()
	dir := t.TempDir()
	fs := NewFileStorage(dir)
	snapshots, err := NewFileSnapshot(dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshots.EnableManagedRetention(); err != nil {
		t.Fatal(err)
	}
	state := cleanupPublish(t, snapshots, 4)
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: cleanupSuffix(4)})
	cleanupPublish(t, snapshots, 10)
	if _, err := InspectRecoverySource(dir); err != nil {
		t.Fatalf("prepared recovery source is invalid: %v", err)
	}
	return dir, state
}

func TestAtomicSnapshotSuffrageValidation(t *testing.T) {
	buildState := func() contract.PersistentState {
		state := initialAtomicState()
		state.LastSnapshotIndex = 0
		state.LastSnapshotTerm = 1
		state.SnapshotID = "snap"
		state.SnapshotConfigIndex = 0
		state.SnapshotConfiguration = contract.Configuration{ConfigServers: []contract.ConfigServer{
			{ID: 1, Address: "node1", Suffrage: contract.Voter},
			{ID: 2, Address: "node2", Suffrage: contract.Nonvoter},
		}}
		return state
	}

	t.Run("write", func(t *testing.T) {
		// Штатная атомарная запись проверяет конфигурацию снимка и принимает
		// только Voter/Nonvoter; недопустимый Suffrage — защитный вход, а не
		// состояние исправного узла.
		state := buildState()
		store := NewMapStorage()
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
		assertAtomicState(t, store, state, nil)

		invalid := state
		invalid.SnapshotConfiguration.ConfigServers = slices.Clone(state.SnapshotConfiguration.ConfigServers)
		invalid.SnapshotConfiguration.ConfigServers[1].Suffrage = contract.ServerSuffrage(3)
		err := func() error {
			store.mu.Lock()
			defer store.mu.Unlock()
			return store.storeStateLocked(contract.StateWrite{State: invalid, Mode: contract.ReplaceLog})
		}()
		if err == nil {
			t.Fatal("invalid snapshot server suffrage accepted")
		}
		assertAtomicState(t, store, state, nil)
	})

	t.Run("read", func(t *testing.T) {
		// Штатная атомарная запись проверяет конфигурацию снимка и принимает
		// только Voter/Nonvoter; недопустимый Suffrage — защитный вход, а не
		// состояние исправного узла. Здесь содержимое конфигурации записано в
		// корректный внешний пакет в обход проверки писателя.
		dir, state := newContractRecoverySource(t)
		before := recoveryTestFiles(t, dir)
		got, err := InspectRecoverySource(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.State, state) {
			t.Fatalf("recovery state = %+v, want %+v", got.State, state)
		}
		requireSameEntries(t, got.Entries, cleanupSuffix(4))
		if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
			t.Fatal("inspection modified valid source")
		}

		corrupt := buildState()
		corrupt.SnapshotConfiguration.ConfigServers[1].Suffrage = contract.ServerSuffrage(3)
		badDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(badDir, _logFileName), atomicBaseFile(t, corrupt, nil), 0o600); err != nil {
			t.Fatal(err)
		}
		beforeBad := recoveryTestFiles(t, badDir)
		if _, err := InspectRecoverySource(badDir); err == nil {
			t.Fatal("invalid snapshot server suffrage accepted")
		} else if !errors.Is(err, errLogCorrupt) {
			t.Fatalf("error %v is not corruption", err)
		}
		if !reflect.DeepEqual(beforeBad, recoveryTestFiles(t, badDir)) {
			t.Fatal("inspection modified corrupted source")
		}
	})
}

func TestRecoverySourceRejectsUnreadableSet(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		dir, state := newContractRecoverySource(t)
		before := recoveryTestFiles(t, dir)
		got, err := InspectRecoverySource(dir)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.State, state) {
			t.Fatalf("recovery state = %+v, want %+v", got.State, state)
		}
		requireSameEntries(t, got.Entries, cleanupSuffix(4))
		if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
			t.Fatal("inspection modified source")
		}
	})

	t.Run("short-header", func(t *testing.T) {
		// Штатный писатель публикует полные пакеты с контрольной суммой;
		// заголовок короче формата отвергается при чтении без изменения источника.
		dir, _ := newContractRecoverySource(t)
		if err := os.WriteFile(filepath.Join(dir, _logFileName), []byte{1}, 0o600); err != nil {
			t.Fatal(err)
		}
		before := recoveryTestFiles(t, dir)
		if _, err := InspectRecoverySource(dir); err == nil {
			t.Fatal("short log header accepted")
		}
		if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
			t.Fatal("inspection modified corrupted source")
		}
	})

	t.Run("corrupt-packet", func(t *testing.T) {
		// Штатный писатель публикует полные пакеты с контрольной суммой;
		// повреждение завершения пакета выполняется после рабочих операций.
		dir, _ := newContractRecoverySource(t)
		path := filepath.Join(dir, _logFileName)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		before := recoveryTestFiles(t, dir)
		if _, err := InspectRecoverySource(dir); err == nil {
			t.Fatal("corrupt atomic packet accepted")
		}
		if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
			t.Fatal("inspection modified corrupted source")
		}
	})

	t.Run("symlink", func(t *testing.T) {
		// Хранилище не создаёт симлинков .dat; тип проверяется до открытия.
		dir, _ := newContractRecoverySource(t)
		link := filepath.Join(dir, "alias.dat")
		if err := os.Symlink(_logFileName, link); err != nil {
			t.Fatal(err)
		}
		infoBefore, err := os.Lstat(link)
		if err != nil {
			t.Fatal(err)
		}
		if infoBefore.Mode()&os.ModeSymlink == 0 {
			t.Fatal("alias.dat is not a symbolic link")
		}
		targetBefore, err := os.Readlink(link)
		if err != nil {
			t.Fatal(err)
		}
		before := recoveryTestFiles(t, dir)
		if _, err := InspectRecoverySource(dir); err == nil {
			t.Fatal("symbolic link accepted as storage file")
		}
		if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
			t.Fatal("inspection modified source with symbolic link")
		}
		infoAfter, err := os.Lstat(link)
		if err != nil {
			t.Fatal(err)
		}
		targetAfter, err := os.Readlink(link)
		if err != nil {
			t.Fatal(err)
		}
		if infoAfter.Mode() != infoBefore.Mode() || targetAfter != targetBefore || targetAfter != _logFileName {
			t.Fatalf("inspection changed symbolic link: mode=%v target=%q want mode=%v target=%q",
				infoAfter.Mode(), targetAfter, infoBefore.Mode(), targetBefore)
		}
	})
}

func TestRecoverySourceConfigurationValidation(t *testing.T) {
	// Запись LogConfiguration проверяется на осмотре источника. StoreState
	// разбирает конфигурацию только в SnapshotConfigIndex и хранит Data
	// остальных записей непрозрачными, поэтому недопустимый payload — защитный
	// вход для проверки состава конфигурации Raft: хотя бы один избиратель.
	voter := contract.Configuration{ConfigServers: []contract.ConfigServer{
		{ID: 1, Address: "node1", Suffrage: contract.Voter},
	}}
	noVoter := contract.Configuration{ConfigServers: []contract.ConfigServer{
		{ID: 1, Address: "node1", Suffrage: contract.Nonvoter},
	}}
	tests := []struct {
		name    string
		data    []byte
		wantErr bool
	}{
		{name: "valid-voter", data: gobEncode(t, voter)},
		{name: "non-gob", data: []byte{1}, wantErr: true},
		{name: "no-voter", data: gobEncode(t, noVoter), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir, state := newContractRecoverySource(t)
			entries := append(cleanupSuffix(4), contract.LogEntry{
				Index: 13, Term: 1, Type: contract.LogConfiguration, Data: tt.data,
			})
			NewFileStorage(dir).StoreState(contract.StateWrite{
				State: state, Mode: contract.ReplaceLog, Entries: entries,
			})
			before := recoveryTestFiles(t, dir)
			got, err := InspectRecoverySource(dir)
			if tt.wantErr {
				if err == nil {
					t.Fatal("invalid configuration entry accepted")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.State, state) {
					t.Fatalf("recovery state = %+v, want %+v", got.State, state)
				}
				requireSameEntries(t, got.Entries, entries)
			}
			if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
				t.Fatal("inspection modified source")
			}
		})
	}
}

func assertUpgradeRefused(t *testing.T, dir string, before map[string][]byte) {
	t.Helper()
	if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
		t.Fatal("rejected upgrade modified source tree")
	}
	if _, err := os.Lstat(filepath.Join(dir, upgradeBackup)); !os.IsNotExist(err) {
		t.Fatalf("rejected upgrade left backup directory: %v", err)
	}
}

func TestUpgradeV3ScalarValidation(t *testing.T) {
	// Корректный узел сохраняет одно gob-значение currentTerm, терм
	// неотрицателен; Set не проверяет смысл payload, файловое обрамление
	// остаётся штатным. Отрицательные входы ниже — защитные.
	t.Run("valid", func(t *testing.T) {
		dir, state, entries := upgradeFixture(t, false)
		before := upgradeTree(t, dir)
		if err := UpgradeFileStorageV3(dir, nil); err != nil {
			t.Fatal(err)
		}
		assertUpgradeState(t, dir, state, entries)
		after := upgradeTree(t, dir)
		if !bytes.Equal(before[_logFileName], after[filepath.Join(upgradeBackup, _logFileName)]) {
			t.Fatal("backup log mismatch")
		}
	})

	t.Run("non-gob", func(t *testing.T) {
		dir, _, _ := upgradeFixture(t, false)
		NewFileStorage(dir).Set(stateTermKey, []byte{3, 4, 0})
		before := upgradeTree(t, dir)
		if err := UpgradeFileStorageV3(dir, nil); err == nil {
			t.Fatal("non-gob currentTerm accepted")
		}
		assertUpgradeRefused(t, dir, before)
	})

	t.Run("trailing-value", func(t *testing.T) {
		dir, _, _ := upgradeFixture(t, false)
		payload := append(gobEncode(t, 3), gobEncode(t, 4)...)
		NewFileStorage(dir).Set(stateTermKey, payload)
		before := upgradeTree(t, dir)
		if err := UpgradeFileStorageV3(dir, nil); err == nil {
			t.Fatal("trailing value after currentTerm accepted")
		}
		assertUpgradeRefused(t, dir, before)
	})

	t.Run("negative-term", func(t *testing.T) {
		dir, _, _ := upgradeFixture(t, false)
		changeUpgradeScalar(t, dir, stateTermKey, -1)
		before := upgradeTree(t, dir)
		if err := UpgradeFileStorageV3(dir, nil); err == nil {
			t.Fatal("negative currentTerm accepted")
		}
		assertUpgradeRefused(t, dir, before)
	})
}
