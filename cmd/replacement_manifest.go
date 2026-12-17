package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const replacementUnknownRevision = "unknown"

// replacementMember описывает узел в инвентарном файле JSON.
// ConfigAddress — адрес из конфигурации кластера, RPCAddress — адрес
// для RPC. У исходных узлов они могут различаться, у нового узла должны
// совпадать. Directory содержит абсолютный путь к данным на машине Host.
//
//nolint:tagliatelle // Файл инвентаря сохраняет точные имена полей Go.
type replacementMember struct {
	ID            int    `json:"ID"`
	ConfigAddress string `json:"ConfigAddress"`
	RPCAddress    string `json:"RPCAddress"`
	Host          string `json:"Host"`
	Directory     string `json:"Directory"`
}

// replacementInventory содержит сведения оператора для проверки замены узла.
// Файл JSON поступает отдельно от копии данных. ManifestSHA256 связывает
// его с манифестом, Members описывает зафиксированный состав кластера,
// UsedIDs перечисляет ранее использованные идентификаторы, а RetiredID
// указывает на выбывающий узел. Оператор подтверждает остановку источника,
// проверку кворума и исключительное использование каталогов.
//
//nolint:tagliatelle // Файл инвентаря сохраняет точные имена полей Go.
type replacementInventory struct {
	ManifestSHA256 string              `json:"ManifestSHA256"`
	Provenance     string              `json:"Provenance"`
	UsedIDs        []int               `json:"UsedIDs"`
	Members        []replacementMember `json:"Members"`
	RetiredID      int                 `json:"RetiredID"`
	SourceStopped  bool                `json:"SourceStopped"`
	QuorumVerified bool                `json:"QuorumVerified"`
	ExclusivePaths bool                `json:"ExclusivePaths"`
}

type replacementEvidence struct {
	manifest  raft.RecoveryManifest
	inventory replacementInventory
	hash      string
}

func replacementHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func decodeReplacementJSON(data []byte, target any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("expected exactly one replacement JSON object")
	}
	return nil
}

func readReplacementFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("replacement input must be a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	opened, statErr := f.Stat()
	if statErr != nil || !os.SameFile(info, opened) {
		return nil, errors.Join(errors.New("replacement input changed while opening"), statErr, f.Close())
	}
	data, readErr := io.ReadAll(f)
	return data, errors.Join(readErr, f.Close())
}

func readReplacementEvidence(manifestPath, inventoryPath string) (*replacementEvidence, error) {
	raw, err := readReplacementFile(manifestPath)
	if err != nil {
		return nil, err
	}
	inventory, err := readReplacementFile(inventoryPath)
	if err != nil {
		return nil, err
	}
	e := &replacementEvidence{hash: replacementHash(raw)}
	if err := decodeReplacementJSON(inventory, &e.inventory); err != nil {
		return nil, err
	}
	if e.hash != e.inventory.ManifestSHA256 {
		return nil, errors.New("manifest SHA-256 does not match independent inventory")
	}
	// Вложенные существующие типы сохраняют исходный формат JSON.
	if err := decodeReplacementJSON(raw, &e.manifest); err != nil {
		return nil, err
	}
	if err := e.validateProvenance(); err != nil {
		return nil, err
	}
	if err := e.validateInventoryMembers(); err != nil {
		return nil, err
	}
	m := &e.manifest
	for _, path := range []string{manifestPath, inventoryPath} {
		abs, err := filepath.Abs(path)
		if err != nil {
			return nil, err
		}
		for _, id := range []int{m.SourceID, m.ReplacementID} {
			member, _ := e.member(id)
			if replacementWithin(member.Directory, abs) {
				return nil, errors.New("manifest and inventory must be outside source and destination")
			}
		}
	}
	return e, nil
}

func (e *replacementEvidence) validateProvenance() error {
	m, inv := &e.manifest, &e.inventory
	if m.Version != 1 || m.RequestID == "" || m.ProgramRevision == "" ||
		m.ProgramRevision == replacementUnknownRevision || m.CreatedUTC.IsZero() ||
		m.SourceID < 0 || m.ReplacementID < 0 || m.SourceID == m.ReplacementID || inv.Provenance == "" || !inv.QuorumVerified ||
		!inv.SourceStopped || !inv.ExclusivePaths {
		return errors.New("unknown recovery provenance or incomplete operator inventory")
	}
	if slices.Contains(inv.UsedIDs, m.ReplacementID) || !slices.Contains(inv.UsedIDs, m.SourceID) ||
		!slices.Contains(inv.UsedIDs, inv.RetiredID) || inv.RetiredID == m.SourceID || inv.RetiredID == m.ReplacementID {
		return errors.New("replacement identity was used before or retired identity is invalid")
	}
	source, ok := e.member(m.SourceID)
	if !ok || source.Directory != m.Source.Directory || !replacementHasRole(m.Checkpoint.Committed, m.SourceID, raft.Voter) ||
		!replacementHasRole(m.Checkpoint.Committed, inv.RetiredID, raft.Voter) {
		return errors.New("inventory source or retired voter mismatch")
	}
	return nil
}

func (e *replacementEvidence) validateInventoryMembers() error {
	m, inv := &e.manifest, &e.inventory
	seen := map[int]bool{}
	locations := map[string]bool{}
	directories := map[string]bool{}
	for _, member := range inv.Members {
		if member.ID < 0 || seen[member.ID] || member.Host == "" || member.RPCAddress == "" || member.ConfigAddress == "" ||
			!filepath.IsAbs(member.Directory) {
			return errors.New("incomplete or ambiguous inventory member")
		}
		location, directory := member.Host+"\x00"+member.RPCAddress, member.Host+"\x00"+member.Directory
		if locations[location] || directories[directory] {
			return errors.New("ambiguous inventory address or directory")
		}
		locations[location], directories[directory] = true, true
		if member.ID == m.ReplacementID && member.RPCAddress != member.ConfigAddress {
			return errors.New("replacement RPC address differs from committed Nonvoter address")
		}
		seen[member.ID] = true
	}
	if len(seen) != len(m.Checkpoint.Committed.ConfigServers) {
		return errors.New("inventory does not cover committed configuration")
	}
	for _, server := range m.Checkpoint.Committed.ConfigServers {
		member, ok := e.member(int(server.ID))
		if !ok || member.ConfigAddress != string(server.Address) ||
			(int(server.ID) != m.ReplacementID && !slices.Contains(inv.UsedIDs, int(server.ID))) {
			return errors.New("inventory configuration mismatch")
		}
	}
	return nil
}

func (e *replacementEvidence) member(id int) (replacementMember, bool) {
	for _, member := range e.inventory.Members {
		if member.ID == id {
			return member, true
		}
	}
	return replacementMember{}, false
}

func replacementWithin(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

func replacementHasRole(cfg raft.Configuration, id int, role raft.ServerSuffrage) bool {
	for _, member := range cfg.ConfigServers {
		if int(member.ID) == id {
			return member.Suffrage == role
		}
	}
	return false
}

func (e *replacementEvidence) validateSet(set *contract.RecoverySet) error {
	m, c := &e.manifest, &e.manifest.Checkpoint
	if c.Role != raft.Leader.String() || c.Term < 0 || c.CommitIndex < 0 || c.AppliedIndex < c.CommitIndex ||
		c.CommittedIndex != c.LatestIndex || !reflect.DeepEqual(c.Committed, c.Latest) ||
		!replacementHasRole(c.Committed, m.ReplacementID, raft.Nonvoter) {
		return errors.New("invalid replacement checkpoint or Nonvoter configuration")
	}
	if !reflect.DeepEqual(m.Source.State, set.State) || !reflect.DeepEqual(m.Source.Snapshot, set.Snapshot) ||
		!maps.Equal(m.Source.Files, set.Files) || set.State.CurrentTerm < c.Term {
		return errors.New("replacement files or state differ from manifest")
	}
	first, last := -1, -1
	if len(set.Entries) > 0 {
		first, last = set.Entries[0].Index, set.Entries[len(set.Entries)-1].Index
	}
	if first != m.FirstLogIndex || last != m.LastLogIndex {
		return errors.New("replacement log bounds differ from manifest")
	}
	boundary := -1
	cfg, index := raft.Configuration{}, -1
	if set.Snapshot != nil {
		boundary, cfg, index = set.Snapshot.Index, set.Snapshot.Configuration, set.Snapshot.ConfigIndex
	}
	next := boundary + 1
	for _, entry := range set.Entries {
		if entry.Index <= boundary {
			continue
		}
		if entry.Index != next {
			return errors.New("replacement suffix is incomplete")
		}
		next++
		if entry.Type == raft.LogConfiguration {
			var err error
			cfg, err = raft.DecodeConfiguration(entry.Data)
			if err != nil {
				return err
			}
			index = entry.Index
			if entry.Index >= c.CommittedIndex && !replacementHasRole(cfg, m.ReplacementID, raft.Nonvoter) {
				return errors.New("replacement configuration promotes or removes the new ID")
			}
		}
	}
	if next <= c.CommitIndex || index != c.CommittedIndex || !reflect.DeepEqual(cfg, c.Committed) {
		return errors.New("replacement set does not cover checkpoint and committed configuration")
	}
	return nil
}

func canonicalReplacementDirectory(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", errors.New("replacement path is not a directory")
	}
	return abs, nil
}
