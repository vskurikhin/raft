package store

// Тест-копия цепочки замены из cmd: подготовка, первый старт и
// повторный старт. Файл создан скриптом оснастки; отличия от
// исходника — только квалификаторы пакетов и локальные типы флагов.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// ---- cmd/replacement_files.go

const (
	replacementMarkerName = "replacement.json"
	replacementPrepared   = "prepared"
	replacementActivated  = "activated"
)

type replacementFile interface {
	io.Reader
	io.Writer
	Sync() error
	Close() error
}
type replacementFileOps struct {
	open      func(string, int, os.FileMode) (replacementFile, error)
	mkdirAll  func(string, os.FileMode) error
	mkdirTemp func(string, string) (string, error)
	rename    func(string, string) error
	syncDir   func(string) error
}

func replacementOps() replacementFileOps {
	return replacementFileOps{
		open: func(path string, flag int, mode os.FileMode) (replacementFile, error) {
			return os.OpenFile(path, flag, mode)
		},
		mkdirAll: os.MkdirAll, mkdirTemp: os.MkdirTemp, rename: os.Rename, syncDir: syncReplacementDir,
	}
}

func syncReplacementDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func writeReplacementFile(path string, data []byte, ops *replacementFileOps) error {
	f, err := ops.open(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	n, writeErr := f.Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = io.ErrShortWrite
	}
	if writeErr != nil {
		return errors.Join(writeErr, f.Close())
	}
	return errors.Join(f.Sync(), f.Close())
}

func copyReplacementFile(from, to, want string, ops *replacementFileOps) error {
	f, err := ops.open(from, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	data, readErr := io.ReadAll(f)
	if err := errors.Join(readErr, f.Close()); err != nil {
		return err
	}
	if replacementHash(data) != want {
		return errors.New("source changed during replacement copy")
	}
	if err := ops.mkdirAll(filepath.Dir(to), 0o700); err != nil {
		return err
	}
	return writeReplacementFile(to, data, ops)
}

func prepareReplacement(r *configReplacementFlags) error {
	return prepareReplacementUsing(r, replacementOps())
}

func prepareReplacementUsing(r *configReplacementFlags, ops replacementFileOps) error {
	e, err := readReplacementEvidence(r.Prepare, r.Inventory)
	if err != nil {
		return err
	}
	source, err := canonicalReplacementDirectory(r.Source)
	if err != nil {
		return err
	}
	dest, err := filepath.Abs(r.Destination)
	if err != nil {
		return err
	}
	member, _ := e.member(e.manifest.ReplacementID)
	if r.ID != e.manifest.ReplacementID || member.Directory != dest || e.manifest.Source.Directory != source ||
		replacementWithin(source, dest) || replacementWithin(dest, source) {
		return errors.New("replacement paths or identity do not match inventory")
	}
	parent, err := canonicalReplacementDirectory(filepath.Dir(dest))
	if err != nil {
		return err
	}
	if err := replacementDestinationAbsent(dest); err != nil {
		return err
	}
	set, err := repInspectSource(source)
	if err != nil {
		return err
	}
	if err := e.validateSet(&set); err != nil {
		return err
	}
	stage, err := ops.mkdirTemp(parent, "."+filepath.Base(dest)+".preparing-")
	if err != nil {
		return err
	}
	if err := populateReplacement(stage, source, e, &ops); err != nil {
		return fmt.Errorf("replacement staging %s: %w", stage, err)
	}
	// Оператор исключает всех писателей путей; повторная проверка защищает
	// от оставшегося каталога предыдущей попытки. Каталоги не объединяются.
	if err := replacementDestinationAbsent(dest); err != nil {
		return err
	}
	if err := ops.rename(stage, dest); err != nil {
		return err
	}
	return ops.syncDir(parent)
}

func replacementDestinationAbsent(path string) error {
	_, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("replacement destination already exists")
}

func populateReplacement(stage, source string, e *replacementEvidence, ops *replacementFileOps) error {
	marker := replacementMarker{Version: 1, State: replacementPrepared, ManifestSHA256: e.hash, ID: e.manifest.ReplacementID}
	raw, err := marshalReplacementMarker(marker)
	if err != nil {
		return err
	}
	if err := writeReplacementFile(filepath.Join(stage, replacementMarkerName), raw, ops); err != nil {
		return err
	}
	if err := ops.syncDir(stage); err != nil {
		return err
	}
	files := make([]string, 0, len(e.manifest.Source.Files))
	for file := range e.manifest.Source.Files {
		files = append(files, file)
	}
	slices.Sort(files)
	dirs := map[string]bool{stage: true}
	for _, file := range files {
		if !filepath.IsLocal(file) {
			return errors.New("invalid replacement relative filename")
		}
		from, to := filepath.Join(source, file), filepath.Join(stage, file)
		if err := copyReplacementFile(from, to, e.manifest.Source.Files[file], ops); err != nil {
			return err
		}
		for dir := filepath.Dir(filepath.Join(stage, file)); dir != stage; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	// Проверка читает и исходник, и копию без их нормализации.
	for _, dir := range []string{source, stage} {
		set, err := repInspectSource(dir)
		if err != nil {
			return err
		}
		if err := e.validateSet(&set); err != nil {
			return err
		}
	}
	ordered := make([]string, 0, len(dirs))
	for dir := range dirs {
		ordered = append(ordered, dir)
	}
	slices.SortFunc(ordered, func(a, b string) int { return len(b) - len(a) })
	for _, dir := range ordered {
		if err := ops.syncDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// ---- cmd/replacement_manifest.go

const replacementUnknownRevision = "unknown"

// Инвентарь поступает отдельно от копии; его утверждения проверяет оператор.
// ConfigAddress может отличаться от RPCAddress у начального состава.
//
//nolint:tagliatelle // Файл инвентаря сохраняет точные имена полей Go.
type replacementMember struct {
	ID            int    `json:"ID"`
	ConfigAddress string `json:"ConfigAddress"`
	RPCAddress    string `json:"RPCAddress"`
	Host          string `json:"Host"`
	Directory     string `json:"Directory"`
}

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
			cfg, err = repDecodeConfig(entry.Data)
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

// ---- cmd/replacement_startup.go

//nolint:tagliatelle // Отметка сохраняет точные имена полей Go.
type replacementMarker struct {
	Version        int    `json:"Version"`
	State          string `json:"State"`
	ManifestSHA256 string `json:"ManifestSHA256"`
	ID             int    `json:"ID"`
}

func marshalReplacementMarker(marker replacementMarker) ([]byte, error) { return json.Marshal(marker) }

func checkReplacementStartup(v *configValues) error {
	return checkReplacementStartupUsing(v, replacementOps())
}

func checkReplacementStartupUsing(v *configValues, ops replacementFileOps) error {
	dir := v.DataDir
	if dir == "" {
		dir = filepath.Join("data", fmt.Sprintf("node-%d", v.Number))
	}
	path := filepath.Join(dir, replacementMarkerName)
	raw, err := readReplacementFile(path)
	if os.IsNotExist(err) && v.Replacement.Manifest == "" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("replacement marker: %w", err)
	}
	if _, err := canonicalReplacementDirectory(dir); err != nil {
		return err
	}
	var marker replacementMarker
	if err := decodeReplacementJSON(raw, &marker); err != nil {
		return err
	}
	if marker.Version != 1 || marker.ID != v.Number || len(marker.ManifestSHA256) != 64 ||
		(marker.State != replacementPrepared && marker.State != replacementActivated) {
		return errors.New("invalid replacement marker or server identity")
	}
	if marker.State == replacementActivated {
		if v.Replacement.Manifest != "" {
			return errors.New("replacement is activated; restart without replacement-manifest")
		}
		// Сначала закрепляется отметка, затем обычный v4 startup вправе
		// нормализовать короткий незавершённый хвост журнала.
		if err := syncReplacementMarker(path, &ops); err != nil {
			return err
		}
		if err := repLoadState(dir); err != nil {
			return err
		}
		_, err := repInspectSource(dir)
		return err
	}
	if v.Replacement.Manifest == "" || !v.MaintenanceStdin || v.Replacement.ID != v.Number || v.PprofAddress != "" {
		return errors.New("prepared replacement requires authorized maintenance first start")
	}
	e, err := readReplacementEvidence(v.Replacement.Manifest, v.Replacement.Inventory)
	if err != nil {
		return err
	}
	member, _ := e.member(v.Number)
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if e.manifest.ReplacementID != v.Number || e.hash != marker.ManifestSHA256 || member.Directory != abs ||
		v.RPCAddress == nil || member.RPCAddress != v.RPCAddress.String() {
		return errors.New("replacement startup identity, address or manifest mismatch")
	}
	set, err := repInspectSource(dir)
	if err != nil {
		return err
	}
	if err := e.validateSet(&set); err != nil {
		return err
	}
	marker.State = replacementActivated
	return activateReplacement(dir, marker, &ops)
}

func syncReplacementMarker(path string, ops *replacementFileOps) error {
	f, err := ops.open(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := ops.syncDir(filepath.Dir(path)); err != nil {
		return err
	}
	return ops.syncDir(filepath.Dir(filepath.Dir(path)))
}

func activateReplacement(dir string, marker replacementMarker, ops *replacementFileOps) error {
	// Отдельное временное имя оставляет старую полную отметку до rename.
	temp, err := ops.mkdirTemp(dir, ".activation-")
	if err != nil {
		return err
	}
	raw, err := marshalReplacementMarker(marker)
	if err != nil {
		return err
	}
	path := filepath.Join(temp, replacementMarkerName)
	if err := writeReplacementFile(path, raw, ops); err != nil {
		return err
	}
	if err := ops.syncDir(temp); err != nil {
		return err
	}
	if err := ops.rename(path, filepath.Join(dir, replacementMarkerName)); err != nil {
		return err
	}
	if err := ops.syncDir(dir); err != nil {
		return err
	}
	return ops.syncDir(filepath.Dir(dir))
}
