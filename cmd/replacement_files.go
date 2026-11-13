package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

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

func prepareReplacement(r *config.ReplacementFlags) error {
	return prepareReplacementUsing(r, replacementOps())
}

func prepareReplacementUsing(r *config.ReplacementFlags, ops replacementFileOps) error {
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
	set, err := store.InspectRecoverySource(source)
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
		set, err := store.InspectRecoverySource(dir)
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
