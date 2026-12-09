package store

import (
	"bufio"
	"encoding/gob"
	"errors"
	"hash"
	"path/filepath"
	"sync"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// FileSnapshotSink пишет во временный каталог. Порядок блокировок:
// mutex приёмника, затем mutex хранилища; обратного порядка нет.
type FileSnapshotSink struct {
	mu        sync.Mutex
	store     *FileSnapshot
	ops       snapshotFileOps
	dir       string
	meta      fileSnapshotMeta
	stateFile snapshotFile
	stateHash hash.Hash32
	buffered  *bufio.Writer
	closed    bool
	published bool
	cancelled bool
	err       error
}

var _ contract.SnapshotSink = (*FileSnapshotSink)(nil)

// Write сохраняет первую ошибку записи для последующих операций.
func (s *FileSnapshotSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	if s.closed {
		return 0, errors.New("raft: snapshot sink is closed")
	}
	n, err := s.buffered.Write(p)
	s.err = err
	return n, err
}

// Close закрепляет файлы, их имена, затем имя опубликованного каталога.
// Управляемый режим сохраняет все прежние снимки до явной очистки.
func (s *FileSnapshotSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return s.err
	}
	s.closed = true
	s.err = s.finishStateLocked()
	if s.err != nil {
		return s.err
	}
	if err := s.writeMeta(); err != nil {
		s.err = err
		return err
	}
	if err := s.ops.syncDir(s.dir); err != nil {
		s.err = err
		return err
	}
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	finalPath := filepath.Join(s.store.path, s.meta.ID)
	if err := snapshotNameAvailable(&s.ops, finalPath); err != nil {
		s.err = err
		return err
	}
	if err := s.ops.rename(s.dir, finalPath); err != nil {
		s.err = err
		return err
	}
	// После переименования Cancel больше не владеет именем объекта.
	s.published = true
	s.err = s.ops.syncDir(s.store.path)
	if s.err == nil && !s.store.managed {
		s.err = s.store.reapLocked("")
	}
	return s.err
}

// Требует удержания s.mu.
func (s *FileSnapshotSink) finishStateLocked() error {
	err := s.err
	if err == nil {
		err = s.buffered.Flush()
	}
	if err == nil {
		err = s.ops.syncFile(s.stateFile)
	}
	err = errors.Join(err, s.closeStateLocked())
	if err != nil {
		return err
	}
	info, err := s.ops.stat(filepath.Join(s.dir, _stateFileName))
	if err != nil {
		return err
	}
	s.meta.Size = info.Size()
	s.meta.CRC = s.stateHash.Sum(nil)
	return nil
}

// Требует удержания s.mu. Владение дескриптором прекращается даже при ошибке Close.
func (s *FileSnapshotSink) closeStateLocked() error {
	if s.stateFile == nil {
		return nil
	}
	fh := s.stateFile
	s.stateFile = nil
	return s.ops.closeFile(fh)
}

func (s *FileSnapshotSink) writeMeta() error {
	fh, err := s.ops.create(filepath.Join(s.dir, _metaFileName))
	if err != nil {
		return err
	}
	err = gob.NewEncoder(snapshotWriter{file: fh, write: s.ops.write}).Encode(&s.meta)
	if err == nil {
		err = s.ops.syncFile(fh)
	}
	return errors.Join(err, s.ops.closeFile(fh))
}

// Cancel удаляет только собственный неопубликованный каталог.
// После неуспешного Close выполняется очистка с сохранением первой ошибки.
func (s *FileSnapshotSink) Cancel() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published || s.cancelled {
		return s.err
	}
	s.closed, s.cancelled = true, true
	s.err = errors.Join(s.err, s.closeStateLocked(), s.ops.removeAll(s.dir), s.ops.syncDir(s.store.path))
	return s.err
}

// ID неизменен в течение жизни приёмника.
func (s *FileSnapshotSink) ID() string { return s.meta.ID }
