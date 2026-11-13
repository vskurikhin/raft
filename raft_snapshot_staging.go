package raft

import (
	"errors"
	"io"
	"io/fs"
)

// stagingSnapshotSink разрешает Persist завершить ввод, но публикует
// временный объект только CM после захвата блокировки снимков.
type stagingSnapshotSink struct {
	SnapshotSink

	closed   bool
	canceled bool
	err      error
}

func (s *stagingSnapshotSink) Write(p []byte) (int, error) {
	if s.closed || s.canceled {
		return 0, fs.ErrClosed
	}
	if s.err != nil {
		return 0, s.err
	}
	n, err := s.SnapshotSink.Write(p)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	s.err = err
	return n, err
}

func (s *stagingSnapshotSink) Close() error { s.closed = true; return s.err }

func (s *stagingSnapshotSink) Cancel() error {
	if !s.canceled {
		s.canceled = true
		s.closed = true
		s.err = errors.Join(s.err, s.SnapshotSink.Cancel())
	}
	return s.err
}

func (s *stagingSnapshotSink) complete() error {
	if s.canceled {
		return errors.Join(errors.New("snapshot persistence canceled"), s.err)
	}
	return s.Close()
}
