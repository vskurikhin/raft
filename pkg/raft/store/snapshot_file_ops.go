package store

import (
	"errors"
	"io"
	"io/fs"
	"os"
)

// snapshotFile отделяет дескриптор снимка от конкретной файловой системы.
type snapshotFile interface {
	io.Reader
	io.Writer
	io.Seeker
	Stat() (fs.FileInfo, error)
	Sync() error
	Close() error
}

// snapshotFileOps копируется при создании хранилища и каждого приёмника.
// После создания экземпляра набор операций не изменяется.
type snapshotFileOps struct {
	mkdir     func(string, fs.FileMode) error
	mkdirAll  func(string, fs.FileMode) error
	create    func(string) (snapshotFile, error)
	open      func(string) (snapshotFile, error)
	write     func(snapshotFile, []byte) (int, error)
	syncFile  func(snapshotFile) error
	closeFile func(snapshotFile) error
	stat      func(string) (fs.FileInfo, error)
	readDir   func(string) ([]fs.DirEntry, error)
	rename    func(string, string) error
	syncDir   func(string) error
	remove    func(string) error
	removeAll func(string) error
}

func defaultSnapshotFileOps() snapshotFileOps {
	return snapshotFileOps{
		mkdir: os.Mkdir, mkdirAll: os.MkdirAll,
		create:    func(path string) (snapshotFile, error) { return os.Create(path) },
		open:      func(path string) (snapshotFile, error) { return os.Open(path) },
		write:     func(f snapshotFile, p []byte) (int, error) { return f.Write(p) },
		syncFile:  func(f snapshotFile) error { return f.Sync() },
		closeFile: func(f snapshotFile) error { return f.Close() },
		stat:      os.Stat, readDir: os.ReadDir, rename: os.Rename,
		syncDir: func(path string) error {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			return errors.Join(f.Sync(), f.Close())
		},
		remove: os.Remove, removeAll: os.RemoveAll,
	}
}

// snapshotWriter записывает данные в snapshotFile через подменяемую
// функцию. Если она вернула число байт, отличное от запрошенного,
// и не сообщила об ошибке, Write возвращает io.ErrShortWrite.
type snapshotWriter struct {
	file  snapshotFile
	write func(snapshotFile, []byte) (int, error)
}

func (w snapshotWriter) Write(p []byte) (int, error) {
	n, err := w.write(w.file, p)
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}
