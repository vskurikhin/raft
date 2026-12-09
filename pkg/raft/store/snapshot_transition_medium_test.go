package store

import (
	"bytes"
	"fmt"
	"io"
	"path/filepath"
)

// WAL и снимки используют одни inode и записи каталогов. Адаптер добавляет
// к модели снимков только операции файлов журнала, включая замену имени.
type transitionFile struct{ *snapshotHandle }

func (f *transitionFile) WriteAt(p []byte, off int64) (int, error) {
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return 0, err
	}
	return f.Write(p)
}

func (f *transitionFile) ReadAt(p []byte, off int64) (int, error) {
	if err := f.valid(); err != nil {
		return 0, err
	}
	return bytes.NewReader(f.medium.nodes[f.inode].data).ReadAt(p, off)
}

func transitionOpen(m *snapshotMedium, path string, create bool) (*transitionFile, error) {
	f, err := m.open(path, create)
	if err != nil {
		return nil, err
	}
	return &transitionFile{f.(*snapshotHandle)}, nil
}

func transitionWrite(m *snapshotMedium) writeSeam {
	return writeSeam{
		createTmp:   func(_, name string) (writeAtFile, error) { return transitionOpen(m, name, true) },
		writeHeader: writeHeaderAt, writePayload: writePayloadAt,
		syncFile:  func(f writeAtFile) error { return f.(*transitionFile).Sync() },
		closeFile: func(f writeAtFile) error { return f.(*transitionFile).Close() },
		rename: func(_, from, to string) error {
			return m.operation("replace:"+from+":"+to, func() error {
				parent, source, err := m.parent(from)
				if err != nil {
					return err
				}
				targetParent, target, err := m.parent(to)
				if err != nil {
					return err
				}
				if parent != targetParent {
					return fmt.Errorf("cross-directory WAL replacement")
				}
				id, err := m.resolve(from)
				if err != nil {
					return err
				}
				delete(m.nodes[parent].entries, source)
				m.nodes[parent].entries[target] = id
				m.renames = append(m.renames, snapshotRename{parent, source, target, id})
				return nil
			})
		},
		syncDir: m.syncDir,
		openLog: func(dir, name string) (writeAtFile, int64, error) {
			f, err := transitionOpen(m, filepath.Join(dir, name), false)
			if err != nil {
				return nil, 0, err
			}
			return f, int64(len(m.nodes[f.inode].data)), nil
		},
		writeLog: writeLogAt,
	}
}

func transitionRead(m *snapshotMedium) readSeam {
	return readSeam{
		readDir: func(dir string) ([]entry, error) {
			list, err := m.readDir(dir)
			var result []entry
			for _, e := range list {
				typ := entryRegular
				if e.IsDir() {
					typ = entryDir
				}
				result = append(result, entry{name: e.Name(), typ: typ})
			}
			return result, err
		},
		lstat: func(dir, name string) (entryType, error) {
			info, err := m.stat(filepath.Join(dir, name))
			if err != nil {
				return entryOther, err
			}
			if info.IsDir() {
				return entryDir, nil
			}
			return entryRegular, nil
		},
		openRegular: func(dir, name string) (readFile, int64, error) {
			f, err := transitionOpen(m, filepath.Join(dir, name), false)
			if err != nil {
				return nil, 0, err
			}
			return f, int64(len(m.nodes[f.inode].data)), nil
		},
		readAll: readAllAt, readWhole: readWholeAt,
		closeRead: func(f readFile) error { return f.(*transitionFile).Close() },
	}
}

// Исходы незакреплённых имён WAL и снимков выбираются независимо;
// Sync каталога никогда не закрепляет данные файлов.
func transitionCrash(m *snapshotMedium, snapshotNames, walName bool) {
	for _, r := range m.renames {
		persist := snapshotNames
		if filepath.Ext(r.to) == ".dat" {
			persist = walName
		}
		if persist {
			delete(m.nodes[r.parent].durableEntries, r.from)
			m.nodes[r.parent].durableEntries[r.to] = r.inode
		}
	}
	if snapshotNames {
		for _, d := range m.deletes {
			delete(m.nodes[d.parent].durableEntries, d.name)
		}
	}
	m.crash(false)
}
