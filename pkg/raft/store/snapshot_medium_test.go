package store

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// snapshotMedium моделирует файловую систему, в которой содержимое файлов
// и записи каталогов синхронизируются независимо.
type snapshotMedium struct {
	nodes      map[int]*snapshotInode
	next       int
	generation int
	events     []string
	hook       func(string)
	renames    []snapshotRename
	deletes    []snapshotDelete
}

type snapshotInode struct {
	dir                     bool
	data, durableData       []byte
	entries, durableEntries map[string]int
}

type snapshotRename struct {
	parent   int
	from, to string
	inode    int
}
type snapshotDelete struct {
	parent int
	name   string
}
type snapshotCrash struct{}

func newSnapshotMedium() *snapshotMedium {
	m := &snapshotMedium{nodes: make(map[int]*snapshotInode)}
	m.allocate(true)
	return m
}

func (m *snapshotMedium) allocate(dir bool) int {
	id := m.next
	m.next++
	m.nodes[id] = &snapshotInode{dir: dir, entries: make(map[string]int), durableEntries: make(map[string]int)}
	return id
}

func (m *snapshotMedium) emit(event string) {
	m.events = append(m.events, event)
	if m.hook != nil {
		m.hook(event)
	}
}

func (m *snapshotMedium) operation(name string, fn func() error) error {
	m.emit("before:" + name)
	err := fn()
	m.emit("after:" + name)
	return err
}

func (m *snapshotMedium) resolve(path string) (int, error) {
	id := 0
	for _, name := range strings.Split(strings.Trim(filepath.Clean(path), "/"), "/") {
		if name == "" || name == "." {
			continue
		}
		node := m.nodes[id]
		child, ok := node.entries[name]
		if !node.dir || !ok {
			return 0, fs.ErrNotExist
		}
		id = child
	}
	return id, nil
}

func (m *snapshotMedium) parent(path string) (int, string, error) {
	id, err := m.resolve(filepath.Dir(path))
	return id, filepath.Base(path), err
}

func (m *snapshotMedium) mkdir(path string, _ fs.FileMode) error {
	return m.operation("mkdir:"+path, func() error {
		p, name, err := m.parent(path)
		if err != nil {
			return err
		}
		if _, ok := m.nodes[p].entries[name]; ok {
			return fs.ErrExist
		}
		m.nodes[p].entries[name] = m.allocate(true)
		return nil
	})
}

func (m *snapshotMedium) mkdirAll(path string, mode fs.FileMode) error {
	return m.operation("mkdirAll:"+path, func() error {
		if _, err := m.resolve(path); err == nil {
			return nil
		}
		if err := m.mkdirAll(filepath.Dir(path), mode); err != nil {
			return err
		}
		return m.mkdir(path, mode)
	})
}

func (m *snapshotMedium) open(path string, create bool) (snapshotFile, error) {
	var h *snapshotHandle
	operation := "open:"
	if create {
		operation = "create:"
	}
	err := m.operation(operation+path, func() error {
		id, err := m.resolve(path)
		if create {
			if err != nil {
				p, name, e := m.parent(path)
				if e != nil {
					return e
				}
				id = m.allocate(false)
				m.nodes[p].entries[name] = id
			} else {
				m.nodes[id].data = nil
			}
		} else if err != nil {
			return err
		}
		h = &snapshotHandle{medium: m, inode: id, path: path, generation: m.generation}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return h, nil
}

func (m *snapshotMedium) syncDir(path string) error {
	return m.operation("syncDir:"+path, func() error {
		id, err := m.resolve(path)
		if err != nil {
			return err
		}
		m.nodes[id].durableEntries = maps.Clone(m.nodes[id].entries)
		kept := m.renames[:0]
		for _, r := range m.renames {
			if r.parent != id {
				kept = append(kept, r)
			}
		}
		m.renames = kept
		deletions := m.deletes[:0]
		for _, d := range m.deletes {
			if d.parent != id {
				deletions = append(deletions, d)
			}
		}
		m.deletes = deletions
		return nil
	})
}

func (m *snapshotMedium) rename(from, to string) error {
	return m.operation("rename:"+from+":"+to, func() error {
		p, name, err := m.parent(from)
		if err != nil {
			return err
		}
		q, target, err := m.parent(to)
		if err != nil {
			return err
		}
		if p != q {
			return fmt.Errorf("cross-directory rename is outside this model")
		}
		id, ok := m.nodes[p].entries[name]
		if !ok {
			return fs.ErrNotExist
		}
		if _, ok := m.nodes[p].entries[target]; ok {
			return fs.ErrExist
		}
		delete(m.nodes[p].entries, name)
		m.nodes[p].entries[target] = id
		m.renames = append(m.renames, snapshotRename{p, name, target, id})
		return nil
	})
}

func (m *snapshotMedium) remove(path string) error {
	return m.operation("remove:"+path, func() error {
		p, name, err := m.parent(path)
		if err != nil {
			return err
		}
		if _, ok := m.nodes[p].entries[name]; !ok {
			return fs.ErrNotExist
		}
		delete(m.nodes[p].entries, name)
		m.deletes = append(m.deletes, snapshotDelete{p, name})
		return nil
	})
}

func (m *snapshotMedium) removeAll(path string) error {
	return m.operation("removeAll:"+path, func() error {
		id, err := m.resolve(path)
		if err != nil {
			return nil
		}
		names := make([]string, 0, len(m.nodes[id].entries))
		for name := range m.nodes[id].entries {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if err := m.removeAll(filepath.Join(path, name)); err != nil {
				return err
			}
		}
		return m.remove(path)
	})
}

// crash восстанавливает данные по состоянию на момент последней
// синхронизации каждого файла и делает открытые дескрипторы недействительными.
// Если persistNames равен true, модель сохраняет также несинхронизированные
// переименования и удаления, иначе отменяет их.
func (m *snapshotMedium) crash(persistNames bool) {
	m.hook = nil
	if persistNames {
		for _, r := range m.renames {
			delete(m.nodes[r.parent].durableEntries, r.from)
			m.nodes[r.parent].durableEntries[r.to] = r.inode
		}
		for _, d := range m.deletes {
			delete(m.nodes[d.parent].durableEntries, d.name)
		}
	}
	for _, node := range m.nodes {
		node.data = bytes.Clone(node.durableData)
		node.entries = maps.Clone(node.durableEntries)
	}
	m.renames = nil
	m.deletes = nil
	m.generation++
}

func (m *snapshotMedium) stat(path string) (fs.FileInfo, error) {
	var info fs.FileInfo
	err := m.operation("stat:"+path, func() error {
		id, err := m.resolve(path)
		if err != nil {
			return err
		}
		node := m.nodes[id]
		info = snapshotInfo{name: filepath.Base(path), dir: node.dir, size: int64(len(node.data))}
		return nil
	})
	return info, err
}

func (m *snapshotMedium) readDir(path string) ([]fs.DirEntry, error) {
	var entries []fs.DirEntry
	err := m.operation("readDir:"+path, func() error {
		id, err := m.resolve(path)
		if err != nil {
			return err
		}
		for name, child := range m.nodes[id].entries {
			n := m.nodes[child]
			entries = append(entries, fs.FileInfoToDirEntry(snapshotInfo{name: name, dir: n.dir, size: int64(len(n.data))}))
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		return nil
	})
	return entries, err
}

func (m *snapshotMedium) ops() snapshotFileOps {
	return snapshotFileOps{
		mkdir: m.mkdir, mkdirAll: m.mkdirAll,
		create:   func(path string) (snapshotFile, error) { return m.open(path, true) },
		open:     func(path string) (snapshotFile, error) { return m.open(path, false) },
		write:    func(f snapshotFile, p []byte) (int, error) { return f.Write(p) },
		syncFile: func(f snapshotFile) error { return f.Sync() }, closeFile: func(f snapshotFile) error { return f.Close() },
		stat: m.stat, readDir: m.readDir, rename: m.rename, syncDir: m.syncDir, remove: m.remove, removeAll: m.removeAll,
	}
}

type snapshotInfo struct {
	name string
	dir  bool
	size int64
}

func (i snapshotInfo) Name() string { return i.name }
func (i snapshotInfo) Size() int64  { return i.size }
func (i snapshotInfo) Mode() fs.FileMode {
	if i.dir {
		return fs.ModeDir | 0o700
	}
	return 0o600
}
func (i snapshotInfo) ModTime() time.Time { return time.Time{} }
func (i snapshotInfo) IsDir() bool        { return i.dir }
func (i snapshotInfo) Sys() any           { return nil }

type snapshotHandle struct {
	medium     *snapshotMedium
	inode      int
	path       string
	offset     int64
	generation int
	closed     bool
}

func (h *snapshotHandle) valid() error {
	if h.closed || h.generation != h.medium.generation {
		return fs.ErrClosed
	}
	return nil
}
func (h *snapshotHandle) Read(p []byte) (int, error) {
	if err := h.valid(); err != nil {
		return 0, err
	}
	data := h.medium.nodes[h.inode].data
	if h.offset >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(p, data[h.offset:])
	h.offset += int64(n)
	return n, nil
}
func (h *snapshotHandle) Write(p []byte) (int, error) {
	n := 0
	err := h.medium.operation("write:"+h.path, func() error {
		if err := h.valid(); err != nil {
			return err
		}
		node := h.medium.nodes[h.inode]
		end := h.offset + int64(len(p))
		if end > int64(len(node.data)) {
			node.data = append(node.data, make([]byte, end-int64(len(node.data)))...)
		}
		n = copy(node.data[h.offset:], p)
		h.offset += int64(n)
		return nil
	})
	return n, err
}
func (h *snapshotHandle) Seek(offset int64, whence int) (int64, error) {
	if err := h.valid(); err != nil {
		return 0, err
	}
	switch whence {
	case io.SeekStart:
		h.offset = offset
	case io.SeekCurrent:
		h.offset += offset
	case io.SeekEnd:
		h.offset = int64(len(h.medium.nodes[h.inode].data)) + offset
	default:
		return 0, fmt.Errorf("invalid seek")
	}
	return h.offset, nil
}
func (h *snapshotHandle) Stat() (fs.FileInfo, error) {
	if err := h.valid(); err != nil {
		return nil, err
	}
	n := h.medium.nodes[h.inode]
	return snapshotInfo{name: filepath.Base(h.path), dir: n.dir, size: int64(len(n.data))}, nil
}
func (h *snapshotHandle) Sync() error {
	return h.medium.operation("syncFile:"+h.path, func() error {
		if err := h.valid(); err != nil {
			return err
		}
		n := h.medium.nodes[h.inode]
		n.durableData = bytes.Clone(n.data)
		return nil
	})
}
func (h *snapshotHandle) Close() error {
	return h.medium.operation("closeFile:"+h.path, func() error {
		if err := h.valid(); err != nil {
			return err
		}
		h.closed = true
		return nil
	})
}
