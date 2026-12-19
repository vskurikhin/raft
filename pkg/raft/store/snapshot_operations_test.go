package store

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileSnapshotOperationsDoNotBypass(t *testing.T) {
	// Модель проверяет порядок; эта проверка защищает саму возможность
	// подменить физические операции, включая записи буфера и кодека.
	for _, name := range []string{"file_snapshot_store.go", "file_snapshot_sink.go"} {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range file.Imports {
			if imp.Path.Value == `"os"` {
				t.Errorf("direct filesystem import in %s", name)
			}
		}
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if selector.Sel.Name == "Sync" {
				t.Errorf("direct sync bypass in %s", name)
			}
			if receiver, ok := selector.X.(*ast.Ident); ok && (receiver.Name == "fh" || receiver.Name == "file") && (selector.Sel.Name == "Close" || selector.Sel.Name == "Write") {
				t.Errorf("direct handle operation %s in %s", selector.Sel.Name, name)
			}
			return true
		})
	}
}

func TestFileSnapshotConstructorErrors(t *testing.T) {
	for _, phase := range []string{"mkdirAll", "syncDir", "create", "closeFile", "remove"} {
		t.Run(phase, func(t *testing.T) {
			base := defaultSnapshotFileOps()
			ops := base
			failure := errors.New("constructor failure")
			switch phase {
			case "mkdirAll":
				ops.mkdirAll = func(string, fs.FileMode) error { return failure }
			case "syncDir":
				ops.syncDir = func(string) error { return failure }
			case "create":
				ops.create = func(string) (snapshotFile, error) { return nil, failure }
			case "closeFile":
				ops.closeFile = func(f snapshotFile) error { return errors.Join(failure, base.closeFile(f)) }
			case "remove":
				ops.remove = func(string) error { return failure }
			}
			if _, err := newFileSnapshot(t.TempDir(), 1, ops); !errors.Is(err, failure) {
				t.Fatalf("constructor error: %v", err)
			}
		})
	}
}

func TestFileSnapshotInventoryAndCreateErrors(t *testing.T) {
	for _, phase := range []string{"mkdir", "stat", "create-state", "readDir", "open", "close-meta-read"} {
		t.Run(phase, func(t *testing.T) {
			base := defaultSnapshotFileOps()
			ops := base
			armed := false
			failure := errors.New("snapshot operation failure")
			ops.mkdir = func(path string, mode fs.FileMode) error {
				if armed && phase == "mkdir" {
					return failure
				}
				return base.mkdir(path, mode)
			}
			ops.stat = func(path string) (fs.FileInfo, error) {
				if armed && phase == "stat" {
					return nil, failure
				}
				return base.stat(path)
			}
			ops.create = func(path string) (snapshotFile, error) {
				if armed && phase == "create-state" && filepath.Base(path) == _stateFileName {
					return nil, failure
				}
				return base.create(path)
			}
			ops.readDir = func(path string) ([]fs.DirEntry, error) {
				if armed && phase == "readDir" {
					return nil, failure
				}
				return base.readDir(path)
			}
			ops.open = func(path string) (snapshotFile, error) {
				if armed && phase == "open" {
					return nil, failure
				}
				return base.open(path)
			}
			ops.closeFile = func(f snapshotFile) error {
				err := base.closeFile(f)
				if armed && phase == "close-meta-read" {
					return errors.Join(failure, err)
				}
				return err
			}
			s, err := newFileSnapshot(t.TempDir(), 1, ops)
			if err != nil {
				t.Fatal(err)
			}
			active := managedWrite(t, s, 1)
			armed = true
			switch phase {
			case "mkdir", "stat", "create-state":
				_, err = s.Create(2, 1, 2, testConfig())
			default:
				_, err = s.List()
			}
			if !errors.Is(err, failure) {
				t.Fatalf("error hidden: %v", err)
			}
			armed = false
			requireSnapshot(t, s, active, []byte("state"))
		})
	}
}

func TestFileSnapshotErrorJoinsCleanup(t *testing.T) {
	base := defaultSnapshotFileOps()
	ops := base
	armed := false
	writeErr := errors.New("write failure")
	closeErr := errors.New("close failure")
	removeErr := errors.New("remove failure")
	ops.write = func(f snapshotFile, p []byte) (int, error) {
		if armed {
			return 0, writeErr
		}
		return base.write(f, p)
	}
	ops.closeFile = func(f snapshotFile) error {
		err := base.closeFile(f)
		if armed {
			return errors.Join(closeErr, err)
		}
		return err
	}
	ops.removeAll = func(path string) error {
		if armed {
			return removeErr
		}
		return base.removeAll(path)
	}
	s, err := newFileSnapshot(t.TempDir(), 1, ops)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := s.Create(1, 1, 1, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	armed = true
	if _, err := sink.Write([]byte(strings.Repeat("x", 8192))); !errors.Is(err, writeErr) {
		t.Fatalf("Write: %v", err)
	}
	err = sink.Cancel()
	for _, want := range []error{writeErr, closeErr, removeErr} {
		if !errors.Is(err, want) {
			t.Fatalf("lost error %v in %v", want, err)
		}
	}
	if sink.Close() != err || sink.Cancel() != err {
		t.Fatal("cleanup result was not retained")
	}
}

func TestFileSnapshotReaderCloseOnce(t *testing.T) {
	base := defaultSnapshotFileOps()
	ops := base
	armed := false
	failure := errors.New("reader close failure")
	count := 0
	names := make(map[snapshotFile]string)
	ops.open = func(path string) (snapshotFile, error) {
		f, err := base.open(path)
		if err == nil {
			names[f] = filepath.Base(path)
		}
		return f, err
	}
	ops.closeFile = func(f snapshotFile) error {
		err := base.closeFile(f)
		if armed && names[f] == _stateFileName {
			count++
			return errors.Join(failure, err)
		}
		return err
	}
	s, err := newFileSnapshot(t.TempDir(), 1, ops)
	if err != nil {
		t.Fatal(err)
	}
	id := managedWrite(t, s, 1)
	_, reader, err := s.Open(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatal(err)
	}
	armed = true
	if !errors.Is(reader.Close(), failure) || !errors.Is(reader.Close(), failure) || count != 1 {
		t.Fatalf("physical closes: %d", count)
	}
}
