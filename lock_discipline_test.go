package raft

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestLockOwnershipDiscipline выявляет функции и методы, в которых
// мьютекс mu только захватывают или только освобождают. Тест проверяет
// исходные файлы пакета, кроме тестовых.
//
// Проверка не сравнивает число захватов и освобождений, не различает
// отдельные мьютексы и ветви выполнения и не учитывает обращения
// через промежуточную переменную.
func TestLockOwnershipDiscipline(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("cannot list package files: %v", err)
	}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("cannot parse %s: %v", file, err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			locks, unlocks := countMutexCalls(fn.Body)
			if (locks == 0) != (unlocks == 0) {
				t.Errorf(
					"%s: %s захватывает блокировку %d раз(а) и снимает %d раз(а): "+
						"блокировка снимается в той же функции, где была взята; функция, "+
						"требующая удержания блокировки, должна нести суффикс Locked в имени",
					file, fn.Name.Name, locks, unlocks,
				)
			}
		}
	}
}

// countMutexCalls подсчитывает вызовы методов захвата и освобождения
// у полей mu, включая вызовы в defer и вложенных функциях.
// TryLock и TryRLock учитываются независимо от результата.
func countMutexCalls(body *ast.BlockStmt) (locks, unlocks int) {
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name, ok := identifierChain(call.Fun)
		if !ok {
			return true
		}
		switch {
		case strings.HasSuffix(name, ".mu.Lock"), strings.HasSuffix(name, ".mu.RLock"),
			strings.HasSuffix(name, ".mu.TryLock"), strings.HasSuffix(name, ".mu.TryRLock"):
			locks++
		case strings.HasSuffix(name, ".mu.Unlock"), strings.HasSuffix(name, ".mu.RUnlock"):
			unlocks++
		}
		return true
	})
	return locks, unlocks
}

func TestCountMutexCallsTryLock(t *testing.T) {
	for _, tc := range []struct {
		body           string
		locks, unlocks int
	}{
		{"for !cm.mu.TryLock() {} ; defer cm.mu.Unlock()", 1, 1},
		{"if cm.mu.TryRLock() { cm.mu.RUnlock() }", 1, 1},
		{"cm.mu.TryLock()", 1, 0},
		{"cm.mu.Unlock()", 0, 1},
	} {
		parsed, err := parser.ParseFile(token.NewFileSet(), "case.go", "package test;func check(){"+tc.body+"}", 0)
		if err != nil {
			t.Fatal(err)
		}
		fn := parsed.Decls[0].(*ast.FuncDecl)
		locks, unlocks := countMutexCalls(fn.Body)
		if locks != tc.locks || unlocks != tc.unlocks {
			t.Fatalf("body=%q locks=%d unlocks=%d", tc.body, locks, unlocks)
		}
	}
}

// identifierChain возвращает имя или цепочку имён через точку,
// например cm.mu.Lock. Для других выражений возвращает пустую строку и false.
func identifierChain(expr ast.Expr) (string, bool) {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name, true
	case *ast.SelectorExpr:
		prefix, ok := identifierChain(e.X)
		if !ok {
			return "", false
		}
		return prefix + "." + e.Sel.Name, true
	}
	return "", false
}
