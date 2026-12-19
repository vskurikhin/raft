package kvservice

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// verifyLeaderCallsIn подсчитывает обращения к VerifyLeader в теле
// функции name в файле kvservice.go. При обходе синтаксического дерева
// учитываются и обращения к методу без вызова.
func verifyLeaderCallsIn(t *testing.T, name string) int {
	t.Helper()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "kvservice.go", nil, 0)
	if err != nil {
		t.Fatalf("parse kvservice.go: %v", err)
	}

	var target *ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Name.Name == name {
			target = fn
			break
		}
	}
	if target == nil {
		t.Fatalf("function %s not found in kvservice.go", name)
	}

	calls := 0
	ast.Inspect(target.Body, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "VerifyLeader" {
			calls++
		}
		return true
	})
	return calls
}

// TestWriteHandlersDoNotVerifyLeader проверяет, что в телах handlePut,
// handleCAS, handleDelete и handleGet нет прямых обращений к VerifyLeader.
// Эти обработчики передают команды через журнал Raft.
func TestWriteHandlersDoNotVerifyLeader(t *testing.T) {
	for _, name := range []string{"handlePut", "handleCAS", "handleDelete", "handleGet"} {
		if got := verifyLeaderCallsIn(t, name); got != 0 {
			t.Errorf("%s calls VerifyLeader %d time(s), want 0", name, got)
		}
	}
}

// TestReadHandlersStillVerifyLeader проверяет, что в теле каждого
// из обработчиков handleVerifyLeader и handleWeakGet есть хотя бы одно
// прямое обращение к VerifyLeader.
func TestReadHandlersStillVerifyLeader(t *testing.T) {
	for _, name := range []string{"handleVerifyLeader", "handleWeakGet"} {
		if got := verifyLeaderCallsIn(t, name); got == 0 {
			t.Errorf("%s does not call VerifyLeader, want it preserved", name)
		}
	}
}
