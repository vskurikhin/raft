package kvservice

import "testing"

// TestCommandKindString проверяет строковые представления всех видов
// команд и возврат пустой строки для неизвестного значения CommandKind.
func TestCommandKindString(t *testing.T) {
	tests := []struct {
		name string
		ck   CommandKind
		want string
	}{
		{"CommandInvalid", CommandInvalid, "invalid"},
		{"CommandGet", CommandGet, "get"},
		{"CommandPut", CommandPut, "put"},
		{"CommandCAS", CommandCAS, "cas"},
		{"CommandDelete", CommandDelete, "delete"},
		{"unknown", CommandKind(42), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.ck.String(); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// TestCommandKindValues проверяет числовые значения CommandKind.
// В формате KVC1 один байт задаёт вид команды. Коды 1–4 соответствуют
// CommandGet, CommandPut, CommandCAS и CommandDelete. Значение 0
// зарезервировано для CommandInvalid.
func TestCommandKindValues(t *testing.T) {
	if !(CommandInvalid == 0 && CommandGet == 1 && CommandPut == 2 &&
		CommandCAS == 3 && CommandDelete == 4) {
		t.Fatalf(
			"CommandKind values changed: Invalid=%d Get=%d Put=%d CAS=%d Delete=%d",
			CommandInvalid, CommandGet, CommandPut, CommandCAS, CommandDelete,
		)
	}
}
