package raft

import (
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// TestIsNilInterface проверяет распознавание nil-интерфейса и
// типизированных значений nil. В частности, Transport с nil-указателем
// на transp.InmemTransport должен отличаться от Transport с ненулевым
// указателем.
func TestIsNilInterface(t *testing.T) {
	tests := []struct {
		name string
		v    any
		want bool
	}{
		{
			// Ничего не передано — интерфейс пуст (тип и значение отсутствуют).
			name: "nil interface",
			v:    nil,
			want: true,
		},
		{
			// Ключевой случай: типизированный nil-указатель в интерфейсе.
			// Конструктор обязан его обнаружить, иначе горутина репликации
			// упадёт с nil-dereference при первом вызове AppendEntries.
			name: "typed nil pointer in interface",
			v:    Transport((*transp.InmemTransport)(nil)),
			want: true,
		},
		{
			// Реальный ненулевой объект транспорта — предусловие выполняется.
			name: "non-nil pointer",
			v:    Transport(transp.NewInmemTransport("test")),
			want: false,
		},
		{
			// nil-map: рефлексия обязана вернуть true через rv.IsNil().
			name: "nil map",
			v:    (map[string]int)(nil),
			want: true,
		},
		{
			// nil-канал: тоже ссылочный тип, рефлексия вернёт true.
			name: "nil chan",
			v:    (chan int)(nil),
			want: true,
		},
		{
			// nil-слайс: выделение не производилось, IsNil вернёт true.
			name: "nil slice",
			v:    ([]int)(nil),
			want: true,
		},
		{
			// nil-функция: тип является ссылочным, IsNil вернёт true.
			name: "nil func",
			v:    (func())(nil),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsNilInterface(tt.v); got != tt.want {
				t.Errorf("isNilInterface(%#v) = %v, want %v", tt.v, got, tt.want)
			}
		})
	}
}
