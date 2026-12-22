package raft

import (
	"crypto/rand"
	"math/big"
	"reflect"
)

// IsNilInterface возвращает true, если сам интерфейс v равен nil или
// содержит указатель, канал, функцию, отображение или срез со
// значением nil.
//
// Сравнение v == nil не обнаруживает типизированный nil, поскольку
// интерфейс сохраняет сведения о типе значения.
func IsNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

// RandomInt возвращает равномерно распределённое случайное целое число
// в диапазоне [0, m). При m <= 0 функция вызывает панику.
func RandomInt(m int64) (int64, error) {
	n := big.NewInt(m)
	v, err := rand.Int(rand.Reader, n)
	if err != nil {
		return 0, err
	}
	return v.Int64(), nil
}
