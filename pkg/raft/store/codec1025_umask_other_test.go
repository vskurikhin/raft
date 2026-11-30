//go:build !unix

package store

// c1025SetUmask: на этой платформе umask нет, проверка режимов пропускается.
func c1025SetUmask(int) int { return -1 }
