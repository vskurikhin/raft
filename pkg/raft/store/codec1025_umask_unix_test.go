//go:build unix

package store

import "syscall"

// c1025SetUmask ставит umask процесса и возвращает прежнее значение.
func c1025SetUmask(mask int) int { return syscall.Umask(mask) }
