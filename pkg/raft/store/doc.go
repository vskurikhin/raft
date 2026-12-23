// Package store предоставляет хранилища состояния, журнала и снимков Raft.
//
// MapStorage хранит состояние и журнал в памяти, FileStorage — на диске.
// Оба типа реализуют интерфейсы Storage, LogStorage и AtomicStorage.
// Для снимков в памяти служит InmemSnapshot, на диске — FileSnapshot.
// Оба типа реализуют интерфейсы SnapshotStore и ManagedSnapshotStore.
//
// Пакет зависит только от стандартной библиотеки и пакета contract.
//
// Copyright 2026 Victor N. Skurikhin
// SPDX-License-Identifier: Apache-2.0
package store
