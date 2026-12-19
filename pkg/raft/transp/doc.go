// Package transp реализует передачу RPC между узлами Raft.
// TCPTransport передаёт запросы по TCP с кодированием в формате gob.
// InmemTransport связывает узлы в одном процессе через каналы Go
// и используется в тестах.
//
// Для типов RPC в encoding/gob зарегистрированы постоянные имена
// с префиксом «github.com/vskurikhin/raft.». Эти имена входят в сетевой
// формат. Запрос AppendEntries передаётся с меткой AppendEntriesBytesV1.
// Метка AppendEntriesArgs сохранена, чтобы получатель мог распознать
// и отклонить запрос в прежнем формате. Эталонные метки проверяет
// TestWireLabelsGolden.
//
// Пакет зависит только от стандартной библиотеки и pkg/raft/contract.
// Тесты дополнительно используют корневой пакет raft.
//
// Copyright 2026 Victor N. Skurikhin
// SPDX-License-Identifier: Apache-2.0
package transp
