# Справочник API консенсус-модуля (пакет `raft`)

> Синхронизация статусов 2026-11-17: senior-architect объявил **APPROVED**
> для точной редакции `manifest-TASK-1025-round8-final.json` (раунд8,2026-11-16).
> SA-1213/1215 CLOSED; SA-1216/1217/1218 LOW OPEN. TASK-1025-1 разрешена;
> остальные задачи — по DAG, TASK-1024 — после -3 и независимого review.
> Перед данными: corpus.csv/hash и независимое ревью CSV/методики; пилот
> стоимости всех строк/STOP; уведомления>1h. SA-1218: источник bytes и тип
> sink Persist фиксируются в CSV до данных и совпадают в -1/-3.
> Исполнение NOT RUN, исходы UNKNOWN,409.60h ASSUMPTION/cap410h.
> SA-1183 ACCEPTED_WITH_CONDITION; M36/M37 и ревью обязательны.
> Это документальная дельта статусов после APPROVED, не повторное одобрение
> новых hashes. Ниже упоминания ожидания ревью прежних раундов исторические;
> текущий допуск определяется вердиктом раунда8 и этим блоком.

## Назначение

Корневой пакет `raft` реализует протокол консенсуса Raft (версия 3): выборы
лидера с предварительным голосованием, репликацию журнала, фиксацию записей,
изменение состава кластера, снимки состояния машины состояний и проверку
лидерства без записи в журнал. Пакет используется KV-сервисом
(`pkg/kvservice`) и исполняемыми файлами `cmd/...`.

## 1. Константы

| Имя                         | Значение | Назначение                                                                                                                                                                  |
|-----------------------------|----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ProtocolVersion`           | 3        | Версия протокола Raft. Совместимость с версиями 0–2 не поддерживается.                                                                                                      |
| `TCPRPCTimeout`             | 200 мс   | Тайм-аут TCP RPC в промышленном транспорте: окно одного RPC-обмена запрос/ответ; производные — окно проверки кворума = 2 × 200 = 400 мс, потолок пульса = ⌊400/4⌋ = 100 мс. |
| `ConnectionTCPRPCTimeout`   | 165 мс   | Дедлайн установки TCP-соединения (net.DialTimeout); историческое значение RPC-тайм-аута.                                                                                    |
| `InstallSnapshotTimeout`    | 310 мс   | Опорная длительность для расчёта предельного времени передачи снимка. Итоговое время вычисляется как: `310 мс × ⌊DataSize / 256 KiB⌋` на стороне отправителя.               |
| `DefaultApplyBatchInterval` | 50 мс    | Интервал, с которым цикл лидера проверяет необходимость применения записей к машине состояний; накопленные фиксации объединяются в один пакет.                              |
| `DefaultHeartbeatTimeout`   | 33 мс    | Период пульса лидера по умолчанию.                                                                                                                                          |
| `DefaultReelectionTimeout`  | 430 мс   | Опорная длительность: на её основе формируется случайный тайм‑аут выборов в диапазоне [430; 860) мс.                                                                        |
| `DefaultTickerTimeout`      | 20 мс    | Такт тикера выборов по умолчанию.                                                                                                                                           |
| `LeaktestBudget`            | 600 мс   | Единый бюджет проверки утечек горутин: max(внутренний тайм-аут RPC в памяти, TCPRPCTimeout) + 100 мс.                                                                       |
| `DefaultSnapshotInterval`   | 3 с      | Интервал проверки необходимости снимка.                                                                                                                                     |
| `DefaultSnapshotThreshold`  | 1024     | Минимальное число записей после последнего снимка, при котором создаётся новый; компромисс между нагрузкой на FSM и временем восстановления.                                |

Границы допустимых значений таймеров (`Min*`/`Max*`) — в разделе 2.

Типы записей журнала — значения `LogType`: `LogCommand` (команда клиента),
`LogNoop` (вступительная запись лидера), `LogConfiguration` (изменение
состава кластера).


При изменении сериализации поля `Data` значение `ProtocolVersion` не было увеличено.
В результате изменились wire‑формат сообщения AppendEntries и формат журнала.
Сборки несовместимы между собой: узлы старой и новой версий не могут корректно обмениваться данными.
В настоящий момент кластер работает только на одной сборке, смешанный режим невозможен
([API-Data-v3.md](API-Data-v3.md), [Data-v3-migration.md](Data-v3-migration.md)).

Право голоса — значения `ServerSuffrage`: `Voter` (голосующий),
`Nonvoter` (неголосующий; не может быть избран лидером).

## 2. Границы таймеров и инварианты

```go
func ValidateTiming(tc TimerConfig) error
```

`ValidateTiming` проверяет временные параметры узла: индивидуальные границы
каждого параметра (диапазон и целое число миллисекунд). Функция чистая, без
побочных эффектов; все нарушения собираются в одну ошибку `errors.Join`.

Межпараметрические инварианты:

- `Reelection >= 10 * Heartbeat` — ведомый не начинает выборы между пульсами
  живого лидера;
- `Ticker <= Reelection / 10` — такт задаёт ошибку квантования тайм-аута
  выборов;
- `ApplyBatch <= Reelection`.

Все значения обязаны выражаться целым числом миллисекунд; нулевое или
отрицательное значение поля `TimerConfig` означает умолчание соответствующей
константы `Default*`.

## 3. Ошибки пакета raft

| Имя                               | Сообщение                                  | Когда возвращается                                                                                                                        |
|-----------------------------------|--------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| `ErrNotLeader`                    | `raft: not leader`                         | Операция лидера (`Apply`, `VerifyLeader`, `LeadershipTransfer`, изменение состава) вызвана на узле, не являющемся лидером.                |
| `ErrLeadershipLost`               | `raft: leadership lost while committing`   | Лидерство утеряно до фиксации: ожидающие future разрешаются этой ошибкой при уходе лидера в ведомые.                                      |
| `ErrUnsupportedProtocol`          | `raft: unsupported protocol version`       | Входящий RPC использует версию протокола, отличную от 3 (`checkRPCHeader`).                                                               |
| `ErrLeadershipTransferInProgress` | `raft: leadership transfer in progress`    | `Apply` во время передачи лидерства; повторный `LeadershipTransfer` при уже идущей передаче.                                              |
| `ErrTooManyUncommittedEntries`    | `raft: too many uncommitted log entries`   | Незафиксированный хвост журнала лидера достиг предела (4096): кворум недоступен либо соседи не успевают за нагрузкой.                     |
| `ErrNothingNewToSnapshot`         | `raft: nothing new to snapshot`            | Нет новых зафиксированных записей для создания снимка.                                                                                    |
| `ErrBatchFSMResponseMismatch`     | `raft: ApplyBatch response count mismatch` | `BatchingFSM.ApplyBatch` вернул число ответов, не равное числу записей; ошибка передаётся всем future пакета через `ApplyFuture.Error()`. |

## 4. Маркерные ошибки contract.Err*

Маркерные ошибки протокола объявлены в `pkg/raft/contract` и используются
потребителями напрямую с квалификатором пакета. В корневой пакет они НЕ
переэкспортируются: переэкспорт через `var` создал бы второй экземпляр
ошибки, из-за которого сравнения `err == ErrX` и `errors.Is` перестали бы
работать между корневым и листовыми пакетами.

Полный перечень (снят с `go doc -all ./pkg/raft/contract`, раздел
VARIABLES; других маркерных ошибок в пакете нет):

| Имя                          | Сообщение                           | Когда возвращается                                                                                              |
|------------------------------|-------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| `contract.ErrEnqueueTimeout` | `raft: timeout enqueuing operation` | Истечение срока ожидания постановки операции в очередь (например, `Apply` при заполненном `applyCh`).           |
| `contract.ErrNotImplemented` | `raft: not implemented`             | RPC-методы, которые ещё не реализованы (`TimeoutNow`, `InstallSnapshot`, `AppendEntriesPipeline` в транспорте). |
| `contract.ErrNotReachable`   | `raft: peer not reachable`          | Попытка отправки RPC узлу, который не подключён или отключён от данного транспорта.                             |
| `contract.ErrRaftShutdown`   | `raft: raft is shutdown`            | Операции остановленного узла Raft (после `Stop`/`Shutdown`), в том числе отправка RPC через закрытый транспорт. |

## 5. Конструктор и жизненный цикл

```go
func NewConsensusModule(
	id int,
	peerIds []int,
	transport Transport,
	storage Storage,
	fsm FSM,
	ready <-chan any,
	snapshots ...SnapshotStore,
) *ConsensusModule
```

`NewConsensusModule` создаёт новый экземпляр консенсусного модуля.
Предусловие: `transport != nil` — при нарушении функция немедленно завершается по стратегии немедленного отказа (паника);
проверка ловит и типизированный nil-указатель в интерфейсе.
Это единственная валидация до запуска горутин: восстановление из хранилища и снимка
выполняется в конструкторе до старта горутин, а выборы начинаются только
после закрытия канала `ready`.

```go
func (cm *ConsensusModule) Report() (id, term int, isLeader bool)
```

`Report` — отчёт о состоянии узла: идентификатор, текущий терм и признак лидера;
наблюдаемая точка состояния без побочных эффектов.

```go
func (cm *ConsensusModule) Stop()
```

`Stop` останавливает модуль: устанавливает состояние
`Dead`, закрывает канал завершения и ожидает все горутины (`wg.Wait()`).
Метод идемпотентный: повторные и параллельные вызовы безопасны; раннего
возврата без ожидания горутин не предусмотрено.

## 6. Роли и переходы

Автомат состояний `CMState` — `Follower`, `PreCandidate`, `Candidate`, `Leader`, `Dead` (терминальное; устанавливается `Stop`).
Метод `String()` возвращает имя состояния.

```
Follower ──тайм-аут выборов──▶ PreCandidate ──кворум PreVote──▶ Candidate ──кворум RequestVote──▶ Leader
   ▲                              │ потеря кворума/больший терм     │ больший терм                  │
   └──────────────────────────────┴─────────────────────────────────┴───────────────────────────────┘
                                     любое состояние ── Stop() ──▶ Dead
```

Выборы реализованы в `raft_cm_election.go`:

- **Ведомый → кандидат предварительного голосования.** При истечении
  тайм-аута выборов без сообщений от лидера таймер `runElectionTimer` запускает `runPreCandidate`.
  Узел переходит в `PreCandidate`, НЕ увеличивая собственный терм и НЕ сохраняется
  состояние: предварительное голосование (pre-vote) не увеличивает терм
  узла и не сбрасывает таймеры соседей, поэтому отделённый узел не
  разрушает работу кластера.
- **Сбор ответов.** `collectPreVoteReplies` собирает ответы RequestPreVote; 
  кворум положительных ответов приводит к `startElectionAfterPreVote`
  — узел выдерживает случайную паузу (до 50 мс, чтобы несколько узлов не начали выборы одновременно)
  и запускает настоящие выборы. Потеря кворума или больший терм возвращают
  узел в `Follower` через `becomeFollowerLocked`.
- **Кандидат.** `startElectionLocked` увеличивает терм, голосует за
  себя и рассылает `RequestVote` всем голосующим. Кворум голосов — переход
  в `Leader`; одиночный узел побеждает немедленно.
- **Шаг вниз.** При большем терме от другого узла (в ответах RequestVote и
  RequestPreVote — `becomeFollowerLocked`) узел становится
  ведомым; при истечении тайм-аута предварительного голосования без кворума
  — также возвращается в ведомые.
- **Связь с границами таймеров.** Инвариант `Reelection >= 10 * Heartbeat`
  гарантирует, что ведомый не начнёт выборы между пульсами живого лидера;
  случайный тайм-аут выборов `electionTimeoutLocked` возвращает
  длительность из диапазона [база; 2·база) — встроенная защита от
  одновременных выборов без кворума (split vote).
- **Наблюдение.** `Report()` возвращает `(id, term, isLeader)` 
  — точка наблюдения состояния автомата извне.

## 7. Клиентский путь

```go
func (cm *ConsensusModule) Apply(command []byte, timeout time.Duration) ApplyFuture
func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture
```

`Apply` отправляет команду в Raft и возвращает
`ApplyFuture`; команда будет применена к машине состояний после фиксации.
Аргумент `timeout` ограничивает только постановку в канал `applyCh`: по истечении возвращается 
future с ошибкой `contract.ErrEnqueueTimeout`.
На не-лидере — `ErrNotLeader`, во время передачи лидерства — `ErrLeadershipTransferInProgress`,
после остановки узла — `contract.ErrRaftShutdown`.

Команда — готовые байты прикладного представления: Raft их не разбирает и
не кодирует повторно. До публикации записи в журнал `Apply` создаёт
собственную копию байтов (`cloneLogData`, `raft_cm_leader.go`), сохраняя
различие между `nil` и пустым срезом, отличным от `nil`. Пока `Apply` не вернул
управление, вызывающий не меняет буфер; после возврата буфер можно менять
и использовать повторно, даже если future ещё не завершён. Пустой срез и
`nil` — допустимые и различимые данные записи `LogCommand`; смысл им
придаёт машина состояний. Например, KV-сервис кодирует команду один раз
и передаёт байты:

```go
data, err := kvservice.EncodeCommand(cmd) // формат KVC1, pkg/raft/codec
if err != nil {
	return err
}
future := server.Apply(data, timeout)
```

Формат байтов команды KV-сервиса, представление `Data` в журнале и в
сети — [API-Data-v3.md](API-Data-v3.md).

Границы принятия, сохранения, фиксации и результата описаны в
[разделе Durability](#durability).

```go
func (cm *ConsensusModule) VerifyLeader() Future
func (s *Server) VerifyLeader() Future
```

`VerifyLeader` проверяет, что узел всё ещё лидер, по механизму ReadIndex (Raft, §8):
подтверждение кворума без записи в журнал. На не-лидере немедленно возвращается future с `ErrNotLeader`;
порог кворума назначается от набора голосующих актуальной конфигурации.

```go
func (cm *ConsensusModule) LeadershipTransfer(targetID ServerID) LeadershipTransferFuture
```

`LeadershipTransfer` инициирует корректную передачу лидерства указанному
узлу: проверки (цель не сам узел; цель — голосующий; передача ещё не идёт)
и постановка future в канал передачи. Возвращает future с `ErrNotLeader`
на не-лидере и с `ErrLeadershipTransferInProgress`, если передача уже
идёт; результат ожидается через `LeadershipTransferFuture`.

## 8. RPC-обработчики

Обработчики входящих RPC консенсусного модуля (сигнатуры — часть
экспортируемого API, согласованная с контрактом транспорта):

```go
func (cm *ConsensusModule) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error
func (cm *ConsensusModule) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error
func (cm *ConsensusModule) RequestPreVote(args RequestPreVoteArgs, reply *RequestPreVoteReply) error
```

- `AppendEntries` — запрос лидера на добавление записей журнала (§5.3).
  Граница долговечности: ответ `Success: true` отправляется только после
  того, как принятые записи стали долговечными на ведомом, — лидер вправе
  зафиксировать запись по такому ответу.
- `RequestVote` — запрос голоса (§5.4.1). Кандидаты, не являющиеся
  голосующими в текущей конфигурации, отклоняются.
- `RequestPreVote` — предварительное голосование (§4 Pre-Vote): не меняет
  `votedFor` и `currentTerm`, не персистит состояние, не переводит узел в
  ведомые при большем терме; дополнительно проверяет, знает ли получатель
  о действующем лидере.

Отправку RPC выполняет интерфейс `Transport` (раздел 13): транспортные
ошибки (`contract.ErrNotReachable`, `contract.ErrRaftShutdown`,
`contract.ErrEnqueueTimeout`) возвращаются в `err`, логические ошибки Raft
(больший терм, конфликт журнала) — в `reply` при `err == nil`.

<a id="durability"></a>

### 8.1. Durability: границы и восстановление

Этот раздел — основной носитель существующих обещаний долговечности.
Прикладные статусы и повторы описаны в [HTTP API](API-HTTP.md#durability),
носитель данных — в [API-Data-v3](API-Data-v3.md#durability).
Описание относится к `Apply([]byte)` и KVC1, прежнему хранению v3 и
атомарному профилю v4 с управляемыми снимками.
Это ещё не готовый выпуск D-ACID-3 и не итоговая квалификация его гарантий.

Различаются следующие события:

1. **Принятие** — команда попала в `applyCh`. Само по себе это не сохранение
   и не фиксация; `timeout` метода Apply ограничивает только этот шаг.
2. **Устойчивое локальное сохранение** — изменившая носитель операция
   FileStorage успешно завершила требуемую синхронизацию. Лидер сохраняет
   свои записи до репликации и учёта собственной реплики.
3. **Фиксация** — выполнены правила кворума и текущего терма Raft.
   Ответ одного ведомого или один локальный Sync её не заменяет.
4. **Применение** — зафиксированная команда передана FSM. Сохранение журнала
   не означает, что машина состояний уже применила запись.
5. **Библиотечный результат** — для LogCommand ApplyFuture завершается после
   вызова FSM. Проверяются и Error(), и Response(): ошибка команды может
   находиться в Response() при Error()==nil.
6. **HTTP-результат** — клиент получил и разобрал прикладной ответ. HTTP 200
   сам по себе не означает StatusOK; потерянный ответ оставляет результат
   неизвестным, а не отменяет запись.

| Путь | Что предшествует зависимому ответу или действию |
| --- | --- |
| AppendEntries с принятыми записями | сохранение журнала до Success=true |
| RequestVote с предоставленным голосом | сохранение currentTerm/votedFor до возврата положительного ответа |
| Переход в больший терм | сохранение нового терма и сброса голоса до действий, опирающихся на этот переход, включая сообщение принятого терма |
| Начало выборов, в том числе TimeoutNow | сохранение нового терма и собственного голоса до RequestVote; TimeoutNow Success следует после начала выборов |
| InstallSnapshot | публикация снимка и сохранение изменённого состояния/журнала до Success; уже покрытый снимок может дать успешный no-op |
| PreVote | не изменяет currentTerm/votedFor и не выполняет сохранение |

Задержка синхронного сохранения задерживает зависимый ответ. Ошибки записи
FileStorage следуют стратегии немедленного отказа процесса; успешного возврата
при такой ошибке нет. Ошибки получения/публикации снимка возвращаются по пути
InstallSnapshot без успеха. Присваивание полю reply внутри обработчика ещё
не является отправкой ответа транспортом.

В прежнем режиме четыре скаляра находятся в отдельных файлах: порядок
сохранения — currentTerm, votedFor, lastSnapshotIndex, lastSnapshotTerm,
затем журнал v3. Общей атомарности этих операций нет.

Атомарный режим использует `AtomicStorage.StoreState(StateWrite)` под `cm.mu`:
одна синхронная операция передаёт полные метаданные S, ссылку R и изменение
журнала L. Первое сохранение — `ReplaceLog` (Base), изменение суффикса —
`ReplaceSuffix` (Append либо Base при конфликте), только метаданных —
`KeepLog` (State). Term/vote не создают запись или индекс Raft. Неизменный
закреплённый X не записывается; отметки незаписанных изменений очищаются
после успешного возврата. В атомарном режиме нет второго пути через Set.
`LoadState` возвращает независимые S/R/L и закрепляет принятый файл до запуска.

`Config.RequireAtomicStorage` проходит через `kvservice.New`, `raft.New` и
`Server.Serve` до конструктора CM. При true пустое хранилище выбирает atomic,
legacy-данные и поставщик без AtomicStorage отвергаются. При false пустое
и legacy остаются legacy; уже существующее v4 всегда выбирает atomic.
Ошибка загрузки не означает пустое хранилище и не разрешает fallback.
`NewConsensusModule` и helper `NewKVService` сохраняют false по умолчанию.

**Снимки в атомарном профиле:** CM требует `ManagedSnapshotStore` и включает
управляемое хранение до запуска горутин и первого Create. Штатный cmd
запускается с `RequireAtomicStorage=true` и FileSnapshot. Atomic с nil
допускается только при пустом R, границе (-1,-1) и полном журнале от 0
либо пустом журнале. При непустом R необходим именно указанный SnapshotID:
CM проверяет данные, index/term, конфигурацию и непрерывный суффикс до Restore.
Отсутствующая или повреждённая основа вызывает отказ; более новый или старый
снимок автоматически не подставляется. Обычный запуск не мигрирует данные.

FileStorage считает байты всего пакета S/R/L в LogWriteResult. В PersistV2
LogWrites/LogBytesWrittenSum включают State-пакеты; NLogPersist учитывает
вызовы с изменением журнала или фактически записанным пакетом, NScalarOnly —
остальные вызовы. Это не число записей Raft или Sync. MapStorage возвращает
нулевые файловые счётчики. Существующие длительности StorageFileSyncNs/
StorageDirSyncNs относятся к скалярным Set; они не измеряют Sync пакетов.
После startup неизменный X требует 0 write/sync; обычный Append/State —
один пакет и один file Sync без Rename/SyncDir. Base и startup имеют отдельный
цикл закрепления. Порог 4096 State реализует только store: следующая
изменяющая операция создаёт Base. Основные тестовые кластеры
используют atomic; именованные legacy-регрессии сохраняют совместимость.

`commitIndex`, `lastApplied` и `fsmAppliedIndex` непостоянны. После старта
они восстанавливаются от границы снимка либо начального состояния; знание
о фиксации суффикса вновь устанавливает протокол. Это не означает утрату
зафиксированной истории. Нельзя применять весь найденный журнал только
потому, что записи присутствуют на диске. Восстановление истории после
снимка не эквивалентно новой отправке команды клиентом; идемпотентность
произвольной FSM или CAS не предполагается.

Загрузчик прежнего v3 принимает только целые пакеты; допустимый незавершённый
последний пакет после целой основы отбрасывается. Полный повреждённый пакет
не скрывается таким усечением. В legacy Startup восстанавливает снимок и проверяет
связь с журналом; текущая реализация может обновить скалярную границу из более
нового снимка. Отказ при несогласованном наборе не доказывает достаточность
восстановления после любого прерывания. В atomic выбирается точная основа из WAL; итоговая квалификация повторных
сбоёв остаётся последующей работой D-ACID-3.

Файловая устойчивость предполагает выполнение носителем завершённых
синхронизаций и сохранность уже закреплённых данных; имя нового/заменённого
файла требует закрепления каталога. `MapStorage` не даёт файловой устойчивости.
Тест завершения процесса не равнозначен физической потере питания. В частности,
Close снимка синхронизирует файлы и временный каталог до rename,
затем каталог snapshots после rename. Физическая устойчивость конкретного
носителя этими программными проверками не квалифицирована. Наличие retain=2 само по себе не гарантирует
достаточный суффикс для прежнего снимка.

**Последовательность FSM и владение reader:** Apply/ApplyBatch, Snapshot и
Restore из InstallSnapshot выполняются последовательно в runFSM. Стартовый
Restore выполняется до запуска горутин. Установка сохраняет новую основу
до Restore, а отметка фактически применённого индекса публикуется после
его успешного завершения. Отложенные записи, покрытые снимком, не применяются
повторно; их futures завершаются ErrLeadershipLost без выдуманного результата.
Конфигурация создаваемого снимка соответствует его фактически применённому
индексу, а не более поздней конфигурации в очереди.

CM передаёт обёртку reader, которую пользовательская FSM (включая KVService)
может закрывать. Физический Close выполняется ровно один раз; первый результат
сохраняется, CM проверяет его даже после закрытия внутри FSM. Ошибки Restore
и Close сохраняются вместе. Ошибка после начала Restore завершает процесс,
поскольку частично изменённую произвольную FSM нельзя откатить. До начала
Restore ошибки отказа/закрытия возвращаются обычным образом.

Reader нельзя удерживать после Restore, читать в фоне или приводить к
конкретному файловому типу; Read/Close не конкурентны. До передачи reader
исполнителю его закрывает отправитель, после передачи — только runFSM.
Stop прекращает ожидание отправителя, но ждёт завершения callback и не
отменяет зависшую FSM. Долгий Install остаётся синхронным в единственном
читателе RPC; параллельный приём новых AE/RequestVote не обещается.

Барьер применяется в atomic и legacy. Атомарный профиль сохраняет ссылку
на снимок и суффикс одним WAL-переходом. Лидер открывает только активный ID.
`snapshotMu` защищает выбор/Open и фактические Close → WAL → Reap; сеть и
Persist работают без этой блокировки. Ошибка очистки возвращается и
журналируется, новый набор не откатывается.

**FSMSnapshot.Persist:** переданная CM обёртка sink пишет во временный объект.
Её Close завершает ввод и сохраняет первую ошибку, но не публикует снимок.
Повтор Close не публикует его; Write после Close отвергается; Cancel запрещает
публикацию. Фактический Close выполняет CM после возврата Persist и проверки
актуальности. FSM не должна искать объект через List/Open до завершения take.
Обычный sink из SnapshotStore.Create по-прежнему публикуется своим Close.
Release вызывается ровно один раз, включая отказ.

**TCP InstallSnapshot:** отправитель пишет всё тело до чтения ответа.
Поэтому логически ранний отказ по терму или успешный no-op отправляется
после дочитывания ровно объявленного валидного тела (0 < DataSize ≤ 1 GiB),
вне `cm.mu` и блокировки снимков. Затем терм проверяется повторно; полученный
больший терм вызывает шаг вниз лидера, полученный Success того же терма
продвигает nextIndex/matchIndex. TCP использует одно абсолютное
окно `snapshotResponseTimeout(DataSize)` от декодирования заголовка до ответа,
включая постановку RPC; чтения не продлевают его. После проверенных
Encode/Flush соединение закрывается и не возвращается в пул. Неверный размер,
короткий/лишний поток, сетевой разрыв, истечение окна или shutdown могут дать
транспортную ошибку без доставки значимого ответа; такой отказ не равен
нормальному term-reject/no-op. Существующий backoff ограничивает частоту
повторов, но не их общее число. Синхронный читатель RPC остаётся занятым
и при дочитывании; произвольные файловые/FSM вызовы окно не отменяет.

**Условие восстановления D-ACID-3:** владелец 2026-11-13 принял отказ
при полном повреждённом пакете **с условием** решения о восстановлении из
достоверного источника. Процедура требует проверенного исправного кворума,
происхождения источника и полного снимка/конфигурации/суффикса до подтверждённой
границы. Повреждённый каталог сохраняется; замена получает новый ID, заранее
зафиксированный как Nonvoter, полную копию остановленного источника и догонку
обычным протоколом. Старый ID не запускается с усечённой или пустой базой.
Offline копирование может временно лишить кластер доступного кворума;
источник возвращается до последующих изменений состава. При неизвестном
происхождении, отсутствии кворума или достаточной копии процедура отказывает,
не обещая восстановить утраченную историю. Встроенного cluster UUID нет;
локальное управление и offline подготовка реализованы (разделы 17–18).
**ACCEPTED_WITH_CONDITION** означает полученный ответ владельца; условие и
итоговая квалификация остаются открыты до независимого review свидетельств M36/M37.

Сквозная квалификация сохранности подтверждённых HTTP-изменений (D3-G5)
перенесена в D-ACID-4. Это граница программы проверки, а не отмена действующих
гарантий HTTP и не утверждение, что успешные операции теряются.

## 9. Членство

```go
func (cm *ConsensusModule) AddVoter(id ServerID, addr ServerAddress) IndexFuture
func (cm *ConsensusModule) AddNonvoter(id ServerID, addr ServerAddress) IndexFuture
func (cm *ConsensusModule) DemoteVoter(id ServerID) IndexFuture
func (cm *ConsensusModule) RemoveServer(id ServerID) IndexFuture
func (cm *ConsensusModule) GetConfiguration() ConfigurationFuture
```

`AddVoter` добавляет голосующего или обновляет адрес существующего;
`AddNonvoter` — неголосующего; `DemoteVoter` понижает голосующего до
неголосующего; `RemoveServer` удаляет сервер из конфигурации.
`GetConfiguration` возвращает текущую конфигурацию: для лидера — latest,
для ведомого — committed. Изменения состава проводятся через запись
`LogConfiguration` в журнале.

Тип команды изменения состава:

```go
type ConfigurationChangeCommand int

const (
	AddVoter ConfigurationChangeCommand = iota + 1
	AddNonvoter
	DemoteVoter
	RemoveServer
)
```

Действующее кодирование конфигурации журнала — gob. TASK-1025 предлагает
CFC1 только после независимого подтверждения C=GO; сигнатуры ниже сохраняются.
Новый writer будет возвращать CFC1, reader также читать прежний gob.
Существующие LogConfiguration.Data не переписываются. Публичные байты scalar
Get/Set остаются gob-int-совместимыми через предлагаемую реализацию GSI1;
скрытой миграции стороннего поставщика нет.
См. [проект форматов и границ API](TASK-1025-codec-contract.md).

```go
func EncodeConfiguration(c Configuration) ([]byte, error)
func DecodeConfiguration(data []byte) (Configuration, error)
```

## 10. Снимки

> TASK-1025 — PROPOSED, не реализация: metadata (M), KV body (K) и TCP-конверт
> (T) оцениваются отдельно. Байты внешних FSM остаются непрозрачными.
> RRPC1 передаёт тело Install потоком с прежним единственным reader, сроком
> и границей ответа после сохранения. ID снимков неизменяемы; точный выбор
> WAL, барьер FSM и владение reader сохраняются.
> [Проект перехода и recovery](TASK-1025-codec-contract.md).


```go
func (cm *ConsensusModule) SetSnapshotConfig(threshold, trailing int, interval time.Duration)
```

`SetSnapshotConfig` (`raft_cm_snapshot.go`) обновляет параметры снимков
(порог числа записей, число замыкающих записей, интервал проверки) и
сигнализирует циклу снимков о необходимости проверить, нужно ли создать
снимок.

Инфраструктура снимков — прозрачные алиасы из `pkg/raft/contract`
(детали — раздел 13 и godoc `SnapshotStore`):

- `SnapshotStore` — хранилище снимков: `Create`, `List`, `Open`;
- `FSMSnapshot` — снимок состояния машины: `Persist(SnapshotSink) error`,
  `Release()`;
- `SnapshotSink` — получатель данных снимка (`io.WriteCloser` + `ID`,
  `Cancel`);
- `SnapshotMeta` — метаданные снимка (индекс, терм, конфигурация, размер).

## 11. Сервер Server

`Server` — тонкая обёртка над транспортом и консенсусным модулем для
совместимости с `cmd/main.go` и `pkg/kvservice`.

```go
func New(cfg *Config, ready <-chan any) *Server
```

`New` (`server.go`) создаёт сервер по конфигурации; предусловие —
`cfg.Transport != nil` (паника при нарушении, как и в
`NewConsensusModule`).

```go
func (s *Server) Serve()
func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture
func (s *Server) ConnectToPeer(peerID int, addr net.Addr) error
func (s *Server) ConnectToPeerWithTimeout(peerID int, addr net.Addr, _ time.Duration) error
func (s *Server) DisconnectPeer(peerID int) error
func (s *Server) DisconnectAll()
func (s *Server) GetListenAddr() net.Addr
func (s *Server) IsLeader() bool
func (s *Server) VerifyLeader() Future
func (s *Server) Shutdown()
```

`Serve` создаёт консенсусный модуль поверх транспорта,
нормализует таймеры (значение ≤ 0 заменяется умолчанием), проверяет их
`ValidateTiming` (при нарушении — немедленный отказ) и применяет параметры
снимков. `ConnectToPeerWithTimeout` сохраняет адрес соседа в
транспорте (подключение ленивое, при первом RPC; аргумент тайм-аута
игнорируется), `ConnectToPeer` — его сокращение. `DisconnectPeer`
отключает соседа, `DisconnectAll` — всех. `GetListenAddr`
возвращает адрес прослушивания транспорта; `IsLeader` —
признак лидера (через `Report`). `Shutdown` останавливает сервер:
`cm.Stop()` (с присоединением горутин), затем закрытие транспорта.

## 12. Конфигурации и контракты

### Config

```go
type Config struct {
	ApplyBatchInterval time.Duration
	Fsm FSM
	HeartbeatTimeout time.Duration
	PeerAddresses map[int]net.Addr
	PeerIds       []int
	ServerID      int
	ReelectionTimeout time.Duration
	SnapshotInterval time.Duration
	SnapshotStore SnapshotStore
	SnapshotThreshold int
	Storage Storage
	TickerTimeout time.Duration
	Transport TransportManager
}
```

Конфигурация для создания нового сервера. Таймерные поля и параметры
снимков со значением 0 заменяются умолчаниями; `SnapshotStore == nil`
отключает снимки; `Transport` создаётся вызывающим (предусловие
`New`/`Serve`).

### TimerConfig

```go
type TimerConfig struct {
	ApplyBatch time.Duration
	Heartbeat time.Duration
	Reelection time.Duration
	Ticker time.Duration
}
```

Набор временных параметров узла; нулевое или отрицательное значение —
умолчание соответствующей константы `Default*`. Проверяется
`ValidateTiming`.

### TraceConfig и SetTrace

```go
type TraceConfig struct {
	Level int
	LogFile string
}
func SetTrace(cfg TraceConfig) error
```

`SetTrace` конфигурирует трассировку консенсусного модуля: порог
детализации `Level` (0 — выключена) и назначение вывода `LogFile` (пустая
строка — стандартный логгер). Контракт строгий set-once: успешный вызов
возможен ровно один раз на процесс и только до создания первого
консенсусного модуля; повторный вызов (в том числе после создания модуля) —
детерминированная ошибка. Ошибка ввода-вывода окно конфигурации не
расходует.

### CommitEntry

```go
type CommitEntry struct {
	Data  []byte
	Index int
	Term  int
}
```

Данные, которые Raft отправляет в канал фиксации: байты команды, индекс
журнала и терм фиксации. `Data` только для чтения: потребитель может
удерживать срез, а для изменения обязан сделать собственную копию.

### CMState

Тип роли узла — см. раздел 6 (`Follower`/`PreCandidate`/`Candidate`/
`Leader`/`Dead`, метод `String()`).

### CommitChannelFSM (только для тестов)

```go
type CommitChannelFSM struct{ /* ... */ }
func NewCommitChannelFSM(commitChan chan<- CommitEntry) *CommitChannelFSM
func (f *CommitChannelFSM) Apply(log *LogEntry) any
func (f *CommitChannelFSM) Restore(_ io.ReadCloser) error
func (f *CommitChannelFSM) Snapshot() (FSMSnapshot, error)
```

Обёртка канала фиксации в интерфейсе `FSM` для обратной совместимости с
тестовой инфраструктурой: передаёт `log.Data` в канал без копирования.
Исходный буфер вызывающего к этому моменту уже отделён копией в `Apply`,
а опубликованные байты неизменяемы (`raft_fsm.go`). Test-only: канал
обязан иметь читателя при живом узле 
(`Apply` не должен блокироваться навсегда, иначе `Stop` зависнет).

## 13. Интерфейсы

```go
type FSM interface {
	Apply(*LogEntry) any
	Snapshot() (FSMSnapshot, error)
	Restore(io.ReadCloser) error
}
```

Машина состояний клиента: `Apply` применяет зафиксированную запись,
`Snapshot` возвращает снимок состояния (быстрый захват; сериализация —
в `FSMSnapshot.Persist`), `Restore` восстанавливает состояние из снимка,
сбрасывая предыдущее. FSM получает копию структуры `LogEntry`
(`raft_cm_apply.go`), но байты `Data` общие с журналом и транспортом и
доступны только для чтения: FSM, в том числе в `ApplyBatch`, не меняет
`Data`. Сигнатуры `FSM`, `BatchingFSM` и `ApplyFuture` при переходе на
`[]byte` не менялись: результат `Apply` по-прежнему `any`.

```go
type BatchingFSM interface {
	FSM
	ApplyBatch([]*LogEntry) []any
}
```

Необязательное расширение `FSM` для группового применения записей: длина
среза ответов обязана совпадать с длиной входа, иначе все future пакета
завершаются с `ErrBatchFSMResponseMismatch`.

```go
type Storage interface {
	Set(key string, value []byte)
	Get(key string) ([]byte, bool)
	HasData() bool
}
```

Поставщик постоянного хранилища ключ-значение; `Set` сохраняет копию,
`Get` возвращает защитную копию.

```go
type Transport interface {
	Consumer() <-chan RPC
	AppendEntries(ServerID, AppendEntriesArgs) (AppendEntriesReply, error)
	RequestVote(ServerID, RequestVoteArgs) (RequestVoteReply, error)
	RequestPreVote(ServerID, RequestPreVoteArgs) (RequestPreVoteReply, error)
	TimeoutNow(ServerID, TimeoutNowRequest) (TimeoutNowResponse, error)
	InstallSnapshot(ServerID, InstallSnapshotRequest, io.Reader) (InstallSnapshotResponse, error)
	AppendEntriesPipeline(ServerID) (AppendPipeline, error)
	SetHeartbeatHandler(func(RPC))
	LocalAddr() ServerAddress
}
```

Абстракция сетевого уровня: отправка RPC соседям и приём входящих через
`Consumer()`. Все методы потокобезопасны; после закрытия транспорта методы
возвращают `contract.ErrRaftShutdown`. `AppendEntries` и `RequestVote`
блокирующие; `RequestPreVote` и `InstallSnapshot` в текущей реализации
транспорта возвращают `contract.ErrNotImplemented` для неподдерживаемых
веток.

```go
type TransportManager interface {
	Transport
	Connect(peerID ServerID, addr string)
	Disconnect(peerID ServerID)
	DisconnectAll()
	Close()
}
```

Транспорт с управлением соединениями: адресная книга соседей и закрытие.
Реализация — `TCPTransport` в `pkg/raft/transp` (листовой пакет, в
справочнике не описывается).

```go
type AppendPipeline interface {
	AppendEntries(AppendEntriesArgs) (AppendEntriesReply, error)
	Consumer() <-chan RPCResponse
	Close() error
}
```

Конвейерная отправка `AppendEntries` без ожидания ответа; в текущей
реализации получение конвейера возвращает `contract.ErrNotImplemented`.

## 14. Иерархия Future

```go
type Future interface {
	Error() error
	ErrorCh() <-chan error
}
type IndexFuture interface {
	Future
	Index() int
}
type ApplyFuture interface {
	IndexFuture
	Response() any
}
type ConfigurationFuture interface {
	IndexFuture
	Configuration() Configuration
}
type LeadershipTransferFuture interface {
	Future
}
```

`Future` — асинхронная операция: `Error` — блокирующее ожидание ошибки,
`ErrorCh` — канал ошибки для `select` без горутин. `IndexFuture` добавляет
индекс журнала; `ApplyFuture` — ответ машины состояний;
`ConfigurationFuture` — конфигурацию кластера; `LeadershipTransferFuture`
ожидает результат передачи лидерства (возвращается `LeadershipTransfer`,
см. ниже).

```go
type SnapshotFuture struct{ /* ... */ }
func (d *SnapshotFuture) Error() error
func (d *SnapshotFuture) ErrorCh() <-chan error
```

Публичный future пользовательского запроса снимка.

## 15. RPC-структуры и доменные типы

Все перечисленные ниже типы — прозрачные алиасы объявлений из
`pkg/raft/contract` (`aliases.go`); владелец — пакет `contract`.

| Тип                                                  | Владелец | Назначение                                                                 |
|------------------------------------------------------|----------|----------------------------------------------------------------------------|
| `RPCHeader`                                          | contract | Общий заголовок RPC: версия протокола и идентификатор отправителя.         |
| `WithRPCHeader`                                      | contract | Интерфейс получения `RPCHeader` из RPC-сообщения.                          |
| `RequestVoteArgs` / `RequestVoteReply`               | contract | Аргументы и ответ запроса голоса.                                          |
| `RequestPreVoteArgs` / `RequestPreVoteReply`         | contract | Аргументы и ответ предварительного голосования.                            |
| `AppendEntriesArgs` / `AppendEntriesReply`           | contract | Аргументы и ответ добавления записей (включая поля разрешения конфликтов). |
| `InstallSnapshotRequest` / `InstallSnapshotResponse` | contract | Запрос и ответ установки снимка.                                           |
| `TimeoutNowRequest` / `TimeoutNowResponse`           | contract | Запрос и ответ немедленного начала выборов (передача лидерства).           |
| `RPC`                                                | contract | Входящий RPC-запрос из `Consumer()`: команда, поток данных, канал ответа.  |
| `RPCResponse`                                        | contract | Ответ на RPC: `Reply` либо `Error`.                                        |
| `LogEntry`                                           | contract | Запись журнала: индекс, терм, тип, данные `Data []byte`.                   |
| `LogType`                                            | contract | Тип записи журнала (см. раздел 1).                                         |
| `Configuration`                                      | contract | Состав кластера.                                                           |
| `ConfigServer`                                       | contract | Один сервер конфигурации: идентификатор, адрес, право голоса.              |
| `ServerSuffrage`                                     | contract | Право голоса: `Voter`/`Nonvoter`.                                          |
| `ServerID`                                           | contract | Идентификатор сервера.                                                     |
| `ServerAddress`                                      | contract | Адрес сервера (строка).                                                    |

## 16. Утилиты

```go
func ValidateTiming(tc TimerConfig) error
func EncodeConfiguration(c Configuration) ([]byte, error)
func DecodeConfiguration(data []byte) (Configuration, error)
func SetTrace(cfg TraceConfig) error
func IsNilInterface(v any) bool
func RandomInt(m int64) (int64, error)
```

- `ValidateTiming` — проверка таймеров (раздел 2);
- `EncodeConfiguration` / `DecodeConfiguration` — кодирование конфигурации
  в gob и обратно (раздел 9);
- `SetTrace` — конфигурация трассировки (раздел 12);
- `IsNilInterface` — истинно для пустого интерфейса и для типизированного
  nil (nil-указатель, nil-канал и т. п.) — обнаруживается рефлексией;
  используется предусловием `NewConsensusModule` и `New`;
- `RandomInt` — равномерно распределённое целое из диапазона.

## 17. Локальное обслуживание и контрольная граница источника

`Server.RecoveryControl(ctx, RecoveryRequest) (RecoveryResult, error)` и
одноимённый метод `KVService` — локальный фасад. Он использует существующие
пути CM для AddNonvoter, RemoveServer, AddVoter и VerifyLeader; нового Raft RPC
или административного HTTP API нет. Обычные методы сохраняют поведение.
Проверки терма, стабильного состава и self-removal выполняются повторно при
принятии конфигурационной записи в цикле лидера. Истечение срока и принятие
записи согласованы: после принятия неизвестный результат обозначается `unknown`.

`raftkv -maintenance-stdin` запускается только с существующим непустым валидным
атомарным каталогом v4 и прежним ID. Проверка до создания транспорта не
нормализует файлы. Режим не запускает HTTP/pprof; обычный RPC Raft работает.
`-upgrade-storage`, отрицательный `-number` и непустой `-pprof-addr` несовместимы
с режимом. Периодическая статистика отключена, результаты идут в stdout,
журналы — stderr, трассировки — в настроенные файлы. EOF завершает узел через
Shutdown; SIGINT/SIGTERM прерывают ожидание stdin. Пример запуска исправного
источника (пути, ID и адреса сверяются с инвентарём оператора):

```sh
raftkv -maintenance-stdin -number=1 -data-dir=/srv/raft/node-1 \
  -rpc-addr=10.0.0.1:9991 -peers=2=10.0.0.2:9992,3=10.0.0.3:9993,4=10.0.0.4:9994
```

Во всех исправных процессах заранее настраивается адрес нового, никогда ранее
не использованного ID. Клиентские записи и другие изменения состава на время
процедуры приостановлены. Нужен исправный кворум текущего committed состава.

В stdin подаётся один JSON-объект на строку (не более 64 KiB), одновременно
выполняется одна операция. Неизвестные поля и операции отвергаются.
`requestID` — 1…128 байт; `timeout` — целое число миллисекунд 1…300000
(в Go это `time.Duration`). `expectedTerm`, `expectedConfigIndex`, `serverID`
— неотрицательные целые; обязательны для изменений состава и seal-source.

| operation | Поля сверх requestID/timeout/operation | Действие |
| --- | --- | --- |
| status | Нет | Независимые копии состояния и двух составов |
| verify | Нет | Проверка лидерства кворумом |
| add-nonvoter | expectedTerm, expectedConfigIndex, serverID, address | Фиксация Nonvoter |
| remove | expectedTerm, expectedConfigIndex, serverID | Удаление; собственный ID запрещён |
| promote | expectedTerm, expectedConfigIndex, serverID, address | Фиксация Voter |
| seal-source | expectedTerm, expectedConfigIndex, serverID | Проверка и остановка источника; serverID — ID замены |

`address` непустой. Лишние поля операции у status/verify отвергаются.
Примеры отдельных запросов; терм 8 и индекс 42 здесь условны, перед изменением
нужно подставить значения текущего ответа status:

```json
{"operation":"status","requestID":"inspect-1","timeout":2000}
{"operation":"verify","requestID":"verify-1","timeout":5000}
{"operation":"add-nonvoter","requestID":"add-4","expectedTerm":8,"expectedConfigIndex":42,"serverID":4,"address":"10.0.0.4:9994","timeout":10000}
```

После success AddNonvoter проверьте его `index`, стабильные committed/latest
и роль нового ID, затем используйте **новый** committedIndex для seal-source:

```json
{"operation":"seal-source","requestID":"seal-4","expectedTerm":8,"expectedConfigIndex":43,"serverID":4,"timeout":300000}
```

Ответ содержит `requestID`, `outcome` (`success`, `error`, `unknown`), английское
`error` при отказе, `index` подтверждённого изменения состава и `status`.
Status содержит serverID, term, role, committed/committedIndex,
latest/latestIndex, commitIndex, appliedIndex, snapshot/snapshotIndex/snapshotTerm,
matchIndex. Вложенные типы Configuration и SnapshotMeta сохраняют имена полей Go.
Status — наблюдение, а не гарантия лидерства. При истечении срока возвращается
последнее доступное наблюдение, иногда снятое **до** операции. После unknown
или утраты ответа необходимо заново получить status, выполнить verify и сверить
фактически зафиксированный состав. `requestID` не является постоянным ключом
дедупликации. Автоматических повторов нет; слепое повторение запрещено.

Seal проверяет VerifyLeader, в том же ожидаемом терме и стабильном составе
фиксирует C=commitIndex, ждёт appliedIndex≥C и полностью останавливает узел.
C при опросах не повышается. Затем чтение без записи проверяет log.dat, точный
активный снимок по ссылке WAL, CRC, метаданные, конфигурацию и непрерывный
суффикс до C. Новый ID должен оставаться Nonvoter. Сокращённый суффикс, иной
состав или повреждение приводят к отказу, без исправления исходника.

Успех включает `manifestPath` и SHA-256 в `manifestHash` только после записи,
Sync и закрытия manifest, затем Sync его родительского каталога. Manifest v1
лежит **рядом** с каталогом источника:
`<absolute-data-dir>.recovery-<SHA256(requestID)>.json`; существующий файл
не перезаписывается. Он содержит SourceID, ReplacementID, ProgramRevision
(HEAD из VCS-метаданных сборки), ProgramModified, время UTC, Checkpoint,
Source.State/Snapshot, FirstLogIndex/LastLogIndex и Source.Files — относительные
пути достаточного набора с SHA-256 (log.dat и state.bin/meta.dat активного
снимка). Оставшиеся старые/временные снимки не являются основой manifest.
Сборка без VCS revision не может выполнить seal. C не становится постоянным
commitIndex и не разрешает произвольно применить весь суффикс.

После Stop источник не пишет S/R/L, режим заканчивается. Ошибка после Stop
даёт unknown: источник остаётся остановленным; файл manifest может отсутствовать
или быть незавершённым. Его нельзя считать подтверждённым экспортом. Сроки
ограничивают ожидания протокола, но не отменяют произвольный FSM или файловый
системный вызов. Для библиотечного фасада требуется FileStorage либо совместимый
поставщик ReadRecoverySet/PublishRecoveryManifest; чтение набора не вызывает LoadState.

В кластере из трёх Voter с одним повреждённым узлом остановка исправного
источника оставляет **1/3**, то есть период недоступности. Источник возвращается
с прежним каталогом/ID в `-maintenance-stdin` **без HTTP**; до восстановления
кворума и успешного verify promotion/removal недопустимы. CRC/хэши не доказывают
принадлежность кластеру, историю состава или неиспользованность ID: это
ответственность доверенного оператора и его инвентаря. Без кворума процедура
не разрешает восстановление из старой копии.

Подготовка и запуск копии под новым ID описаны в разделе 18; один seal-source
сам по себе не завершает процедуру замены повреждённого экземпляра.

## 18. Проверяемая замена повреждённого экземпляра

Реализованы offline `-prepare-replacement=<manifest>` с обязательными
`-replacement-source`, `-replacement-destination`, `-replacement-id`,
`-replacement-inventory` и первый maintenance-старт с
`-replacement-manifest=<manifest>`, теми же ID и инвентарём.
Источник — остановленный исправный узел после `seal-source`; новый ID уже
зафиксирован как Nonvoter. Подготовка не запускает Raft/HTTP и не редактирует
источник. Отметка активации сохраняется до транспорта; дальнейший startup
использует тот же ID и текущий v4 набор без проверки исходных хэшей WAL.

[Инструкция оператора](RECOVERY-replacement.md) содержит формат независимого
инвентаря, все 11 шагов, команды и ветви отказа. Нет восстановления без кворума,
пустого fallback или повторного использования повреждённой идентичности.
Источник возвращается в maintenance без HTTP до продолжения membership;
пауза доступности при 1/3 явно допускается. Условие SA-1183 требует отдельного
независимого review свидетельств M36/M37; наличие инструмента само его не закрывает.

## Синхронизация версий

Русская версия (`docs/API-ConsensusModule.md`) — основная. Английский
двойник `docs/API-ConsensusModule-en.md` переводится в той же задаче, что и
любое изменение фактов русской версии (сигнатура, константа, сообщение
ошибки, таблица границ). Изменение только английской версии без изменения
русской не допускается, кроме исправления качества перевода.
