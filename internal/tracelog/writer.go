package tracelog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// traceQueueCapacity задаёт ёмкость очереди в тестах пакета tracelog.
	traceQueueCapacity = 4096

	// traceTimeLayout задаёт формат метки времени события. Доли секунды
	// усекаются до микросекунд. Время сохраняется в исходном часовом поясе,
	// его обозначение в строку не входит.
	traceTimeLayout = "2006/01/02 15:04:05.000000"
)

// Prefix содержит букву состояния, идентификатор узла и терм.
// Вызывающий код передаёт эти значения при отправке сообщения.
type Prefix struct {
	// Letter — буква состояния узла; неизвестное состояние — «?».
	Letter rune

	// ID — идентификатор узла.
	ID int

	// Term — текущий терм узла.
	Term int
}

// FormatPrefix формирует префикс строки трассировки или статистики.
// Например, [F,N:1,T:007] обозначает ведомый узел 1 в терме 7.
// После закрывающей скобки следует пробел. Терм дополняется нулями
// слева до трёх цифр, более длинные значения сохраняются целиком.
func FormatPrefix(p Prefix) string {
	return fmt.Sprintf("[%c,N:%d,T:%03d] ", p.Letter, p.ID, p.Term)
}

// messageKind — вид элемента очереди трассировки.
type messageKind uint8

const (
	// messageData — строка трассировки: тело либо уже сформировано
	// вызывающим, либо формируется из format и args при выводе.
	messageData messageKind = iota

	// messageFlush служит маркером для Flush. После обработки всех предыдущих
	// сообщений в канал ответа передаётся первая ошибка записи или nil.
	// Сам маркер в вывод не попадает.
	messageFlush

	// messageStop завершает фоновую запись после обработки предыдущих
	// сообщений. Сам маркер в вывод не попадает.
	messageStop
)

// message хранит данные для записи или служебный маркер.
// Для записи используются префикс, время приёма и готовый текст
// либо строка формата с аргументами.
type message struct {
	kind   messageKind
	prefix Prefix
	at     time.Time
	format string
	args   []any
	text   string
	ready  bool
	reply  chan error
}

// Writer записывает сообщения трассировки в порядке приёма и сохраняет
// первую ошибку записи. Если в очереди нет места, отправитель сам
// обрабатывает накопленные сообщения. После остановки фоновой горутины
// новые сообщения записываются синхронно. Приёмник закрывает его владелец.
//
// При отправке под cm.mu блокировки захватываются в порядке
// cm.mu, admit, writeMu, errMu. Фоновая горутина использует только
// writeMu и errMu.
type Writer struct {
	// writer — приёмник полных строк; закрывает его владелец.
	writer io.Writer

	// clock — источник метки события; вызывается при приёме сообщения.
	clock func() time.Time

	// ch — очередь сообщений; не закрывается никогда.
	ch chan message

	// admit — двоичный семафор сериализации приёма и смены режима:
	// канал ёмкости 1 с токеном, который возвращает взявший.
	admit chan struct{}

	// writeMu сериализует вывод: горутину писателя, резервный путь
	// переполнения и синхронные постановки после остановки.
	writeMu sync.Mutex

	// wake — coalescing-сигнал писателю о новых сообщениях, ёмкость 1;
	// остаточный сигнал допустим.
	wake chan struct{}

	// done закрывается при выходе горутины, после освобождения writeMu.
	done chan struct{}

	// errMu защищает первую ошибку записи; из-под него другие
	// блокировки не берутся.
	errMu sync.Mutex
	err   error

	// syncMode переключается при принятом stop-маркере: последующие
	// постановки выполняются синхронно под writeMu.
	syncMode atomic.Bool
}

// New создаёт Writer и ждёт готовности фоновой горутины.
// Вызов приводит к панике при capacity ≤ 0, writer == nil или clock == nil.
func New(writer io.Writer, capacity int, clock func() time.Time) *Writer {
	if writer == nil || capacity <= 0 || clock == nil {
		panic("raft: trace writer requires a writer, a positive capacity and a clock")
	}
	w := &Writer{
		writer: writer,
		clock:  clock,
		ch:     make(chan message, capacity),
		admit:  make(chan struct{}, 1),
		wake:   make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	ready := make(chan struct{})
	go w.run(ready)
	<-ready
	return w
}

// run сообщает о готовности и ждёт сигнала wake без удержания writeMu.
// Получив сигнал, обрабатывает сообщения под writeMu, пока очередь
// не опустеет или не встретится маркер остановки.
func (w *Writer) run(ready chan<- struct{}) {
	close(ready)
	for {
		<-w.wake
		w.writeMu.Lock()
		for {
			msg, ok := w.dequeue()
			if !ok {
				break
			}
			stop := w.deliver(&msg)
			msg = message{} // отпустить ссылки до ожидания
			if stop {
				w.writeMu.Unlock()
				close(w.done)
				return
			}
		}
		w.writeMu.Unlock()
	}
}

// Enqueue принимает сообщение для форматирования при записи.
// Возврат из метода не гарантирует завершения записи.
//
// Передавайте только значения без ссылок на изменяемые данные.
// До обработки сообщения не изменяйте аргументы, в том числе элементы
// переданного среза args. Успешный Flush или Shutdown подтверждает
// обработку сообщений, принятых до соответствующего маркера.
// Отмена ожидания такого подтверждения не даёт.
//
// В синхронном режиме обработка завершается до возврата из Enqueue.
// Для изменяемых данных заранее сформируйте строку и вызовите EnqueueText.
//
//nolint:goprintffuncname // имя закреплено интерфейсом пакета, формат передаётся писателю.
func (w *Writer) Enqueue(p Prefix, format string, args ...any) {
	w.enqueue(&message{kind: messageData, prefix: p, format: format, args: args})
}

// EnqueueText принимает готовый текст сообщения. После вызова исходные
// данные, из которых составлена строка, можно изменять. Сроки обработки
// сообщения те же, что у Enqueue.
func (w *Writer) EnqueueText(p Prefix, text string) {
	w.enqueue(&message{kind: messageData, prefix: p, text: text, ready: true})
}

// enqueue фиксирует время приёма сообщения под защитой admit.
// При полной очереди отправитель сам обрабатывает накопленные сообщения
// и записывает новое. В синхронном режиме он сначала ждёт завершения
// фоновой горутины, чтобы сохранить порядок записи.
func (w *Writer) enqueue(msg *message) {
	w.admit <- struct{}{}
	defer func() { <-w.admit }()
	msg.at = w.clock()
	if w.syncMode.Load() {
		<-w.done
		w.writeMu.Lock()
		defer w.writeMu.Unlock()
		w.deliver(msg)
		return
	}
	select {
	case w.ch <- *msg:
		w.signalWake()
	default:
		w.reserve(msg)
	}
}

// reserve обрабатывает оставшиеся в очереди сообщения и затем записывает
// новое под одной блокировкой writeMu. Пока отправитель удерживает admit,
// другие отправители не могут добавить сообщения или маркер остановки.
func (w *Writer) reserve(msg *message) {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	for {
		queued, ok := w.dequeue()
		if !ok {
			break
		}
		w.deliver(&queued)
		queued = message{} // отпустить ссылки до следующего шага
	}
	w.deliver(msg)
}

// Flush ждёт обработки всех сообщений, принятых до его маркера,
// и возвращает первую сохранённую ошибку записи или nil.
// В синхронном режиме Flush ждёт завершения фоновой горутины,
// удерживая admit и не добавляя маркер.
//
// Отмена контекста позволяет прервать ожидание. Уже поставленный
// маркер остаётся в очереди. К ошибке контекста добавляется сохранённая
// ошибка записи, если она есть.
func (w *Writer) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return w.joinErr(err)
	}
	if err := w.acquireAdmit(ctx); err != nil {
		return err
	}
	if w.syncMode.Load() {
		// Синхронный режим: все предыдущие синхронные постановки уже
		// завершены; ожидание done выполняется под admit, чтобы граница
		// Flush не пересекалась с новой постановкой.
		err := w.waitDone(ctx)
		w.releaseAdmit()
		return err
	}
	reply := make(chan error, 1)
	placeErr := w.place(ctx, &message{kind: messageFlush, reply: reply})
	w.releaseAdmit()
	if placeErr != nil {
		return placeErr
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return w.joinErr(ctx.Err())
	}
}

// Shutdown ставит маркер остановки и ждёт завершения фоновой горутины.
// Ранее принятые сообщения обрабатываются до остановки, последующие
// записываются синхронно.
//
// Если ожидание прервано до постановки маркера, режим работы сохраняется
// и вызов можно повторить. После постановки маркера отмена контекста
// прерывает только ожидание. Повторные вызовы ждут той же остановки.
//
// Метод возвращает первую ошибку записи или nil. При отмене ожидания
// к ошибке контекста добавляется сохранённая ошибка записи, если она есть.
func (w *Writer) Shutdown(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return w.joinErr(err)
	}
	if err := w.acquireAdmit(ctx); err != nil {
		return err
	}
	if w.syncMode.Load() {
		w.releaseAdmit()
		return w.waitDone(ctx)
	}
	if err := w.place(ctx, &message{kind: messageStop}); err != nil {
		w.releaseAdmit()
		return err
	}
	w.syncMode.Store(true)
	w.releaseAdmit()
	return w.waitDone(ctx)
}

// place ждёт места в очереди и добавляет сообщение либо возвращает
// ошибку при отмене контекста. Требует удержания admit.
func (w *Writer) place(ctx context.Context, msg *message) error {
	select {
	case w.ch <- *msg:
		w.signalWake()
		return nil
	case <-ctx.Done():
		return w.joinErr(ctx.Err())
	}
}

// acquireAdmit захватывает семафор admit или возвращает ошибку
// при отмене контекста.
func (w *Writer) acquireAdmit(ctx context.Context) error {
	select {
	case w.admit <- struct{}{}:
		return nil
	case <-ctx.Done():
		return w.joinErr(ctx.Err())
	}
}

// releaseAdmit освобождает семафор admit.
func (w *Writer) releaseAdmit() { <-w.admit }

// waitDone ждёт завершения фоновой горутины и возвращает первую ошибку
// записи или nil. При отмене ожидания возвращает ошибку контекста
// вместе с сохранённой ошибкой записи, если она есть.
func (w *Writer) waitDone(ctx context.Context) error {
	select {
	case <-w.done:
		return w.stickyError()
	case <-ctx.Done():
		return w.joinErr(ctx.Err())
	}
}

// signalWake уведомляет фоновую горутину о новых сообщениях,
// если в канале wake ещё нет уведомления.
func (w *Writer) signalWake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// dequeue извлекает сообщение из очереди без ожидания.
// Если очередь пуста, второе возвращаемое значение равно false.
func (w *Writer) dequeue() (message, bool) {
	select {
	case msg := <-w.ch:
		return msg, true
	default:
		return message{}, false
	}
}

// deliver записывает сообщение, передаёт результат Flush в канал ответа
// или сообщает об остановке. Возвращает true только для маркера остановки.
func (w *Writer) deliver(msg *message) bool {
	switch msg.kind {
	case messageFlush:
		msg.reply <- w.stickyError()
	case messageStop:
		return true
	case messageData:
		w.writeLine(msg)
	}
	return false
}

// writeLine формирует строку из метки времени, префикса и текста,
// добавляет недостающий перевод строки и вызывает io.WriteString.
// Если записана лишь часть строки и приёмник не вернул ошибку,
// сохраняется io.ErrShortWrite.
func (w *Writer) writeLine(msg *message) {
	body := msg.text
	if !msg.ready {
		body = fmt.Sprintf(msg.format, msg.args...)
	}
	line := msg.at.Format(traceTimeLayout) + " " + FormatPrefix(msg.prefix) + body
	if !strings.HasSuffix(line, "\n") {
		line += "\n"
	}
	n, err := io.WriteString(w.writer, line)
	if err == nil && n < len(line) {
		err = io.ErrShortWrite
	}
	w.recordError(err)
}

// recordError сохраняет первую ошибку записи; последующие её не заменяют.
func (w *Writer) recordError(err error) {
	if err == nil {
		return
	}
	w.errMu.Lock()
	defer w.errMu.Unlock()
	if w.err == nil {
		w.err = err
	}
}

// RecordError сохраняет первую ошибку записи, полученную извне очереди
// писателя. Последующие ошибки первую не заменяют.
func (w *Writer) RecordError(err error) {
	w.recordError(err)
}

// stickyError возвращает первую сохранённую ошибку записи.
func (w *Writer) stickyError() error {
	w.errMu.Lock()
	defer w.errMu.Unlock()
	return w.err
}

// joinErr объединяет ошибку контекста с уже известной ошибкой записи.
func (w *Writer) joinErr(ctxErr error) error {
	if err := w.stickyError(); err != nil {
		return errors.Join(ctxErr, err)
	}
	return ctxErr
}
