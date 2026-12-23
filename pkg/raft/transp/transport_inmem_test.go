package transp

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// newInmemPair соединяет два экземпляра InmemTransport в обоих направлениях
// и возвращает их вместе с функцией закрытия обоих транспортов.
func newInmemPair(t *testing.T) (*InmemTransport, *InmemTransport, func()) {
	t.Helper()
	t1 := NewInmemTransport("test-0")
	t2 := NewInmemTransport("test-1")
	t1.Connect(1, t2)
	t2.Connect(0, t1)
	return t1, t2, func() {
		t1.Close()
		t2.Close()
	}
}

// startInmemHandler запускает горутину, которая принимает запросы из канала
// Consumer и отвечает на AppendEntries и RequestVote. Возвращает функцию
// остановки. При consume == false горутина не запускается.
func startInmemHandler(t *testing.T, trans *InmemTransport, consume bool) func() {
	t.Helper()
	if !consume {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		for {
			select {
			case rpc, ok := <-trans.Consumer():
				if !ok {
					return
				}
				switch cmd := rpc.Command.(type) {
				case *contract.AppendEntriesArgs:
					rpc.RespChan <- contract.RPCResponse{
						Reply: &contract.AppendEntriesReply{
							Success: true,
							Term:    cmd.Term,
						},
					}
				case *contract.RequestVoteArgs:
					rpc.RespChan <- contract.RPCResponse{
						Reply: &contract.RequestVoteReply{
							VoteGranted: true,
							Term:        cmd.Term,
						},
					}
				}
			case <-done:
				return
			}
		}
	}()
	return func() { close(done) }
}

// TestInmemNewTransport проверяет создание InmemTransport.
func TestInmemNewTransport(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("raft-42")
	if trans.Consumer() == nil {
		t.Fatal("Consumer() returned nil")
	}
	if trans.LocalAddr() != "raft-42" {
		t.Fatalf("LocalAddr() = %q, want %q", trans.LocalAddr(), "raft-42")
	}
	if trans.timeout != 500*time.Millisecond {
		t.Fatalf("timeout = %v, want 500ms", trans.timeout)
	}
	trans.Close()
}

// TestInmemDefaultTimeout проверяет, что по умолчанию лимит времени
// составляет 500 мс.
func TestInmemDefaultTimeout(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	if trans.timeout != 500*time.Millisecond {
		t.Fatalf("default timeout = %v, want 500ms", trans.timeout)
	}
	trans.Close()
}

// TestInmemAppendEntriesSuccess проверяет успешную отправку и получение ответа.
func TestInmemAppendEntriesSuccess(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	defer startInmemHandler(t, t2, true)()

	args := contract.AppendEntriesArgs{
		Term:         1,
		LeaderID:     0,
		PrevLogIndex: -1,
		PrevLogTerm:  -1,
		Entries:      []raft.LogEntry{},
		LeaderCommit: -1,
	}
	reply, err := t1.AppendEntries(1, args)
	if err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}
	if !reply.Success {
		t.Fatal("AppendEntries reply.Success = false, want true")
	}
	if reply.Term != 1 {
		t.Fatalf("AppendEntries reply.Term = %d, want 1", reply.Term)
	}
}

// TestInmemAppendEntriesDisconnectedPeer проверяет, что при отправке
// AppendEntries неподключённому соседу возвращается contract.ErrNotReachable.
func TestInmemAppendEntriesDisconnectedPeer(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	t2 := NewInmemTransport("test-1")
	defer t1.Close()
	defer t2.Close()

	// Не вызываем Connect()
	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrNotReachable {
		t.Fatalf("want ErrNotReachable, got %v", err)
	}
}

// TestInmemAppendEntriesAfterClose проверяет отправку после закрытия.
func TestInmemAppendEntriesAfterClose(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2 := NewInmemTransport("test-0"), NewInmemTransport("test-1")
	t1.Connect(1, t2)
	t2.Connect(0, t1)
	defer t2.Close()
	defer startInmemHandler(t, t2, true)()

	t1.Close() // закрываем t1

	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemAppendEntriesPeerClosed проверяет, что после закрытия транспорта
// соседа вызов AppendEntries возвращает contract.ErrRaftShutdown.
func TestInmemAppendEntriesPeerClosed(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	t2.Close() // закрываем peer

	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemAppendEntriesTimeout проверяет, что AppendEntries возвращает
// contract.ErrEnqueueTimeout, если получатель принял запрос и не ответил.
func TestInmemAppendEntriesTimeout(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	// Не запускаем обработчик — consumerCh будет заблокирован

	// Используем короткий таймаут для ускорения теста
	t1.timeout = 50 * time.Millisecond
	t2.timeout = 50 * time.Millisecond

	// Запускаем обработчик, который НИЧЕГО не потребляет, чтобы сообщение
	// попало в consumerCh, но ответа не было
	go func() {
		// Просто прочитаем из consumerCh, чтобы AppendEntries не заблокировался
		// на отправке. Не отправляем ответ — это вызовет таймаут.
		<-t2.Consumer()
		// Ничего не делаем — не отправляем ответ
	}()

	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrEnqueueTimeout {
		t.Fatalf("want ErrEnqueueTimeout, got %v", err)
	}
}

// TestInmemRequestVoteSuccess проверяет успешную отправку RequestVote.
func TestInmemRequestVoteSuccess(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	defer startInmemHandler(t, t2, true)()

	args := contract.RequestVoteArgs{
		Term:         2,
		CandidateID:  0,
		LastLogIndex: -1,
		LastLogTerm:  -1,
	}
	reply, err := t1.RequestVote(1, args)
	if err != nil {
		t.Fatalf("RequestVote failed: %v", err)
	}
	if !reply.VoteGranted {
		t.Fatal("RequestVote reply.VoteGranted = false, want true")
	}
	if reply.Term != 2 {
		t.Fatalf("RequestVote reply.Term = %d, want 2", reply.Term)
	}
}

// TestInmemRequestVoteDisconnectedPeer проверяет, что при отправке
// RequestVote неподключённому соседу возвращается contract.ErrNotReachable.
func TestInmemRequestVoteDisconnectedPeer(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	t2 := NewInmemTransport("test-1")
	defer t1.Close()
	defer t2.Close()

	args := contract.RequestVoteArgs{Term: 1}
	_, err := t1.RequestVote(1, args)
	if err != contract.ErrNotReachable {
		t.Fatalf("want ErrNotReachable, got %v", err)
	}
}

// TestInmemRequestVoteAfterClose проверяет отправку RequestVote после закрытия.
func TestInmemRequestVoteAfterClose(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2 := NewInmemTransport("test-0"), NewInmemTransport("test-1")
	t1.Connect(1, t2)
	t2.Connect(0, t1)
	defer t2.Close()
	defer startInmemHandler(t, t2, true)()

	t1.Close()

	args := contract.RequestVoteArgs{Term: 1}
	_, err := t1.RequestVote(1, args)
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemRequestVotePeerClosed проверяет, что после закрытия транспорта
// соседа вызов RequestVote возвращает contract.ErrRaftShutdown.
func TestInmemRequestVotePeerClosed(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	t2.Close()

	args := contract.RequestVoteArgs{Term: 1}
	_, err := t1.RequestVote(1, args)
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemConnect проверяет, что после Connect метод IsDisconnected
// возвращает false для подключённого соседа.
func TestInmemConnect(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	t2 := NewInmemTransport("test-1")
	defer t1.Close()
	defer t2.Close()

	if !t1.IsDisconnected(1) {
		t.Fatal("expected peer 1 to be disconnected before Connect")
	}

	t1.Connect(1, t2)
	if t1.IsDisconnected(1) {
		t.Fatal("expected peer 1 to be connected after Connect")
	}
}

// TestInmemDisconnect проверяет, что после Disconnect сосед отмечен
// как отключённый, а AppendEntries возвращает contract.ErrNotReachable.
func TestInmemDisconnect(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	_ = t2

	t1.Disconnect(1)
	if !t1.IsDisconnected(1) {
		t.Fatal("expected peer 1 to be disconnected")
	}

	// Убедимся, что после Disconnect отправка не работает
	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrNotReachable {
		t.Fatalf("want ErrNotReachable, got %v", err)
	}
}

// TestInmemDisconnectAll проверяет, что DisconnectAll отключает
// обоих ранее подключённых соседей.
func TestInmemDisconnectAll(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	t2 := NewInmemTransport("test-1")
	t3 := NewInmemTransport("test-2")
	defer t1.Close()
	defer t2.Close()
	defer t3.Close()

	t1.Connect(1, t2)
	t1.Connect(2, t3)

	if t1.IsDisconnected(1) || t1.IsDisconnected(2) {
		t.Fatal("expected peers to be connected after Connect")
	}

	t1.DisconnectAll()
	if !t1.IsDisconnected(1) {
		t.Fatal("expected peer 1 to be disconnected after DisconnectAll")
	}
	if !t1.IsDisconnected(2) {
		t.Fatal("expected peer 2 to be disconnected after DisconnectAll")
	}
}

// TestInmemDoubleDisconnect проверяет, что попытки отключить неизвестного
// или уже отключённого соседа не вызывают panic.
func TestInmemDoubleDisconnect(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	defer t1.Close()

	// Disconnect несуществующего peer
	t1.Disconnect(999)

	// Double Disconnect существующего
	t1.Connect(1, NewInmemTransport("test-1"))
	t1.Disconnect(1)
	t1.Disconnect(1) // не должно panic
}

// TestInmemConnectThenSend проверяет, что после Connect отправка работает,
// а после Disconnect — нет.
func TestInmemConnectThenSend(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	defer startInmemHandler(t, t2, true)()

	// После Connect — отправка работает
	args := contract.AppendEntriesArgs{Term: 1}
	reply, err := t1.AppendEntries(1, args)
	if err != nil {
		t.Fatalf("AppendEntries after Connect failed: %v", err)
	}
	if !reply.Success {
		t.Fatal("AppendEntries after Connect: Success = false")
	}

	// Disconnect
	t1.Disconnect(1)

	// После Disconnect — отправка не работает
	_, err = t1.AppendEntries(1, args)
	if err != contract.ErrNotReachable {
		t.Fatalf("want ErrNotReachable, got %v", err)
	}
}

// TestInmemClose проверяет, что после Close отправка AppendEntries
// завершается contract.ErrRaftShutdown.
func TestInmemClose(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2 := NewInmemTransport("test-0"), NewInmemTransport("test-1")
	t1.Connect(1, t2)
	t2.Connect(0, t1)
	defer t2.Close()
	defer startInmemHandler(t, t2, true)()

	t1.Close()

	args := contract.AppendEntriesArgs{Term: 1}
	_, err := t1.AppendEntries(1, args)
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemDoubleClose проверяет, что вызов Close дважды не вызывает panic.
func TestInmemDoubleClose(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	t1.Close()
	t1.Close() // не должно panic
}

// TestInmemCloseConsumerDrain запускает AppendEntries без обработчика
// на стороне получателя. После закрытия транспорта получателя тест
// ожидает contract.ErrRaftShutdown в течение одной секунды.
func TestInmemCloseConsumerDrain(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	// Отправляем RPC без обработчика — потребитель сообщений не запущен.
	// AppendEntries заблокируется на отправке или на ожидании ответа.
	// Но мы не ждём — закрываем t2 и проверяем, что Close дренирует consumerCh.
	errCh := make(chan error, 1)
	go func() {
		_, err := t1.AppendEntries(1, contract.AppendEntriesArgs{Term: 1})
		errCh <- err
	}()

	// Ждём небольшой интервал, чтобы AppendEntries успел отправить RPC в consumerCh
	// keep: timing — окно является предметом проверки в этом месте;
	// наблюдаемого признака состояния здесь нет.
	time.Sleep(10 * time.Millisecond)

	// Закрываем t2 — это должно разблокировать AppendEntries (через peer.shutdownCh)
	// и дренировать consumerCh
	t2.Close()

	// Проверяем, что AppendEntries завершился с ошибкой, а не заблокировался навсегда
	select {
	case err := <-errCh:
		if err != contract.ErrRaftShutdown {
			t.Fatalf("want ErrRaftShutdown, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AppendEntries blocked after Close")
	}
}

// TestInmemStubsReturnNotImplemented проверяет, что при обращении
// к неподключённому соседу TimeoutNow и InstallSnapshot возвращают
// contract.ErrNotReachable.
func TestInmemStubsReturnNotImplemented(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	defer trans.Close()
	t.Run("TimeoutNow", func(t *testing.T) {
		_, err := trans.TimeoutNow(1, contract.TimeoutNowRequest{})
		if err != contract.ErrNotReachable {
			t.Fatalf("want ErrNotReachable, got %v", err)
		}
	})
	t.Run("InstallSnapshot", func(t *testing.T) {
		_, err := trans.InstallSnapshot(1, contract.InstallSnapshotRequest{}, nil)
		// InstallSnapshot теперь реализован — peer не подключён, ошибка contract.ErrNotReachable.
		if err != contract.ErrNotReachable {
			t.Fatalf("want ErrNotReachable, got %v", err)
		}
	})
}

// TestInmemAppendPipelineReturnsNotImplemented проверяет, что
// AppendEntriesPipeline возвращает contract.ErrNotImplemented.
func TestInmemAppendPipelineReturnsNotImplemented(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	defer trans.Close()

	_, err := trans.AppendEntriesPipeline(1)
	if err != contract.ErrNotImplemented {
		t.Fatalf("want ErrNotImplemented, got %v", err)
	}
}

// TestInmemConcurrentSend проверяет успешную отправку AppendEntries
// из десяти горутин двум соседям.
func TestInmemConcurrentSend(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	// Создаём 3 транспорта, соединённых в полную mesh-сеть
	t0 := NewInmemTransport("test-0")
	t1 := NewInmemTransport("test-1")
	t2 := NewInmemTransport("test-2")
	defer t0.Close()
	defer t1.Close()
	defer t2.Close()

	t0.Connect(1, t1)
	t0.Connect(2, t2)
	t1.Connect(0, t0)
	t1.Connect(2, t2)
	t2.Connect(0, t0)
	t2.Connect(1, t1)

	// Запускаем обработчики на t1 и t2
	stop := startInmemHandler(t, t1, true)
	defer stop()
	stop2 := startInmemHandler(t, t2, true)
	defer stop2()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var peer contract.ServerID
			if id%2 == 0 {
				peer = 1
			} else {
				peer = 2
			}
			args := contract.AppendEntriesArgs{Term: 1, LeaderID: 0}
			reply, err := t0.AppendEntries(peer, args)
			if err != nil {
				t.Errorf("AppendEntries to peer %d failed: %v", peer, err)
				return
			}
			if !reply.Success {
				t.Errorf("AppendEntries to peer %d: Success = false", peer)
			}
		}(i)
	}
	wg.Wait()
}

// TestInmemConcurrentConnectDisconnect вызывает Connect и Disconnect
// для одного соседа из нескольких горутин. Запуск с -race позволяет
// обнаружить гонки данных.
func TestInmemConcurrentConnectDisconnect(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t0 := NewInmemTransport("test-0")
	t1 := NewInmemTransport("test-1")
	defer t0.Close()
	defer t1.Close()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0.Connect(1, t1)
			t0.Disconnect(1)
		}()
	}
	wg.Wait()
}

// TestInmemManyRoundTrips проверяет 100 последовательных AppendEntries.
func TestInmemManyRoundTrips(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()
	defer startInmemHandler(t, t2, true)()

	for i := 0; i < 100; i++ {
		args := contract.AppendEntriesArgs{
			Term:     i + 1,
			LeaderID: 0,
		}
		reply, err := t1.AppendEntries(1, args)
		if err != nil {
			t.Fatalf("AppendEntries %d failed: %v", i, err)
		}
		if reply.Term != i+1 {
			t.Fatalf("AppendEntries %d: reply.Term = %d, want %d", i, reply.Term, i+1)
		}
	}
}

// TestInmemTransportNoGoroutineLeak с помощью leaktest проверяет,
// что после закрытия транспорта нет утечек горутин.
func TestInmemTransportNoGoroutineLeak(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1 := NewInmemTransport("test-0")
	// Просто создаём и закрываем — проверяем только утечку
	t1.Close()
}

// TestInmemLocalAddr проверяет LocalAddr().
func TestInmemLocalAddr(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("my-addr")
	defer trans.Close()
	if addr := trans.LocalAddr(); addr != "my-addr" {
		t.Fatalf("LocalAddr() = %q, want %q", addr, "my-addr")
	}
}

// TestInmemSetHeartbeatHandler проверяет, что SetHeartbeatHandler
// сохраняет обработчик пульса, и вызывает его напрямую.
func TestInmemSetHeartbeatHandler(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	defer trans.Close()

	called := false
	trans.SetHeartbeatHandler(func(rpc contract.RPC) {
		called = true
	})
	if trans.heartbeat == nil {
		t.Fatal("heartbeat handler is nil after SetHeartbeatHandler")
	}
	// Вызываем сохранённую функцию
	trans.heartbeat(contract.RPC{})
	if !called {
		t.Fatal("heartbeat handler was not called")
	}
}

// TestInmemConsumerIsUnbuffered проверяет, что Consumer() возвращает
// небуферизированный канал.
func TestInmemConsumerIsUnbuffered(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	defer trans.Close()
	if cap(trans.Consumer()) != 0 {
		t.Fatalf("Consumer() channel capacity = %d, want 0", cap(trans.Consumer()))
	}
}

// TestInmemDisconnectPeerCallsSideEffect проверяет, что после отключения
// соседа на одном узле сосед по-прежнему может отправить ему AppendEntries.
func TestInmemDisconnectPeerCallsSideEffect(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	// Disconnect только t1 → t2
	t1.Disconnect(1)

	// t2 → t1 должно всё ещё работать (если t2 не отключал t1)
	// Проверяем через startInmemHandler
	defer startInmemHandler(t, t1, true)()

	args := contract.AppendEntriesArgs{Term: 1}
	reply, err := t2.AppendEntries(0, args)
	if err != nil {
		t.Fatalf("AppendEntries from t2 to t1 failed after t1 disconnected: %v", err)
	}
	if !reply.Success {
		t.Fatal("AppendEntries from t2 to t1: Success = false")
	}
}

// TestInmemAppendEntriesError сверяет текст ошибки, которую возвращает
// AppendEntries, с сообщением обработчика из RespChan.
func TestInmemAppendEntriesError(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	// Обработчик, возвращающий ошибку
	done := make(chan struct{})
	go func() {
		select {
		case rpc := <-t2.Consumer():
			rpc.RespChan <- contract.RPCResponse{Error: errors.New("raft: test error")}
		case <-done:
		}
	}()
	defer close(done)

	_, err := t1.AppendEntries(1, contract.AppendEntriesArgs{Term: 1})
	if err == nil || err.Error() != "raft: test error" {
		t.Fatalf("want 'raft: test error', got %v", err)
	}
}

// TestInmemRequestVoteError проверяет, что RequestVote возвращает
// полученную от обработчика ошибку contract.ErrRaftShutdown без изменений.
func TestInmemRequestVoteError(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	done := make(chan struct{})
	go func() {
		select {
		case rpc := <-t2.Consumer():
			rpc.RespChan <- contract.RPCResponse{Error: contract.ErrRaftShutdown}
		case <-done:
		}
	}()
	defer close(done)

	_, err := t1.RequestVote(1, contract.RequestVoteArgs{Term: 1})
	if err != contract.ErrRaftShutdown {
		t.Fatalf("want ErrRaftShutdown, got %v", err)
	}
}

// TestInmemCloseWithPendingRPC проверяет, что при отсутствии обработчика
// вызов AppendEntries завершается с ошибкой contract.ErrRaftShutdown
// в течение секунды после закрытия транспорта получателя.
func TestInmemCloseWithPendingRPC(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	// Отправляем RPC без обработчика — он зависнет в consumerCh
	errCh := make(chan error, 1)
	go func() {
		_, err := t1.AppendEntries(1, contract.AppendEntriesArgs{Term: 1})
		errCh <- err
	}()

	// Даём время RPC дойти до consumerCh
	// keep: timing — окно является предметом проверки в этом месте;
	// наблюдаемого признака состояния здесь нет.
	time.Sleep(10 * time.Millisecond)

	// Закрываем t2 — это должно разблокировать AppendEntries
	// (через peer.shutdownCh) и дренировать consumerCh
	t2.Close()

	select {
	case err := <-errCh:
		if err != contract.ErrRaftShutdown {
			t.Fatalf("want ErrRaftShutdown, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked or AppendEntries didn't return")
	}
}

// TestInmemAppendEntriesDeepCopy проверяет, что AppendEntries копирует
// записи и байты Data на границе отправки: изменение исходного среза
// после возврата RPC не затрагивает полученные данные.
func TestInmemAppendEntriesDeepCopy(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	done := make(chan struct{})
	var received []raft.LogEntry
	go func() {
		select {
		case rpc := <-t2.Consumer():
			cmd, ok := rpc.Command.(*contract.AppendEntriesArgs)
			if !ok {
				t.Errorf("Command = %T, want *contract.AppendEntriesArgs", rpc.Command)
				return
			}
			received = make([]raft.LogEntry, len(cmd.Entries))
			copy(received, cmd.Entries)
			rpc.RespChan <- contract.RPCResponse{
				Reply: &contract.AppendEntriesReply{Success: true, Term: cmd.Term},
			}
		case <-done:
		}
	}()
	defer close(done)

	originalData := []byte("original")
	entries := []raft.LogEntry{{Index: 1, Term: 1, Data: originalData}}
	args := contract.AppendEntriesArgs{
		Term:         1,
		LeaderID:     0,
		PrevLogIndex: -1,
		PrevLogTerm:  -1,
		Entries:      entries,
		LeaderCommit: -1,
	}
	_, err := t1.AppendEntries(1, args)
	if err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}

	// Изменяем исходный срез и разделяемые байты после возврата RPC.
	entries[0].Index = 99
	entries[0].Term = 99
	entries[0].Data[0] = 'X'

	if len(received) != 1 {
		t.Fatalf("received entries len = %d, want 1", len(received))
	}
	if received[0].Index != 1 || received[0].Term != 1 {
		t.Fatalf("received metadata mutated: index=%d term=%d", received[0].Index, received[0].Term)
	}
	if string(received[0].Data) != "original" {
		t.Fatalf("received data mutated: %q", received[0].Data)
	}
}

// TestInmemAppendEntriesWithEntries отправляет одну запись журнала
// и проверяет поля Success и ConflictIndex в ответе.
func TestInmemAppendEntriesWithEntries(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	t1, t2, cleanup := newInmemPair(t)
	defer cleanup()

	done := make(chan struct{})
	go func() {
		select {
		case rpc := <-t2.Consumer():
			cmd, ok := rpc.Command.(*contract.AppendEntriesArgs)
			if !ok {
				t.Errorf("Command = %T, want *contract.AppendEntriesArgs", rpc.Command)
				return
			}
			rpc.RespChan <- contract.RPCResponse{
				Reply: &contract.AppendEntriesReply{
					Success:       true,
					Term:          cmd.Term,
					ConflictIndex: cmd.PrevLogIndex + len(cmd.Entries),
				},
			}
		case <-done:
		}
	}()
	defer close(done)

	entries := []raft.LogEntry{{Index: 0, Term: 1, Data: []byte("cmd1")}}
	args := contract.AppendEntriesArgs{
		Term:         1,
		LeaderID:     0,
		PrevLogIndex: -1,
		PrevLogTerm:  -1,
		Entries:      entries,
		LeaderCommit: -1,
	}
	reply, err := t1.AppendEntries(1, args)
	if err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}
	if !reply.Success {
		t.Fatal("AppendEntries: Success = false")
	}
	if reply.ConflictIndex != 0 {
		t.Fatalf("ConflictIndex = %d, want 0", reply.ConflictIndex)
	}
}

// TestInmemCloseIdempotent проверяет, что три последовательных вызова
// Close не вызывают panic.
func TestInmemCloseIdempotent(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	trans := NewInmemTransport("test")
	trans.Close()
	trans.Close()
	trans.Close()
	// Если panic не произошло — тест пройден
}

// TestInmemNewTransportMultiple поочерёдно создаёт десять транспортов
// и сверяет LocalAddr каждого из них с адресом, заданным при создании.
func TestInmemNewTransportMultiple(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()
	for i := 0; i < 10; i++ {
		trans := NewInmemTransport(contract.ServerAddress(fmt.Sprintf("node-%d", i)))
		if trans.LocalAddr() != contract.ServerAddress(fmt.Sprintf("node-%d", i)) {
			t.Fatalf("unexpected address for node %d", i)
		}
		trans.Close()
	}
}
