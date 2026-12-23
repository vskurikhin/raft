package kvclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/api"
)

// okHandler отвечает статусом OK на любой запрос KV.
func okHandler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeResponse(t, w, r, api.StatusOK)
	})
}

// notLeaderHandler отвечает «не лидер», заставляя клиента перейти
// на следующий адрес.
func notLeaderHandler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeResponse(t, w, r, api.StatusNotLeader)
	})
}

// hangingHandler не отвечает до отмены запроса клиентом либо до закрытия
// канала done, освобождающего обработчик при завершении теста.
func hangingHandler(done <-chan struct{}) http.Handler {
	return http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		}
	})
}

// methodNotAllowedHandler отвечает HTTP 405 на любой запрос.
func methodNotAllowedHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	})
}

// notFoundHandler отвечает HTTP 404 на любой запрос.
func notFoundHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	})
}

// slowHandler отвечает статусом OK с задержкой delay.
func slowHandler(t *testing.T, delay time.Duration) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		writeResponse(t, w, r, api.StatusOK)
	})
}

func writeResponse(t *testing.T, w http.ResponseWriter, r *http.Request, status api.ResponseStatus) {
	t.Helper()
	var resp any
	switch {
	case strings.HasPrefix(r.URL.Path, "/get/"):
		resp = api.GetResponse{RespStatus: status, KeyFound: true, Value: "value"}
	case strings.HasPrefix(r.URL.Path, "/weak-get/"):
		resp = api.GetResponse{RespStatus: status, KeyFound: true, Value: "value"}
	case strings.HasPrefix(r.URL.Path, "/put/"):
		resp = api.PutResponse{RespStatus: status}
	case strings.HasPrefix(r.URL.Path, "/delete/"):
		resp = api.DeleteResponse{RespStatus: status, KeyFound: true, PrevValue: "prev"}
	default:
		resp = api.StatusResponse{RespStatus: status}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		t.Errorf("encoding response: %v", err)
	}
}

// serverAddr возвращает адрес вида host:port тестового сервера.
func serverAddr(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	addr, ok := strings.CutPrefix(srv.URL, "http://")
	if !ok {
		t.Fatalf("unexpected test server URL: %s", srv.URL)
	}
	return addr
}

// TestClientConcurrentUse проверяет выполнение операций из нескольких
// горутин через общий клиент, когда первый сервер отвечает StatusNotLeader.
func TestClientConcurrentUse(t *testing.T) {
	okSrv := httptest.NewServer(okHandler(t))
	defer okSrv.Close()
	notLeaderSrv := httptest.NewServer(notLeaderHandler(t))
	defer notLeaderSrv.Close()

	client := New([]string{serverAddr(t, notLeaderSrv), serverAddr(t, okSrv)})

	const goroutines = 8
	const perGoroutine = 20
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			for range perGoroutine {
				if _, _, err := client.ConsensusGet(ctx, "key"); err != nil {
					t.Errorf("goroutine %d: ConsensusGet: %v", id, err)
					return
				}
				if _, _, err := client.WeakGet(ctx, "key"); err != nil {
					t.Errorf("goroutine %d: WeakGet: %v", id, err)
					return
				}
				if _, _, err := client.Put(ctx, "key", "value"); err != nil {
					t.Errorf("goroutine %d: Put: %v", id, err)
					return
				}
				if _, _, err := client.Delete(ctx, "key"); err != nil {
					t.Errorf("goroutine %d: Delete: %v", id, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

// TestWeakGetReturnsValueAndFound проверяет, что WeakGet возвращает
// значение и признак наличия ключа из ответа сервера.
func TestWeakGetReturnsValueAndFound(t *testing.T) {
	okSrv := httptest.NewServer(okHandler(t))
	defer okSrv.Close()

	client := New([]string{serverAddr(t, okSrv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	value, found, err := client.WeakGet(ctx, "key")
	if err != nil {
		t.Fatalf("WeakGet: %v", err)
	}
	if value != "value" || !found {
		t.Errorf("WeakGet = (%q, %v); want (%q, %v)", value, found, "value", true)
	}
}

// TestDeleteReturnsPrevAndFound проверяет, что Delete возвращает прежнее
// значение и признак существования ключа из ответа сервера.
func TestDeleteReturnsPrevAndFound(t *testing.T) {
	okSrv := httptest.NewServer(okHandler(t))
	defer okSrv.Close()

	client := New([]string{serverAddr(t, okSrv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	prev, found, err := client.Delete(ctx, "key")
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if prev != "prev" || !found {
		t.Errorf("Delete = (%q, %v); want (%q, %v)", prev, found, "prev", true)
	}
}

// TestNewUsesDefaultTimeout проверяет, что клиент, созданный через New,
// переходит ко второму адресу, если первый сервер не отвечает.
// Общее время чтения должно быть от _defaultRequestTimeout/2 до 2*_defaultRequestTimeout.
func TestNewUsesDefaultTimeout(t *testing.T) {
	done := make(chan struct{})
	hangSrv := httptest.NewServer(hangingHandler(done))
	defer hangSrv.Close()
	defer close(done)
	okSrv := httptest.NewServer(okHandler(t))
	defer okSrv.Close()

	client := New([]string{serverAddr(t, hangSrv), serverAddr(t, okSrv)})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	if _, _, err := client.ConsensusGet(ctx, "key"); err != nil {
		t.Fatalf("ConsensusGet: %v", err)
	}
	elapsed := time.Since(start)

	if elapsed < _defaultRequestTimeout/2 {
		t.Errorf("elapsed = %v, want at least %v", elapsed, _defaultRequestTimeout/2)
	}
	if elapsed > 2*_defaultRequestTimeout {
		t.Errorf("elapsed = %v, want at most %v", elapsed, 2*_defaultRequestTimeout)
	}
	if got := client.leader(); got != 1 {
		t.Errorf("leader = %d, want 1", got)
	}
}

// TestNewWithTimeout проверяет чтение с задержкой ответа в 1,2 с.
// Клиент с ограничением 5 с на запрос получает ответ, а клиент
// с настройками по умолчанию завершает операцию с ошибкой.
func TestNewWithTimeout(t *testing.T) {
	const responseDelay = 1200 * time.Millisecond

	slowSrv := httptest.NewServer(slowHandler(t, responseDelay))
	defer slowSrv.Close()
	addrs := []string{serverAddr(t, slowSrv)}

	client := NewWithTimeout(addrs, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	start := time.Now()
	if _, _, err := client.ConsensusGet(ctx, "key"); err != nil {
		t.Fatalf("ConsensusGet with 5s timeout: %v", err)
	}
	if elapsed := time.Since(start); elapsed < responseDelay {
		t.Errorf("elapsed = %v, want at least %v", elapsed, responseDelay)
	}

	// Тот же сервер и таймаут по умолчанию: каждый запрос обрывается
	// раньше ответа, и операция не завершается до отмены контекста.
	defaultClient := New(addrs)
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shortCancel()
	if _, _, err := defaultClient.ConsensusGet(shortCtx, "key"); err == nil {
		t.Error("ConsensusGet with default timeout: want error, got nil")
	}
}

// TestWeakGetMethodNotAllowedFailsFast проверяет, что при HTTP 405
// WeakGet возвращает errMethodNotAllowed менее чем за две секунды.
func TestWeakGetMethodNotAllowedFailsFast(t *testing.T) {
	srv := httptest.NewServer(methodNotAllowedHandler())
	defer srv.Close()

	client := New([]string{serverAddr(t, srv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, _, err := client.WeakGet(ctx, "key")
	if err == nil {
		t.Fatal("WeakGet: want error, got nil")
	}
	if !errors.Is(err, errMethodNotAllowed) {
		t.Errorf("WeakGet error = %v; want errors.Is(err, errMethodNotAllowed)", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Errorf("WeakGet took %v; want < 2s (fails fast, not deadline)", elapsed)
	}
	if got := client.leader(); got != 0 {
		t.Errorf("leader = %d, want 0 (no rotation)", got)
	}
}

// TestWeakGetRouteMismatchFailsFast проверяет, что при HTTP 404
// WeakGet возвращает errRouteMismatch менее чем за две секунды.
func TestWeakGetRouteMismatchFailsFast(t *testing.T) {
	srv := httptest.NewServer(notFoundHandler())
	defer srv.Close()

	client := New([]string{serverAddr(t, srv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, _, err := client.WeakGet(ctx, "key")
	if err == nil {
		t.Fatal("WeakGet: want error, got nil")
	}
	if !errors.Is(err, errRouteMismatch) {
		t.Errorf("WeakGet error = %v; want errors.Is(err, errRouteMismatch)", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Errorf("WeakGet took %v; want < 2s (fails fast, not deadline)", elapsed)
	}
	if got := client.leader(); got != 0 {
		t.Errorf("leader = %d, want 0 (no rotation)", got)
	}
}

// TestVerifyLeaderMethodNotAllowedFailsFast проверяет, что при HTTP 405
// VerifyLeader возвращает errMethodNotAllowed менее чем за две секунды
// и индекс адреса в списке клиента остаётся равным нулю.
func TestVerifyLeaderMethodNotAllowedFailsFast(t *testing.T) {
	srv := httptest.NewServer(methodNotAllowedHandler())
	defer srv.Close()

	// Двухадресный клиент: при len(addrs)==2 ротация наблюдаема
	// ((0+1)%2=1) — ассерт leader()==0 действительно доказывает
	// отсутствие ротации (одноадресный клиент делает его вакуумным).
	client := New([]string{serverAddr(t, srv), serverAddr(t, srv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, err := client.VerifyLeader(ctx)
	if err == nil {
		t.Fatal("VerifyLeader: want error, got nil")
	}
	if !errors.Is(err, errMethodNotAllowed) {
		t.Errorf("VerifyLeader error = %v; want errors.Is(err, errMethodNotAllowed)", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Errorf("VerifyLeader took %v; want < 2s (fails fast, not deadline)", elapsed)
	}
	if got := client.leader(); got != 0 {
		t.Errorf("leader = %d, want 0 (no rotation)", got)
	}
}

// TestVerifyLeaderRouteMismatchFailsFast проверяет, что при HTTP 404
// VerifyLeader возвращает errRouteMismatch менее чем за две секунды
// и индекс адреса в списке клиента остаётся равным нулю.
func TestVerifyLeaderRouteMismatchFailsFast(t *testing.T) {
	srv := httptest.NewServer(notFoundHandler())
	defer srv.Close()

	// Двухадресный клиент (см. TestVerifyLeaderMethodNotAllowedFailsFast).
	client := New([]string{serverAddr(t, srv), serverAddr(t, srv)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	start := time.Now()
	_, err := client.VerifyLeader(ctx)
	if err == nil {
		t.Fatal("VerifyLeader: want error, got nil")
	}
	if !errors.Is(err, errRouteMismatch) {
		t.Errorf("VerifyLeader error = %v; want errors.Is(err, errRouteMismatch)", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Errorf("VerifyLeader took %v; want < 2s (fails fast, not deadline)", elapsed)
	}
	if got := client.leader(); got != 0 {
		t.Errorf("leader = %d, want 0 (no rotation)", got)
	}
}
