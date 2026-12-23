package pkg

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
)

// verifyLeaderRequest отправляет запрос к /verifyleader/ с лимитом времени.
// Лимит задан на стороне клиента, поскольку обработчик ждёт результата
// VerifyLeader и не проверяет отмену запроса.
func verifyLeaderRequest(t *testing.T, method, addr string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 1800*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+"/verifyleader/", nil)
	if err != nil {
		t.Fatalf("building %s /verifyleader/ request: %v", method, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s /verifyleader/: %v", method, err)
	}
	return resp
}

// TestVerifyLeaderGetOnLeader проверяет, что на GET /verifyleader/
// лидер отвечает кодом 200 и возвращает StatusOK.
func TestVerifyLeaderGetOnLeader(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()
	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	resp := verifyLeaderRequest(t, http.MethodGet, addr)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /verifyleader/ status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var sr api.StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if sr.RespStatus != api.StatusOK {
		t.Errorf("GET /verifyleader/ on leader status = %v, want %v", sr.RespStatus, api.StatusOK)
	}
}

// TestVerifyLeaderGetOnFollower проверяет код 200 и заголовок
// Cache-Control: no-store в ответе на GET /verifyleader/ у ведомого.
// Допустимы StatusNotLeader и StatusOK, поскольку роль узла может измениться.
func TestVerifyLeaderGetOnFollower(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()
	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr((lid + 1) % 3)

	resp := verifyLeaderRequest(t, http.MethodGet, addr)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /verifyleader/ status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var sr api.StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if sr.RespStatus != api.StatusOK && sr.RespStatus != api.StatusNotLeader {
		t.Errorf("GET /verifyleader/ on follower status = %v, want StatusOK or StatusNotLeader", sr.RespStatus)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("GET /verifyleader/ on follower Cache-Control = %q, want %q", cc, "no-store")
	}
}

// TestVerifyLeaderPostMethodNotAllowed проверяет, что POST /verifyleader/
// возвращает код 405 с методом GET в заголовке Allow. Для HEAD ожидаются
// код 200, заголовок Cache-Control: no-store и пустое тело ответа.
func TestVerifyLeaderPostMethodNotAllowed(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()
	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	// POST: стандартный 405 маршрутизатора с Allow, содержащим GET.
	resp := verifyLeaderRequest(t, http.MethodPost, addr)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST /verifyleader/ status = %d, want %d", resp.StatusCode, http.StatusMethodNotAllowed)
	}
	if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "GET") {
		t.Errorf("POST /verifyleader/ Allow = %q, want it to contain GET", allow)
	}

	// HEAD: неявное обслуживание GET-паттерном — StatusOK, тело
	// подавлено, Cache-Control: no-store.
	ctx, cancel := context.WithTimeout(context.Background(), 1800*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "http://"+addr+"/verifyleader/", http.NoBody)
	if err != nil {
		t.Fatalf("building HEAD /verifyleader/ request: %v", err)
	}
	headResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HEAD /verifyleader/: %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Errorf("HEAD /verifyleader/ status = %d, want %d", headResp.StatusCode, http.StatusOK)
	}
	if cc := headResp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("HEAD /verifyleader/ Cache-Control = %q, want %q", cc, "no-store")
	}
	if len(headBody) != 0 {
		t.Errorf("HEAD /verifyleader/ body = %d bytes, want 0", len(headBody))
	}
}

// TestVerifyLeaderResponseNotCacheable проверяет наличие заголовка
// Cache-Control: no-store в ответе на GET /verifyleader/.
// Сохранять ответ нельзя, поскольку лидерство подтверждено только
// на момент проверки кворума.
func TestVerifyLeaderResponseNotCacheable(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()
	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	resp := verifyLeaderRequest(t, http.MethodGet, addr)
	_ = resp.Body.Close()
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("GET /verifyleader/ Cache-Control = %q, want %q", cc, "no-store")
	}
}

// TestVerifyLeaderClientRoundTrip проверяет, что клиент получает индекс
// лидера без ошибки. Адрес узла по этому индексу сравнивается с адресом
// лидера, определённого после вызова VerifyLeader.
func TestVerifyLeaderClientRoundTrip(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()
	h.CheckSingleLeader()

	c := h.NewClient()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := c.VerifyLeader(ctx)
	// Именно err == nil доказывает корректность декодирования и не зависит от перевыборов.
	if err != nil {
		t.Fatalf("VerifyLeader: %v", err)
	}

	// Совпадение индекса — против СВЕЖЕГО съёма лидера ПОСЛЕ вызова:
	// это снимает зависимость от перевыборов между исходным съёмом
	// и вызовом (при перевыборах клиент честно вернёт нового лидера,
	// и сравнение со старым лидером ложно падало бы). Остаточное окно
	// «вызов → повторный съём» исчезающе мало; редкий флак лечится
	// повторным прогоном.
	lidAfter := h.CheckSingleLeader()
	if h.ServiceAddr(got) != h.ServiceAddr(lidAfter) {
		t.Errorf("VerifyLeader returned index %d (addr %q), want current leader %d (addr %q)",
			got, h.ServiceAddr(got), lidAfter, h.ServiceAddr(lidAfter))
	}
}
