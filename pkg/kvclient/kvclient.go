package kvclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/vskurikhin/raft/pkg/api"
)

// DebugClient включает отладочный вывод клиента при значении больше нуля.
const DebugClient = 0

const (
	// _defaultRequestTimeout ограничивает время одной попытки HTTP-запроса
	// для клиента, созданного с помощью New.
	_defaultRequestTimeout = 500 * time.Millisecond
)

type KVClient struct {
	addrs []string

	// assumedLeader — индекс (в addrs) сервиса, который в данный момент
	// предполагается лидером кластера. По умолчанию инициализируется нулём,
	// что не влияет на общность алгоритма. Один экземпляр клиента разделяется
	// несколькими горутинами, поэтому индекс читается и меняется атомарно.
	assumedLeader atomic.Int64

	// requestTimeout — таймаут одного HTTP-запроса этого экземпляра клиента.
	requestTimeout time.Duration

	// clientID — уникальный идентификатор клиента. Управляется внутри этого
	// файла путём увеличения глобального счётчика _clientCount.
	clientID int32
}

var (
	// errMethodNotAllowed означает, что на GET-запрос слабого чтения
	// или проверки лидерства сервер ответил HTTP 405.
	errMethodNotAllowed = errors.New("server returned 405 Method Not Allowed")

	// errRouteMismatch означает, что сервер ответил HTTP 404 на GET-запрос.
	errRouteMismatch = errors.New("server returned 404 Not Found")
)

// New создаёт клиента с ограничением в 500 мс на каждую попытку
// HTTP-запроса. Для выполнения операций нужен хотя бы один адрес
// в формате host:port. Клиент использует переданный срез serviceAddrs
// без копирования.
func New(serviceAddrs []string) *KVClient {
	return NewWithTimeout(serviceAddrs, _defaultRequestTimeout)
}

// NewWithTimeout создаёт клиента с заданным временем ожидания одной
// попытки HTTP-запроса. Как и для New, для работы нужен непустой
// список адресов в формате host:port. Контекст операции ограничивает
// суммарное время всех попыток.
func NewWithTimeout(serviceAddrs []string, timeout time.Duration) *KVClient {
	return &KVClient{
		addrs:          serviceAddrs,
		requestTimeout: timeout,
		clientID:       _clientCount.Add(1),
	}
}

// _clientCount присваивает клиентам последовательные номера в пределах процесса.
var _clientCount atomic.Int32

// VerifyLeader возвращает индекс адреса в списке serviceAddrs, по которому
// сервер подтвердил лидерство. При ошибке возвращает −1 и ошибку.
//
// Клиент отправляет GET /verifyleader/ без тела. Сервер проверяет
// лидерство через ReadIndex и возвращает StatusResponse. При StatusNotLeader
// клиент пробует следующий адрес. Ответы HTTP 404 и 405 завершают проверку
// с ошибкой без повторного запроса.
func (c *KVClient) VerifyLeader(ctx context.Context) (int, error) {
	for {
		leader := c.leader()
		path := fmt.Sprintf("http://%s/verifyleader/", c.addrs[leader])

		reqCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
		var sr api.StatusResponse
		err := sendJSONGetRequest(reqCtx, path, &sr)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return -1, err
			}
			// Метод маршрута одинаков для всех узлов кластера —
			// повтор по другому адресу бессмыслен.
			if errors.Is(err, errMethodNotAllowed) || errors.Is(err, errRouteMismatch) {
				return -1, err
			}
			c.nextLeader()
			continue
		}

		switch sr.Status() {
		case api.StatusOK:
			return leader, nil
		case api.StatusNotLeader:
			c.nextLeader()
			continue
		default:
			c.nextLeader()
			continue
		}
	}
}

// Put записывает значение value по ключу key. При успехе возвращает
// прежнее значение ключа и признак его существования до записи.
func (c *KVClient) Put(ctx context.Context, key, value string) (string, bool, error) {
	putReq := api.PutRequest{
		Key:   key,
		Value: value,
	}
	var putResp api.PutResponse
	err := c.send(ctx, "put", putReq, &putResp)
	return putResp.PrevValue, putResp.KeyFound, err
}

// ConsensusGet выполняет сильное чтение. Сервер добавляет команду
// CommandGet в журнал и отвечает после её применения к машине состояний.
// При успехе метод возвращает значение и признак наличия ключа.
func (c *KVClient) ConsensusGet(ctx context.Context, key string) (string, bool, error) {
	getReq := api.GetRequest{
		Key: key,
	}
	var getResp api.GetResponse
	err := c.send(ctx, "get", getReq, &getResp)
	return getResp.Value, getResp.KeyFound, err
}

// WeakGet выполняет слабое чтение и возвращает значение и признак
// наличия ключа. Сервер подтверждает лидерство через ReadIndex
// и читает локальные данные без добавления команды в журнал.
//
// Клиент передаёт ключ в пути GET /weak-get/{key}. Для ключей "." и ".."
// он кодирует каждую точку как %2E, для остальных применяет url.PathEscape.
func (c *KVClient) WeakGet(ctx context.Context, key string) (string, bool, error) {
	var getResp api.GetResponse
	err := c.sendGet(ctx, "weak-get", key, &getResp)
	return getResp.Value, getResp.KeyFound, err
}

// CAS заменяет значение существующего ключа на value, если его текущее
// значение совпадает с compare. Возвращает прежнее значение, признак
// существования ключа до операции и ошибку. При несовпадении значений
// для существующего ключа признак остаётся равным true.
func (c *KVClient) CAS(ctx context.Context, key, compare, value string) (string, bool, error) {
	casReq := api.CASRequest{
		Key:          key,
		CompareValue: compare,
		Value:        value,
	}
	var casResp api.CASResponse
	err := c.send(ctx, "cas", casReq, &casResp)
	return casResp.PrevValue, casResp.KeyFound, err
}

// Delete удаляет ключ через консенсус. При успехе возвращает прежнее
// значение и признак существования ключа до удаления. Для отсутствующего
// ключа возвращает ("", false, nil).
func (c *KVClient) Delete(ctx context.Context, key string) (string, bool, error) {
	delReq := api.DeleteRequest{
		Key: key,
	}
	var delResp api.DeleteResponse
	err := c.send(ctx, "delete", delReq, &delResp)
	return delResp.PrevValue, delResp.KeyFound, err
}

func (c *KVClient) send(ctx context.Context, route string, req any, resp api.Response) error {
	for {
		reqCtx, reqCtxCancel := context.WithTimeout(ctx, c.requestTimeout)
		path := fmt.Sprintf("http://%s/%s/", c.addrs[c.leader()], route)

		c.clientLogf("sending %#v to %v", req, path)
		if err := sendJSONRequest(reqCtx, path, req, resp); err != nil {
			reqCtxCancel()
			if ctx.Err() != nil {
				return err
			}
			c.clientLogf("request failed: %v; switching to next address", err)
			c.nextLeader()
			continue
		}
		reqCtxCancel()
		c.clientLogf("received response %#v", resp)

		switch resp.Status() {
		case api.StatusNotLeader:
			c.clientLogf("not leader: will try next address")
			c.nextLeader()
			continue
		case api.StatusOK:
			return nil
		case api.StatusFailedCommit:
			return errors.New("commit failed; please retry")
		default:
			panic("unreachable")
		}
	}
}

// sendGet отправляет GET-запрос без тела, передавая ключ в пути.
// При StatusNotLeader клиент переходит к следующему адресу.
// При HTTP 404 или 405 метод сразу возвращает ошибку.
func (c *KVClient) sendGet(ctx context.Context, route, key string, resp api.Response) error {
	for {
		reqCtx, reqCtxCancel := context.WithTimeout(ctx, c.requestTimeout)
		path := fmt.Sprintf("http://%s/%s/%s", c.addrs[c.leader()], route, pathKey(key))

		c.clientLogf("sending GET key=%v to %v", key, path)
		if err := sendJSONGetRequest(reqCtx, path, resp); err != nil {
			reqCtxCancel()
			if ctx.Err() != nil {
				return err
			}
			if errors.Is(err, errMethodNotAllowed) || errors.Is(err, errRouteMismatch) {
				return err
			}
			c.clientLogf("request failed: %v; switching to next address", err)
			c.nextLeader()
			continue
		}
		reqCtxCancel()
		c.clientLogf("received response %#v", resp)

		switch resp.Status() {
		case api.StatusNotLeader:
			c.clientLogf("not leader: will try next address")
			c.nextLeader()
			continue
		case api.StatusOK:
			return nil
		case api.StatusFailedCommit:
			return errors.New("commit failed; please retry")
		default:
			panic("unreachable")
		}
	}
}

// pathKey кодирует ключ для пути /weak-get/ с помощью url.PathEscape.
// Ключи "." и ".." кодируются как %2E и %2E%2E, чтобы маршрутизатор
// сохранил эти сегменты пути.
func pathKey(key string) string {
	switch key {
	case ".":
		return "%2E"
	case "..":
		return "%2E%2E"
	default:
		return url.PathEscape(key)
	}
}

// sendJSONGetRequest отправляет GET-запрос без тела и при HTTP 200
// декодирует ответ из JSON. Остальные коды означают ошибку.
// Для HTTP 405 возвращает errMethodNotAllowed, для HTTP 404 — errRouteMismatch.
func sendJSONGetRequest(ctx context.Context, path string, respData any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, http.NoBody)
	if err != nil {
		return fmt.Errorf("creating HTTP request: %w", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()

	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusMethodNotAllowed {
			return errMethodNotAllowed
		}
		if resp.StatusCode == http.StatusNotFound {
			return errRouteMismatch
		}
		return fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}

	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(respData); err != nil {
		return fmt.Errorf("JSON-decoding response data: %w", err)
	}
	return nil
}

// clientLogf выводит отладочное сообщение, если DebugClient > 0.
func (c *KVClient) clientLogf(format string, args ...any) {
	if DebugClient > 0 {
		clientName := fmt.Sprintf("[client%03d] ", c.clientID)
		log.Printf(clientName+format, args...)
	}
}

// leader возвращает индекс адреса предполагаемого лидера в списке клиента.
func (c *KVClient) leader() int {
	return int(c.assumedLeader.Load())
}

// nextLeader выбирает следующий адрес по кругу. При одновременных
// вызовах из нескольких горутин клиент может пропустить адрес.
func (c *KVClient) nextLeader() {
	c.assumedLeader.Store(int64((c.leader() + 1) % len(c.addrs)))
}

func sendJSONRequest(ctx context.Context, path string, reqData, respData any) error {
	body := new(bytes.Buffer)
	enc := json.NewEncoder(body)
	if err := enc.Encode(reqData); err != nil {
		return fmt.Errorf("JSON-encoding request data: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, path, body)
	if err != nil {
		return fmt.Errorf("creating HTTP request: %w", err)
	}
	req.Header.Add("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()

	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(respData); err != nil {
		return fmt.Errorf("JSON-decoding response data: %w", err)
	}
	return nil
}
