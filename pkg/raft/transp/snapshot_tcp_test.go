package transp

import (
	"bufio"
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const snapshotTestSize = 8 << 20

type snapshotTestConn struct {
	deadlineFailure string
	net.Conn
	mu            sync.Mutex
	reads, writes []time.Time
	flushTimeout  bool
	closed        chan struct{}
	once          sync.Once
}

func (c *snapshotTestConn) SetReadDeadline(d time.Time) error {
	if c.deadlineFailure == "read" {
		return errors.New("injected read deadline failure")
	}
	c.mu.Lock()
	c.reads = append(c.reads, d)
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(d)
}
func (c *snapshotTestConn) SetWriteDeadline(d time.Time) error {
	if c.deadlineFailure == "write" {
		return errors.New("injected write deadline failure")
	}
	c.mu.Lock()
	c.writes = append(c.writes, d)
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(d)
}
func (c *snapshotTestConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}
func (c *snapshotTestConn) Write(p []byte) (int, error) {
	if c.flushTimeout {
		c.mu.Lock()
		d := c.writes[len(c.writes)-1]
		c.mu.Unlock()
		timer := time.NewTimer(time.Until(d))
		defer timer.Stop()
		select {
		case <-timer.C:
			return 0, os.ErrDeadlineExceeded
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	return c.Conn.Write(p)
}

type snapshotTestListener struct {
	net.Listener
	accepted        chan *snapshotTestConn
	flush           bool
	deadlineFailure string
}

func (l *snapshotTestListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	w := &snapshotTestConn{Conn: c, closed: make(chan struct{}), flushTimeout: l.flush, deadlineFailure: l.deadlineFailure}
	l.accepted <- w
	return w, nil
}

func snapshotTCPPair(t *testing.T, base time.Duration, flush bool, failDeadline ...string) (*TCPTransport, *TCPTransport, <-chan *snapshotTestConn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &snapshotTestListener{Listener: listener, accepted: make(chan *snapshotTestConn, 8), flush: flush}
	if len(failDeadline) > 0 {
		wrapped.deadlineFailure = failDeadline[0]
	}
	server := &TCPTransport{consumerCh: make(chan contract.RPC), listener: wrapped, localAddr: contract.ServerAddress(listener.Addr().String()), connectionTimeout: time.Second, genericRPCTimeout: time.Second, installSnapshotTimeout: base, responseTimeout: base, peers: map[contract.ServerID]string{}, connPool: map[contract.ServerAddress][]*tcpConn{}, maxPool: 2, activeConns: map[net.Conn]struct{}{}, shutdownCh: make(chan struct{})}
	server.wg.Add(1)
	go server.acceptLoop()
	client, err := NewTCPTransport("127.0.0.1:0", uniformTCPTimeouts(time.Second), 2)
	if err != nil {
		t.Fatal(err)
	}
	client.Connect(1, string(server.LocalAddr()))
	t.Cleanup(func() { client.Close(); server.Close() })
	return client, server, wrapped.accepted
}
func snapshotWait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot event timeout")
		var zero T
		return zero
	}
}

func snapshotBuffers(t *testing.T, conn net.Conn) {
	t.Helper()
	tcp := conn.(*net.TCPConn)
	if err := tcp.SetReadBuffer(32 << 10); err != nil {
		t.Fatal(err)
	}
	if err := tcp.SetWriteBuffer(32 << 10); err != nil {
		t.Fatal(err)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var sizes [2]int
	var readErr, writeErr error
	if err := raw.Control(func(fd uintptr) {
		sizes[0], readErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
		sizes[1], writeErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
	}); err != nil {
		t.Fatal(err)
	}
	if readErr != nil || writeErr != nil {
		t.Fatalf("socket buffers: %v %v", readErr, writeErr)
	}
	for _, size := range sizes {
		if size <= 0 || size >= snapshotTestSize {
			t.Fatalf("body does not exceed socket buffer %d", size)
		}
	}
	t.Logf("socket %s -> %s: receive=%d send=%d body=%d", conn.LocalAddr(), conn.RemoteAddr(), sizes[0], sizes[1], snapshotTestSize)
}

type snapshotGateReader struct {
	data    *bytes.Reader
	gate    <-chan struct{}
	blocked chan struct{}
	once    sync.Once
	sent    int
	total   atomic.Int64
}

func (r *snapshotGateReader) Read(p []byte) (int, error) {
	if r.sent >= 64<<10 {
		r.once.Do(func() { close(r.blocked); <-r.gate })
	}
	n, err := r.data.Read(p)
	r.sent += n
	r.total.Add(int64(n))
	return n, err
}

func TestSnapshotTCPCompleteRepliesAndPool(t *testing.T) {
	defer leaktest.CheckTimeout(t, 2*time.Second)()
	for _, term := range []int{2, 3} {
		t.Run(string(rune('0'+term)), func(t *testing.T) {
			client, server, accepted := snapshotTCPPair(t, time.Second, false)
			handled := make(chan error, 1)
			bytesRead := make(chan int64, 1)
			go func() {
				rpc := <-server.Consumer()
				snapshotRespond(rpc, &contract.AppendEntriesReply{Term: 2, Success: true}, nil)
				rpc = <-server.Consumer()
				n, err := io.Copy(io.Discard, rpc.Reader)
				bytesRead <- n
				snapshotRespond(rpc, &contract.InstallSnapshotResponse{Term: term, Success: term == 2}, err)
				rpc = <-server.Consumer()
				snapshotRespond(rpc, &contract.AppendEntriesReply{Term: 2, Success: true}, nil)
				handled <- nil
			}()
			if _, err := client.AppendEntries(1, contract.AppendEntriesArgs{Term: 2}); err != nil {
				t.Fatal(err)
			}
			serverConn := snapshotWait(t, accepted)
			target := server.LocalAddr()
			pooled := client.getPooledConn(target)
			if pooled == nil {
				t.Fatal("ordinary RPC did not create pooled connection")
			}
			snapshotBuffers(t, pooled.conn)
			snapshotBuffers(t, serverConn.Conn)
			client.returnConn(pooled)
			release := make(chan struct{})
			reader := &snapshotGateReader{data: bytes.NewReader(make([]byte, snapshotTestSize)), gate: release, blocked: make(chan struct{})}
			result := make(chan error, 1)
			go func() {
				reply, err := client.InstallSnapshot(1, contract.InstallSnapshotRequest{Term: 2, DataSize: snapshotTestSize}, reader)
				if err == nil && (reply.Term != term || reply.Success != (term == 2)) {
					err = errors.New("decoded wrong snapshot response")
				}
				result <- err
			}()
			snapshotWait(t, reader.blocked)
			select {
			case err := <-result:
				t.Fatalf("response before complete body: %v", err)
			default:
			}
			close(release)
			if err := snapshotWait(t, result); err != nil {
				t.Fatal(err)
			}
			if snapshotWait(t, bytesRead) != snapshotTestSize || reader.total.Load() != snapshotTestSize {
				t.Fatal("body count differs")
			}
			snapshotWait(t, serverConn.closed)
			if c := client.getPooledConn(target); c != nil {
				_ = c.Release()
				t.Fatal("snapshot connection returned to pool")
			}
			if _, err := client.AppendEntries(1, contract.AppendEntriesArgs{Term: 2}); err != nil {
				t.Fatal(err)
			}
			next := snapshotWait(t, accepted)
			if next == serverConn {
				t.Fatal("old connection reused")
			}
			snapshotWait(t, handled)
			serverConn.mu.Lock()
			defer serverConn.mu.Unlock()
			if len(serverConn.reads) != 1 || len(serverConn.writes) != 1 || !serverConn.reads[0].Equal(serverConn.writes[0]) {
				t.Fatalf("snapshot deadline changed: read=%v write=%v", serverConn.reads, serverConn.writes)
			}
		})
	}
}

func TestSnapshotTCPDeadlinePhases(t *testing.T) {
	for _, phase := range []string{"enqueue", "receive", "handler", "flush", "shutdown-receive", "shutdown-handler"} {
		t.Run(phase, func(t *testing.T) {
			client, server, accepted := snapshotTCPPair(t, 80*time.Millisecond, phase == "flush")
			done := make(chan error, 1)
			handlerDone := make(chan struct{})
			release := make(chan struct{})
			entered := make(chan struct{})
			if phase != "enqueue" {
				go func() {
					defer close(handlerDone)
					rpc := <-server.Consumer()
					close(entered)
					if phase == "receive" || phase == "shutdown-receive" {
						_, _ = io.Copy(io.Discard, rpc.Reader)
					} else {
						_, _ = io.Copy(io.Discard, rpc.Reader)
						if phase != "flush" {
							<-release
						}
						snapshotRespond(rpc, &contract.InstallSnapshotResponse{Term: 2, Success: true}, nil)
					}
				}()
			}
			var reader io.Reader = bytes.NewReader(make([]byte, 1024))
			var pipe *io.PipeWriter
			if phase == "receive" || phase == "shutdown-receive" {
				var r *io.PipeReader
				r, pipe = io.Pipe()
				reader = r
				t.Cleanup(func() { _ = r.Close(); _ = pipe.Close() })
			}
			go func() {
				_, err := client.InstallSnapshot(1, contract.InstallSnapshotRequest{Term: 2, DataSize: 1024}, reader)
				done <- err
			}()
			conn := snapshotWait(t, accepted)
			if phase != "enqueue" {
				snapshotWait(t, entered)
			}
			if phase == "shutdown-receive" || phase == "shutdown-handler" {
				server.Close()
			}
			snapshotWait(t, conn.closed)
			if pipe != nil {
				if err := pipe.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := snapshotWait(t, done); err == nil {
				t.Fatal("deadline/shutdown returned success")
			}
			if phase != "enqueue" {
				close(release)
				snapshotWait(t, handlerDone)
			}
			conn.mu.Lock()
			defer conn.mu.Unlock()
			if len(conn.reads) != 1 || len(conn.writes) != 1 || !conn.reads[0].Equal(conn.writes[0]) {
				t.Fatalf("not one absolute deadline: %v %v", conn.reads, conn.writes)
			}
		})
	}
}

func TestSnapshotTCPMalformedAndShort(t *testing.T) {
	for _, mode := range []string{"zero", "negative", "oversize", "wrong-type", "wrong-envelope", "short", "extra"} {
		t.Run(mode, func(t *testing.T) {
			_, server, accepted := snapshotTCPPair(t, 100*time.Millisecond, false)
			conn, err := net.Dial("tcp", string(server.LocalAddr()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			size := int64(1024)
			switch mode {
			case "zero":
				size = 0
			case "negative":
				size = -1
			case "oversize":
				size = maxSnapshotDataSize + 1
			}
			req := tcpRPCRequest{Type: _rpcInstallSnapshot, Args: contract.InstallSnapshotRequest{Term: 2, DataSize: size}}
			if mode == "wrong-type" {
				req.Args = contract.RequestVoteArgs{Term: 2}
			}
			if mode == "wrong-envelope" {
				req.Type = _rpcRequestVote
			}
			consumed := make(chan int64, 1)
			if mode == "short" || mode == "extra" {
				go func() {
					rpc := <-server.Consumer()
					n, err := io.Copy(io.Discard, rpc.Reader)
					consumed <- n
					snapshotRespond(rpc, &contract.InstallSnapshotResponse{Term: 2, Success: err == nil && n == size}, err)
				}()
			}
			w := bufio.NewWriter(conn)
			enc := gob.NewEncoder(w)
			if err := enc.Encode(req); err != nil {
				t.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
			if mode == "short" {
				if _, err := conn.Write(make([]byte, 100)); err != nil {
					t.Fatal(err)
				}
				if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "extra" {
				_, _ = conn.Write(make([]byte, 2048))
			}
			dec := gob.NewDecoder(conn)
			var message string
			var reply contract.InstallSnapshotResponse
			err = dec.Decode(&message)
			if err == nil {
				err = dec.Decode(&reply)
			}
			if mode != "extra" && err == nil && message == "" && reply.Success {
				t.Fatal("malformed request succeeded")
			}
			if mode == "short" || mode == "extra" {
				n := snapshotWait(t, consumed)
				if mode == "short" && n != 100 || mode == "extra" && n != 1024 {
					t.Fatalf("consumed=%d", n)
				}
			} else {
				select {
				case <-server.Consumer():
					t.Fatal("invalid envelope/size delivered to CM")
				default:
				}
			}
			snapshotWait(t, snapshotWait(t, accepted).closed)
		})
	}
}

func TestSnapshotTCPTimeoutArithmetic(t *testing.T) {
	for _, size := range []int64{0, -1, maxSnapshotDataSize + 1} {
		if _, err := snapshotTimeout(time.Second, size); err == nil {
			t.Fatal("invalid size accepted")
		}
	}
	if _, err := snapshotTimeout(time.Duration(math.MaxInt64), snapshotTestSize); err == nil {
		t.Fatal("overflow accepted")
	}
	if got, err := snapshotTimeout(time.Second, snapshotTestSize); err != nil || got != 32*time.Second {
		t.Fatalf("window=%v err=%v", got, err)
	}
}

func snapshotRespond(rpc contract.RPC, reply any, err error) {
	rpc.RespChan <- contract.RPCResponse{Reply: reply, Error: err}
}

func TestSnapshotTCPDeadlineSetupFailure(t *testing.T) {
	for _, operation := range []string{"read", "write"} {
		t.Run(operation, func(t *testing.T) {
			client, server, accepted := snapshotTCPPair(t, time.Second, false, operation)
			_, err := client.InstallSnapshot(1, contract.InstallSnapshotRequest{Term: 2, DataSize: 1}, bytes.NewReader([]byte{1}))
			if err == nil {
				t.Fatal("failed deadline setup returned success")
			}
			select {
			case <-server.Consumer():
				t.Fatal("request dispatched without bounded I/O")
			default:
			}
			snapshotWait(t, snapshotWait(t, accepted).closed)
		})
	}
}
