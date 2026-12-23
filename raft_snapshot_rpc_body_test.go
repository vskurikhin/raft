package raft

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type snapshotBodyProbe struct {
	reader     io.Reader
	beforeRead func()
	reads      int
}

func (p *snapshotBodyProbe) Read(b []byte) (int, error) {
	p.reads++
	if p.beforeRead != nil {
		p.beforeRead()
	}
	return p.reader.Read(b)
}

func TestSnapshotRPCBodyFinalization(t *testing.T) {
	for _, mode := range []string{"covered", "old-term", "term-during-drain", "short", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			cm, _ := newInstallSnapshotCM()
			data := "snapshot"
			raw := strings.NewReader(data + "NEXT")
			if mode == "short" {
				raw = strings.NewReader(data[:3])
			}
			probe := &snapshotBodyProbe{reader: raw, beforeRead: func() {
				if !cm.mu.TryLock() {
					t.Fatal("network read under cm.mu")
				}
				defer cm.mu.Unlock()
				if mode == "term-during-drain" && cm.cmState.currentTerm == 2 {
					cm.cmState.currentTerm = 3
					cm.cmState.votedFor = -1
					cm.persistToStorageLocked(persistSourceTest)
				}
			}}
			req := installSnapshotRequest(99, 10, 2, []byte(data))
			if mode == "old-term" {
				req.Term = 1
			}
			if mode == "shutdown" {
				cm.Stop()
			}
			responses := make(chan RPCResponse, 1)
			cm.handleInstallSnapshot(RPC{Reader: probe, RespChan: responses}, req)
			rpc := <-responses
			reply := rpc.Reply.(*InstallSnapshotResponse)
			if reply.Success != (mode == "covered") {
				t.Fatalf("reply=%+v error=%v", reply, rpc.Error)
			}
			switch mode {
			case "short":
				if rpc.Error == nil {
					t.Fatal("short body accepted")
				}
			case "shutdown":
				if !errors.Is(rpc.Error, contract.ErrRaftShutdown) || probe.reads != 0 {
					t.Fatalf("shutdown error=%v reads=%d", rpc.Error, probe.reads)
				}
			default:
				if rpc.Error != nil || raw.Len() != len("NEXT") {
					t.Fatalf("error=%v remaining=%d", rpc.Error, raw.Len())
				}
				wantTerm := 2
				if mode == "term-during-drain" {
					wantTerm = 3
				}
				if reply.Term != wantTerm {
					t.Fatalf("response term=%d", reply.Term)
				}
			}
		})
	}
}
