package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReplacementCLIRejectsBeforeServing(t *testing.T) {
	binary := buildAtomicNode(t)
	for _, mode := range []string{"wrong-id", "no-manifest", "changed-manifest", "changed-copy", "empty", "activated-id", "no-inventory", "pprof"} {
		t.Run(mode, func(t *testing.T) {
			f := newReplacementFixture(t)
			if err := prepareReplacement(&f.flags); err != nil {
				t.Fatal(err)
			}
			httpAddr, rpcAddr := freeTCPAddr(t), f.values.RPCAddress.String()
			args := []string{"-maintenance-stdin", "-number=3", "-data-dir=" + f.flags.Destination, "-replacement-manifest=" + f.flags.Prepare, "-replacement-inventory=" + f.flags.Inventory, "-replacement-id=3", "-rpc-addr=" + rpcAddr, "-http-addr=" + httpAddr, "-trace-log-level=0"}
			reason := "replacement"
			switch mode {
			case "wrong-id":
				args = append(args, "-number=2", "-replacement-id=2")
			case "no-manifest":
				args = []string{"-number=3", "-data-dir=" + f.flags.Destination, "-rpc-addr=" + rpcAddr, "-http-addr=" + httpAddr, "-trace-log-level=0"}
			case "changed-manifest":
				f.manifest.SourceID = 1
				replacementJSON(t, f.flags.Prepare, &f.manifest)
				reason = "manifest SHA-256"
			case "changed-copy":
				path := filepath.Join(f.flags.Destination, "log.dat")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				raw[len(raw)-1] ^= 0xff
				if err := os.WriteFile(path, raw, 0o600); err != nil {
					t.Fatal(err)
				}
				reason = "log corruption"
			case "empty":
				if err := os.Remove(filepath.Join(f.flags.Destination, "log.dat")); err != nil {
					t.Fatal(err)
				}
				reason = "complete v4 log"
			case "activated-id":
				// Активация здесь проверяет только файлы, транспорт ещё не создаётся.
				if err := checkReplacementStartup(&f.values); err != nil {
					t.Fatal(err)
				}
				args = []string{"-maintenance-stdin", "-number=2", "-data-dir=" + f.flags.Destination, "-rpc-addr=" + rpcAddr, "-http-addr=" + httpAddr, "-trace-log-level=0"}
			case "no-inventory":
				args = append(args, "-replacement-inventory=")
			case "pprof":
				args = append(args, "-pprof-addr="+freeTCPAddr(t))
				reason = "maintenance-stdin"
			}
			before := replacementFiles(t, f.flags.Destination)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			proc := exec.CommandContext(ctx, binary, args...)
			output, err := proc.CombinedOutput()
			if err == nil || ctx.Err() != nil || !strings.Contains(string(output), reason) {
				t.Fatalf("mode %s rc=%v output=%s", mode, err, output)
			}
			t.Logf("rejected %s: rc=%v reason=%s", mode, err, output)
			assertNoListener(t, rpcAddr)
			assertNoListener(t, httpAddr)
			if !reflect.DeepEqual(before, replacementFiles(t, f.flags.Destination)) {
				t.Fatal("rejected startup changed data")
			}
			f.unchanged(t)
		})
	}
}
