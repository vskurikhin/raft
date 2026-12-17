package kvservice

import (
	"os"
	"testing"
)

// TestMain отключает трассировку KVService вызовом SetTrace
// с нулевым уровнем и запускает тесты.
func TestMain(m *testing.M) {
	if err := SetTrace(TraceConfig{}); err != nil {
		_, _ = os.Stderr.WriteString("kvservice: trace configuration failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	os.Exit(m.Run())
}
