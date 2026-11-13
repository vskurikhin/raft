package config

import (
	"os"
	"testing"
)

func TestMaintenanceFlag(t *testing.T) {
	original := os.Args
	t.Cleanup(func() { os.Args = original })
	for _, enabled := range []bool{false, true} {
		os.Args = []string{"raft", "-number=0", "-data-dir=/tmp/maintenance-test"}
		if enabled {
			os.Args = append(os.Args, "-maintenance-stdin")
		}
		if got := ParseFlags(); got.MaintenanceStdin != enabled || got.UpgradeStorage {
			t.Fatalf("unexpected mode: %+v", got)
		}
	}
}
