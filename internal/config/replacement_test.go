package config

import (
	"flag"
	"testing"
)

func TestReplacementFlags(t *testing.T) {
	fs := flag.NewFlagSet("replacement", flag.ContinueOnError)
	r := addReplacementFlags(fs)
	if err := fs.Parse([]string{"-prepare-replacement=manifest", "-replacement-source=source", "-replacement-destination=dest", "-replacement-id=3", "-replacement-inventory=inventory"}); err != nil {
		t.Fatal(err)
	}
	if err := r.validate(false, false, -1, "", ""); err != nil {
		t.Fatal(err)
	}
	first := ReplacementFlags{Manifest: "manifest", Inventory: "inventory", ID: 3}
	if err := first.validate(true, false, 3, "destination", ""); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"id", "http", "upgrade", "pprof", "inventory", "directory", "mixed", "orphan"} {
		t.Run(mode, func(t *testing.T) {
			r := first
			maintenance, upgrade, number, dir, pprof := true, false, 3, "destination", ""
			switch mode {
			case "id":
				number = 2
			case "http":
				maintenance = false
			case "upgrade":
				upgrade = true
			case "pprof":
				pprof = ":1234"
			case "inventory":
				r.Inventory = ""
			case "directory":
				dir = ""
			case "mixed":
				r.Prepare = "other"
			case "orphan":
				r.Manifest = ""
			}
			if err := r.validate(maintenance, upgrade, number, dir, pprof); err == nil {
				t.Fatal("invalid replacement flags accepted")
			}
		})
	}
}
