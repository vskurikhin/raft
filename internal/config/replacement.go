package config

import (
	"errors"
	"flag"
	"log"
)

// ReplacementFlags задаёт параметры подготовки узла замены (Prepare)
// и его первого запуска в режиме обслуживания (Manifest).
type ReplacementFlags struct {
	Prepare     string
	Manifest    string
	Source      string
	Destination string
	Inventory   string
	ID          int
}

func addReplacementFlags(fs *flag.FlagSet) *ReplacementFlags {
	r := &ReplacementFlags{}
	fs.StringVar(&r.Prepare, "prepare-replacement", "", "Prepare an offline replacement from a sealed manifest and exit")
	fs.StringVar(&r.Manifest, "replacement-manifest", "", "Authorize the first maintenance start of a prepared replacement")
	fs.StringVar(&r.Source, "replacement-source", "", "Stopped source directory")
	fs.StringVar(&r.Destination, "replacement-destination", "", "New, nonexistent replacement directory")
	fs.StringVar(&r.Inventory, "replacement-inventory", "", "Independent operator inventory with the trusted manifest SHA-256")
	fs.IntVar(&r.ID, "replacement-id", -1, "New, never previously used server ID")
	return r
}

func (r *ReplacementFlags) validate(maintenance, upgrade bool, number int, dir, pprof string) error {
	if maintenance && (upgrade || number < 0 || pprof != "") {
		return errors.New("maintenance-stdin requires a valid server ID and forbids upgrade-storage and pprof")
	}

	if r.Prepare != "" {
		if r.Manifest != "" || maintenance || upgrade || pprof != "" || r.ID < 0 ||
			r.Source == "" || r.Destination == "" || r.Inventory == "" {
			return errors.New("prepare-replacement requires source, destination, inventory and replacement-id; " +
				"serving and upgrade modes are forbidden")
		}
		return nil
	}
	if r.Manifest != "" {
		if !maintenance || upgrade || pprof != "" || number < 0 || dir == "" || r.Inventory == "" || r.ID != number {
			return errors.New("replacement-manifest requires maintenance-stdin, data-dir, inventory and matching number/replacement-id")
		}
	} else if r.Inventory != "" || r.ID != -1 {
		return errors.New("replacement options require prepare-replacement or replacement-manifest")
	}
	if r.Source != "" || r.Destination != "" {
		return errors.New("replacement-source and replacement-destination are only valid for preparation")
	}
	return nil
}

func (r *ReplacementFlags) check(maintenance, upgrade bool, number int, dir, pprof string) {
	if err := r.validate(maintenance, upgrade, number, dir, pprof); err != nil {
		log.Fatal(err)
	}
}
