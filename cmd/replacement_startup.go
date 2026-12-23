package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// replacementMarker хранит в формате JSON версию отметки, состояние
// замены, контрольную сумму манифеста и идентификатор нового узла.
// Состояние определяет, требуется ли первый запуск в режиме обслуживания.
//
//nolint:tagliatelle // Отметка сохраняет точные имена полей Go.
type replacementMarker struct {
	Version        int    `json:"Version"`
	State          string `json:"State"`
	ManifestSHA256 string `json:"ManifestSHA256"`
	ID             int    `json:"ID"`
}

func marshalReplacementMarker(marker replacementMarker) ([]byte, error) { return json.Marshal(marker) }

func checkReplacementStartup(v *config.Values) error {
	return checkReplacementStartupUsing(v, replacementOps())
}

func checkReplacementStartupUsing(v *config.Values, ops replacementFileOps) error {
	dir := v.DataDir
	if dir == "" {
		dir = filepath.Join("data", fmt.Sprintf("node-%d", v.Number))
	}
	path := filepath.Join(dir, replacementMarkerName)
	raw, err := readReplacementFile(path)
	if os.IsNotExist(err) && v.Replacement.Manifest == "" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("replacement marker: %w", err)
	}
	if _, err := canonicalReplacementDirectory(dir); err != nil {
		return err
	}
	var marker replacementMarker
	if err := decodeReplacementJSON(raw, &marker); err != nil {
		return err
	}
	if marker.Version != 1 || marker.ID != v.Number || len(marker.ManifestSHA256) != 64 ||
		(marker.State != replacementPrepared && marker.State != replacementActivated) {
		return errors.New("invalid replacement marker or server identity")
	}
	if marker.State == replacementActivated {
		if v.Replacement.Manifest != "" {
			return errors.New("replacement is activated; restart without replacement-manifest")
		}
		// Сначала закрепляется отметка, затем обычный v4 startup вправе
		// нормализовать короткий незавершённый хвост журнала.
		if err := syncReplacementMarker(path, &ops); err != nil {
			return err
		}
		if _, _, err := store.NewFileStorage(dir).LoadState(); err != nil {
			return err
		}
		_, err := store.InspectRecoverySource(dir)
		return err
	}
	if v.Replacement.Manifest == "" || !v.MaintenanceStdin || v.Replacement.ID != v.Number || v.PprofAddress != "" {
		return errors.New("prepared replacement requires authorized maintenance first start")
	}
	e, err := readReplacementEvidence(v.Replacement.Manifest, v.Replacement.Inventory)
	if err != nil {
		return err
	}
	member, _ := e.member(v.Number)
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if e.manifest.ReplacementID != v.Number || e.hash != marker.ManifestSHA256 || member.Directory != abs ||
		v.RPCAddress == nil || member.RPCAddress != v.RPCAddress.String() {
		return errors.New("replacement startup identity, address or manifest mismatch")
	}
	set, err := store.InspectRecoverySource(dir)
	if err != nil {
		return err
	}
	if err := e.validateSet(&set); err != nil {
		return err
	}
	marker.State = replacementActivated
	return activateReplacement(dir, marker, &ops)
}

func syncReplacementMarker(path string, ops *replacementFileOps) error {
	f, err := ops.open(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := ops.syncDir(filepath.Dir(path)); err != nil {
		return err
	}
	return ops.syncDir(filepath.Dir(filepath.Dir(path)))
}

func activateReplacement(dir string, marker replacementMarker, ops *replacementFileOps) error {
	// Отдельное временное имя оставляет старую полную отметку до rename.
	temp, err := ops.mkdirTemp(dir, ".activation-")
	if err != nil {
		return err
	}
	raw, err := marshalReplacementMarker(marker)
	if err != nil {
		return err
	}
	path := filepath.Join(temp, replacementMarkerName)
	if err := writeReplacementFile(path, raw, ops); err != nil {
		return err
	}
	if err := ops.syncDir(temp); err != nil {
		return err
	}
	if err := ops.rename(path, filepath.Join(dir, replacementMarkerName)); err != nil {
		return err
	}
	if err := ops.syncDir(dir); err != nil {
		return err
	}
	return ops.syncDir(filepath.Dir(dir))
}
