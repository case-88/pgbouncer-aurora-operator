// Atomic local config, userlist, and generation-marker I/O.
package agent

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// WriteMarker records the generation the init container rendered so the
// sidecar can seed its applied generation and skip a redundant startup
// RELOAD. It is the durable trace of what config is already on disk.
func WriteMarker(path string, generation int64) error {
	return writeFileAtomic(path, strconv.FormatInt(generation, 10))
}

// ReadMarker reads the generation the init container recorded. A missing or
// empty marker reads as 0 (nothing applied yet), not an error: a Pod whose
// init wrote no config simply starts from zero.
func ReadMarker(path string) (int64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return 0, nil
	}
	return strconv.ParseInt(text, 10, 64)
}

// WriteConfigFile persists the rendered ini where PgBouncer reads it, for the
// sidecar Applier. It is a local file write, deliberately outside the admin
// deadline (see Applier.Apply).
func WriteConfigFile(path string) func(string) (bool, error) {
	return func(ini string) (bool, error) {
		return writeFileAtomicIfChanged(path, ini)
	}
}

// writeFileAtomicIfChanged avoids a filesystem write and lets the reload path
// skip its admin command when both rendered files already match. A wrong mode
// still counts as a change because PgBouncer must be able to read the file.
func writeFileAtomicIfChanged(path, content string) (bool, error) {
	data, err := os.ReadFile(path)
	if err == nil && string(data) == content {
		info, statErr := os.Stat(path)
		if statErr != nil {
			return false, statErr
		}
		if info.Mode().Perm() == 0o644 {
			return false, nil
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := writeFileAtomic(path, content); err != nil {
		return false, err
	}
	return true, nil
}

// writeFileAtomic publishes a complete 0644 file through a same-directory
// rename. PgBouncer never observes a partial config or userlist during RELOAD.
func writeFileAtomic(path, content string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
