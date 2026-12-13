// §5.14 · internal/agent · 파일 쓰기와 렌더 marker
//
// 파일 멱등성: 바이트와 mode 가 같으면 쓰지 않는다. 바뀌면 같은 디렉터리의 임시 파일 → mode 0644 → rename.
// marker 는 init container 가 남기는 (contractVersion, desiredGeneration) 이다. Ack 가 아니다.
package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

const fileMode os.FileMode = 0o644

// WriteAtomic 은 내용·mode 가 같으면 false 를, 썼으면 true 를 돌려준다.
func WriteAtomic(path string, data []byte) (bool, error) {
	if cur, err := os.ReadFile(path); err == nil && bytes.Equal(cur, data) {
		if st, err := os.Stat(path); err == nil && st.Mode().Perm() == fileMode {
			return false, nil
		}
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // rename 뒤에는 없어서 무해하다
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}
	if err := os.Chmod(tmpName, fileMode); err != nil {
		return false, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return false, err
	}
	return true, nil
}

// Marker 는 렌더 세대다.
type Marker struct {
	ContractVersion   int32 `json:"contractVersion"`
	DesiredGeneration int64 `json:"desiredGeneration"`
}

// ReadMarker 는 marker 파일이다. 없거나 비면 (0, 0) 이다. 깨진 marker 도 (0, 0) 으로 읽고 error 를 함께 돌려준다.
func ReadMarker(path string) (Marker, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(bytes.TrimSpace(b)) == 0) {
		return Marker{}, nil
	}
	if err != nil {
		return Marker{}, err
	}
	var m Marker
	if err := json.Unmarshal(b, &m); err != nil {
		return Marker{}, fmt.Errorf("marker: %w", err)
	}
	return m, nil
}

// WriteMarker 는 marker 를 원자적으로 쓴다.
func WriteMarker(path string, m Marker) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = WriteAtomic(path, b)
	return err
}

// Paths 는 Agent 가 읽고 쓰는 고정 경로다. flag 가 아니라 Pod 계약(D-25)이다.
type Paths struct {
	INI, Userlist, Marker string
	ManagerSecretDir      string
	UserSecretDir         string
}

// DefaultPaths 는 contract 의 상수다.
func DefaultPaths() Paths {
	return Paths{INI: contract.FileINI, Userlist: contract.FileUserlist, Marker: contract.FileMarker, ManagerSecretDir: contract.ManagerSecretDir, UserSecretDir: contract.UserSecretDir}
}

// writeFiles 는 두 파일을 쓰고 하나라도 바뀌었는지 돌려준다.
func writeFiles(p Paths, f Files) (changed bool, err error) {
	c1, err := WriteAtomic(p.INI, f.INI)
	if err != nil {
		return false, fmt.Errorf("pgbouncer.ini: %w", err)
	}
	c2, err := WriteAtomic(p.Userlist, f.Userlist)
	if err != nil {
		return false, fmt.Errorf("userlist.txt: %w", err)
	}
	return c1 || c2, nil
}
