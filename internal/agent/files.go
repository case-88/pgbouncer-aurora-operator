// §5.14 · 파일 교체와 render marker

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

// Marker 는 init container 가 남긴 렌더 세대와, PgBouncer 가 그 파일로 기동할 socket 좌표다. Ack 가 아니다.
// 없거나 비었거나 깨졌으면 zero 값으로 읽는다.
type Marker struct {
	ContractVersion   int32  `json:"contractVersion"`
	DesiredGeneration int64  `json:"desiredGeneration"`
	SocketDir         string `json:"socketDir"`
	ListenPort        int    `json:"listenPort"`
}

// Paths 는 Agent 가 읽고 쓰는 고정 경로다. flag 가 아니라 Pod 계약이다.
type Paths struct {
	INI              string // /etc/pgbouncer/pgbouncer.ini
	Userlist         string // /etc/pgbouncer/userlist.txt
	Marker           string // /etc/pgbouncer/render-marker.json
	ManagerSecretDir string // /etc/pgbouncer-secrets/manager
	UserSecretDir    string // /etc/pgbouncer-secrets/user   ← 없을 수 있다
}

// DefaultPaths 는 contract 상수를 그대로 옮긴다. 테스트만 다른 값을 넣는다.
func DefaultPaths() Paths {
	return Paths{
		INI:              contract.FileINI,
		Userlist:         contract.FileUserlist,
		Marker:           contract.FileMarker,
		ManagerSecretDir: contract.ManagerSecretDir,
		UserSecretDir:    contract.UserSecretDir,
	}
}

const fileMode = 0o644

// WriteAtomic 은 파일 바이트와 mode 가 모두 같으면 쓰지 않고, 다르면 같은 디렉터리의 임시 파일을
// 거쳐 통째로 바꾼다. 반쯤 쓰인 파일이 최종 경로에 보이는 순간은 없다.
func WriteAtomic(path string, data []byte) (changed bool, err error) {
	if st, statErr := os.Stat(path); statErr == nil && st.Mode().Perm() == fileMode {
		if cur, readErr := os.ReadFile(path); readErr == nil && bytes.Equal(cur, data) {
			return false, nil
		}
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	// rename 이 성공했으면 이미 없다. 실패했으면 여기서 치운다.
	defer os.Remove(tmpName)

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
	// chmod 는 rename 전이다. rename 뒤에 하면 그 사이에 PgBouncer 가 0600 파일을 읽는다.
	if err := os.Chmod(tmpName, fileMode); err != nil {
		return false, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return false, err
	}
	return true, nil
}

// ReadMarker 는 marker 를 읽는다. 파일이 없거나 비면 zero 값과 nil, 깨졌으면 zero 값과 오류다.
func ReadMarker(path string) (Marker, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Marker{}, nil
	}
	if err != nil {
		return Marker{}, err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return Marker{}, nil
	}
	var m Marker
	if err := json.Unmarshal(data, &m); err != nil {
		return Marker{}, fmt.Errorf("render marker: %w", err)
	}
	return m, nil
}

// WriteMarker 는 marker 도 같은 원자적 교체로 쓴다.
func WriteMarker(path string, m Marker) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = WriteAtomic(path, data)
	return err
}
