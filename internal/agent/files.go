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
	return writeAtomic(path, data, fileMode)
}

// writeAtomic 은 WriteAtomic 의 몸통이다. 파일의 mode 를 호출자가 정한다.
func writeAtomic(path string, data []byte, mode os.FileMode) (changed bool, err error) {
	if sameFile(path, data, mode) {
		return false, nil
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
	if err := os.Chmod(tmpName, mode); err != nil {
		return false, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return false, err
	}
	return true, nil
}

// sameFile 은 path 의 바이트와 mode 가 writeAtomic 이 쓸 것과 모두 같은지다. 읽지 못하면 다르다고 본다.
func sameFile(path string, data []byte, mode os.FileMode) bool {
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != mode {
		return false
	}
	cur, err := os.ReadFile(path)
	return err == nil && bytes.Equal(cur, data)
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

// secretMounts 는 Secret volume 의 `..data` symlink 가 가리키는 곳을 기억한다. kubelet 은 Secret 을 갱신할 때 새
// timestamp 디렉터리에 파일을 다 쓴 뒤 이 symlink 하나를 바꾼다. 가리키는 곳이 바뀌었으면 Secret 이 바뀐 것이다.
// symlink 가 없거나 읽지 못하면(mount 가 없는 user Secret 등) 빈 문자열로 보고, 바뀜만 견준다.
type secretMounts struct {
	dirs, last []string
}

func newSecretMounts(dirs ...string) *secretMounts {
	m := &secretMounts{dirs: dirs, last: make([]string, len(dirs))}
	m.changed()
	return m
}

// changed 는 지난 호출 뒤 어느 mount 의 `..data` 가 바뀌었는지다.
func (m *secretMounts) changed() bool {
	diff := false
	for i, dir := range m.dirs {
		target, _ := os.Readlink(filepath.Join(dir, "..data"))
		if target != m.last[i] {
			m.last[i], diff = target, true
		}
	}
	return diff
}
