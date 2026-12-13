// §5.5 · 공통과 역할 override 의 병합

package pgbouncer

import (
	"errors"
	"fmt"
)

// ValidateOverride 는 역할 override 가 공통 전용 key 를 건드렸는지 본다.
// 이 다섯은 [pgbouncer] 영역 key 라 Settings 만 본다. 위반 전부를 errors.Join 으로 돌려준다.
func ValidateOverride(override Config) error {
	var errs []error
	for _, key := range commonOnlyKeys {
		if _, ok := override.Settings[key]; ok {
			errs = append(errs, fmt.Errorf("역할 override 는 공통 전용 key %q 를 바꿀 수 없다", key))
		}
	}
	return errors.Join(errs...)
}

// commonOnlyKeys 는 세 곳이 함께 봐야 해서 역할 override 에 나오면 안 되는 key 다.
var commonOnlyKeys = []string{
	"listen_addr",
	"listen_port",
	"unix_socket_dir",
	"unix_socket_mode",
	"auth_file",
}

// Merge 는 공통 설정 위에 역할 override 를 얹는다.
// [pgbouncer] 는 key 단위, [databases]·[users] 는 항목 단위로 override 가 이긴다.
// 입력은 바꾸지 않는다.
func Merge(common, override Config) Config {
	return Config{
		Settings:  mergeSection(common.Settings, override.Settings),
		Databases: mergeEntries(common.Databases, override.Databases),
		Users:     mergeEntries(common.Users, override.Users),
	}
}

// mergeSection 은 key 단위로 덮는다. 새 map 을 만들어 돌려준다.
func mergeSection(base, over Section) Section {
	if base == nil && over == nil {
		return nil
	}
	out := make(Section, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// mergeEntries 는 항목 단위로 덮는다. 같은 이름의 항목은 통째로 교체된다.
func mergeEntries(base, over map[string]Section) map[string]Section {
	if base == nil && over == nil {
		return nil
	}
	out := make(map[string]Section, len(base)+len(over))
	for name, s := range base {
		out[name] = cloneSection(s) // 사본
	}
	for name, s := range over {
		out[name] = cloneSection(s) // 통째로 교체
	}
	return out
}
