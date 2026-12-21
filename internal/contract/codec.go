// §5.6 · Encode·Decode. 정확 일치로 읽고, 같은 검증을 양방향에 쓴다

package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
)

var desiredKeys = []string{
	"contractVersion",
	"desiredGeneration",
	"role",
	"group",
	"backendHosts",
	"backendPort",
	"applyMode",
	"skipReloadAfterGeneration",
	"settings",
	"databases",
	"users",
}

// Encode 는 Desired 를 정규 바이트로 만든다. nil map 은 {}, nil backendHosts 는 [] 로 만들고 입력 map 은 복사한다.
func Encode(d Desired) ([]byte, error) {
	if err := validateDesired(d); err != nil {
		return nil, err
	}
	if d.BackendHosts == nil {
		d.BackendHosts = []string{}
	}
	d.Settings = copyMap(d.Settings)
	d.Databases = copyNested(d.Databases)
	d.Users = copyNested(d.Users)
	return json.Marshal(d)
}

// Decode 는 정확 일치로 읽는다. 다른 버전은 errors.Is(err, ErrVersion) 으로 구분한다.
func Decode(data []byte) (Desired, error) {
	root, sawNull, err := decodeStrict(data)
	if err != nil {
		return Desired{}, err
	}

	version, err := readVersion(root)
	if err != nil {
		return Desired{}, err
	}
	if version != Version {
		return Desired{}, fmt.Errorf("%w: got %d", ErrVersion, version)
	}
	if sawNull {
		return Desired{}, errors.New("payload 에 null 이 있다")
	}
	if err := checkKeys(root, desiredKeys, nil); err != nil {
		return Desired{}, err
	}

	var d Desired
	if err := unmarshalExact(data, &d); err != nil {
		return Desired{}, err
	}
	if err := validateDesired(d); err != nil {
		return Desired{}, err
	}
	return d, nil
}

// EncodeAck 는 Ack 를 annotation 값으로 만든다.
func EncodeAck(a Ack) (string, error) {
	if err := validateAck(a); err != nil {
		return "", err
	}
	b, err := json.Marshal(a)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeAck 는 annotation 값을 읽는다. 다른 버전은 ErrVersion 으로 구분한다.
func DecodeAck(raw string) (Ack, error) {
	data := []byte(raw)
	root, sawNull, err := decodeStrict(data)
	if err != nil {
		return Ack{}, err
	}

	version, err := readVersion(root)
	if err != nil {
		return Ack{}, err
	}
	if version != Version {
		return Ack{}, fmt.Errorf("%w: got %d", ErrVersion, version)
	}
	if sawNull {
		return Ack{}, errors.New("payload 에 null 이 있다")
	}
	// selfResumed 만 선택 field 다. 생략하면 false 다.
	if err := checkKeys(root, []string{"contractVersion", "appliedGeneration"}, []string{"selfResumed"}); err != nil {
		return Ack{}, err
	}

	var a Ack
	if err := unmarshalExact(data, &a); err != nil {
		return Ack{}, err
	}
	if err := validateAck(a); err != nil {
		return Ack{}, err
	}
	return a, nil
}

func validateDesired(d Desired) error {
	var errs []error
	if d.ContractVersion != Version {
		errs = append(errs, fmt.Errorf("%w: got %d", ErrVersion, d.ContractVersion))
	}
	if d.DesiredGeneration < 1 {
		errs = append(errs, fmt.Errorf("desiredGeneration 은 1 이상이어야 한다: %d", d.DesiredGeneration))
	}
	if !d.Role.valid() {
		errs = append(errs, fmt.Errorf("role 이 닫힌 값 밖이다: %q", d.Role))
	}
	if !d.ApplyMode.Valid() {
		errs = append(errs, fmt.Errorf("applyMode 가 닫힌 값 밖이다: %q", d.ApplyMode))
	}
	if d.BackendPort < 1 || d.BackendPort > 65535 {
		errs = append(errs, fmt.Errorf("backendPort 는 1~65535 여야 한다: %d", d.BackendPort))
	}
	if len(d.BackendHosts) == 0 && d.Role != RoleReader {
		errs = append(errs, errors.New("backendHosts 가 비었다. 빈 목록은 reader 그룹을 닫을 때만 쓴다"))
	}
	for _, host := range d.BackendHosts {
		if host == "" {
			errs = append(errs, errors.New("backendHosts 에 빈 항목이 있다"))
			break
		}
	}
	if d.SkipReloadAfterGeneration < 0 {
		errs = append(errs, fmt.Errorf("skipReloadAfterGeneration 은 0 이상이어야 한다: %d", d.SkipReloadAfterGeneration))
	}
	return errors.Join(errs...)
}

func validateAck(a Ack) error {
	var errs []error
	if a.ContractVersion != Version {
		errs = append(errs, fmt.Errorf("%w: got %d", ErrVersion, a.ContractVersion))
	}
	if a.AppliedGeneration < 1 {
		errs = append(errs, fmt.Errorf("appliedGeneration 은 1 이상이어야 한다: %d", a.AppliedGeneration))
	}
	return errors.Join(errs...)
}

// decodeStrict 는 객체 하나만 받고, 모든 객체의 key 중복을 거부한 뒤 root map 과 null 존재 여부를 돌려준다.
// null 을 여기서 거부하지 않는 이유는 버전 판정이 먼저이기 때문이다. 다른 Contract 의 payload 는
// null 이 있어도 ErrVersion 으로 분류되어야 한다.
func decodeStrict(data []byte) (map[string]json.RawMessage, bool, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	sawNull := false
	if err := checkTokens(dec, &sawNull); err != nil {
		return nil, false, err
	}
	// 문서 끝 검사. More() 는 배열·객체의 다음 요소를 보는 함수이지 문서 끝 검사가 아니다.
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, false, errors.New("JSON 값 뒤에 다른 값이 있다")
		}
		return nil, false, err
	}

	var root map[string]json.RawMessage
	if err := json.Unmarshal(data, &root); err != nil {
		return nil, false, err
	}
	if root == nil {
		return nil, false, errors.New("payload 는 객체여야 한다")
	}
	return root, sawNull, nil
}

// checkTokens 는 값 하나를 재귀적으로 읽으며 객체마다 key 중복을 거부하고 null 의 존재를 기록한다.
func checkTokens(dec *json.Decoder, sawNull *bool) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		*sawNull = true
		return nil
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		keys := make(map[string]bool)
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return fmt.Errorf("객체 key 가 문자열이 아니다: %v", keyToken)
			}
			if keys[key] {
				return fmt.Errorf("key 가 중복됐다: %q", key)
			}
			keys[key] = true
			if err := checkTokens(dec, sawNull); err != nil {
				return err
			}
		}
		_, err := dec.Token() // '}'
		return err
	case '[':
		for dec.More() {
			if err := checkTokens(dec, sawNull); err != nil {
				return err
			}
		}
		_, err := dec.Token() // ']'
		return err
	}
	return fmt.Errorf("예상하지 못한 delimiter %q", delim)
}

func readVersion(root map[string]json.RawMessage) (int32, error) {
	raw, ok := root["contractVersion"]
	if !ok {
		return 0, errors.New("contractVersion 이 없다")
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0, errors.New("contractVersion 이 null 이다")
	}
	var version int32
	if err := json.Unmarshal(raw, &version); err != nil {
		return 0, fmt.Errorf("contractVersion: %w", err)
	}
	return version, nil
}

func checkKeys(root map[string]json.RawMessage, required, optional []string) error {
	allowed := make(map[string]bool, len(required)+len(optional))
	var errs []error
	for _, key := range required {
		allowed[key] = true
		if _, ok := root[key]; !ok {
			errs = append(errs, fmt.Errorf("field %q 가 없다", key))
		}
	}
	for _, key := range optional {
		allowed[key] = true
	}
	for key := range root {
		if !allowed[key] {
			errs = append(errs, fmt.Errorf("모르는 field %q", key))
		}
	}
	return errors.Join(errs...)
}

func unmarshalExact(data []byte, out interface{}) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("JSON 값 뒤에 다른 값이 있다")
		}
		return err
	}
	return nil
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func copyNested(m map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(m))
	for name, sec := range m {
		out[name] = copyMap(sec)
	}
	return out
}

func itoa(n int32) string {
	return strconv.FormatInt(int64(n), 10)
}
