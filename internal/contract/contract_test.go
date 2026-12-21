// §5.6 · wire 형식의 왕복과 거부, Pod 계약 상수의 테스트

package contract

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func sampleDesired() Desired {
	return Desired{
		ContractVersion:   Version,
		DesiredGeneration: 9,
		Role:              RoleWriter,
		Group:             "writer",
		BackendHosts:      []string{"10.0.2.31"},
		BackendPort:       5432,
		ApplyMode:         ApplyPauseReloadResume,
		Settings: map[string]string{
			"pool_mode":        "transaction",
			"listen_addr":      "*",
			"listen_port":      "6432",
			"unix_socket_dir":  "/var/run/pgbouncer",
			"unix_socket_mode": "0777",
		},
		Databases: map[string]map[string]string{"app": {"dbname": "app"}},
		Users:     map[string]map[string]string{},
	}
}

func TestRoundTripIsByteStable(t *testing.T) {
	sample := sampleDesired()
	first, err := Encode(sample)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	for _, want := range []string{
		`"contractVersion":2`,
		`"desiredGeneration":9`,
		`"role":"writer"`,
		`"group":"writer"`,
		`"backendHosts":["10.0.2.31"]`,
		`"backendPort":5432`,
		`"applyMode":"pauseReloadResume"`,
		`"skipReloadAfterGeneration":0`,
		`"settings":{`,
		`"databases":{"app":{`,
		`"users":{}`,
	} {
		if !bytes.Contains(first, []byte(want)) {
			t.Errorf("wire 에 %q 가 없다:\n%s", want, first)
		}
	}

	decoded, err := Decode(first)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !reflect.DeepEqual(decoded, sample) {
		t.Errorf("Decode 결과가 입력과 다르다:\n got %+v\nwant %+v", decoded, sample)
	}
	second, err := Encode(decoded)
	if err != nil {
		t.Fatalf("재 Encode: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Errorf("Encode→Decode→Encode 가 같은 바이트가 아니다:\n%s\n%s", first, second)
	}
}

func TestEncodeIsDeterministic(t *testing.T) {
	want, err := Encode(sampleDesired())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		got, err := Encode(sampleDesired())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%d번째 인코딩이 다르다:\n%s\n%s", i, got, want)
		}
	}
}

func TestEncodeNormalizesNilMaps(t *testing.T) {
	d := sampleDesired()
	d.Settings = nil
	d.Databases = nil
	d.Users = nil
	got, err := Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"settings":{}`, `"databases":{}`, `"users":{}`} {
		if !bytes.Contains(got, []byte(want)) {
			t.Errorf("nil map 이 %s 로 나가지 않았다:\n%s", want, got)
		}
	}
	if bytes.Contains(got, []byte("null")) {
		t.Errorf("nil 이 null 로 나갔다:\n%s", got)
	}

	// 안쪽 nil 항목을 정규화하더라도 호출자의 map 은 그대로다.
	in := sampleDesired()
	in.Databases = map[string]map[string]string{"app": nil}
	if _, err := Encode(in); err != nil {
		t.Fatal(err)
	}
	if v, ok := in.Databases["app"]; !ok || v != nil {
		t.Errorf("Encode 가 입력 map 을 바꿨다: %#v", in.Databases)
	}
}

func TestDecodeIsExactMatch(t *testing.T) {
	base, err := Encode(sampleDesired())
	if err != nil {
		t.Fatal(err)
	}
	text := string(base)

	cases := []struct {
		name      string
		old, new  string
		wantErr   string
		wantIsErr bool
	}{
		{"다른 버전", `"contractVersion":2`, `"contractVersion":3`, "unsupported contract version", true},
		{"옛 버전", `"contractVersion":2`, `"contractVersion":1`, "unsupported contract version", true},
		{"모르는 field", `"contractVersion":2,`, `"contractVersion":2,"extra":1,`, "모르는 field", false},
		{"generation 0", `"desiredGeneration":9`, `"desiredGeneration":0`, "desiredGeneration", false},
		{"role 밖의 값", `"role":"writer"`, `"role":"primary"`, "role", false},
		{"applyMode 밖의 값", `"applyMode":"pauseReloadResume"`, `"applyMode":"bogus"`, "applyMode", false},
		{"port 0", `"backendPort":5432`, `"backendPort":0`, "backendPort", false},
		{"port 65536", `"backendPort":5432`, `"backendPort":65536`, "backendPort", false},
		{"빈 host", `"backendHosts":["10.0.2.31"]`, `"backendHosts":[""]`, "빈 항목", false},
		{"빈 host 목록", `"backendHosts":["10.0.2.31"]`, `"backendHosts":[]`, "backendHosts", false},
		{"음수 skipReload", `"skipReloadAfterGeneration":0`, `"skipReloadAfterGeneration":-1`, "skipReloadAfterGeneration", false},
		{"중복 key", `"group":"writer",`, `"group":"writer","group":"writer",`, "중복", false},
		{"null map", `"users":{}`, `"users":null`, "null", false},
		{"빠진 field", `"group":"writer",`, ``, "group", false},
		{"잘못된 종류", `"backendPort":5432`, `"backendPort":"5432"`, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			patched := mustPatch(t, text, tc.old, tc.new)
			_, err := Decode([]byte(patched))
			if err == nil {
				t.Fatalf("거부해야 하는 payload 가 통과했다: %s", patched)
			}
			if tc.wantIsErr && !errors.Is(err, ErrVersion) {
				t.Errorf("errors.Is(err, ErrVersion) = false: %v", err)
			}
			if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("오류 %q 에 %q 가 없다", err, tc.wantErr)
			}
		})
	}

	t.Run("port 65535", func(t *testing.T) {
		if _, err := Decode([]byte(mustPatch(t, text, `"backendPort":5432`, `"backendPort":65535`))); err != nil {
			t.Errorf("상한 65535 가 거부됐다: %v", err)
		}
	})

	t.Run("trailing data", func(t *testing.T) {
		if _, err := Decode([]byte(text + ` {}`)); err == nil {
			t.Error("뒤에 붙은 값이 통과했다")
		}
	})

	t.Run("깨진 JSON", func(t *testing.T) {
		if _, err := Decode([]byte(`{"contractVersion":2`)); err == nil {
			t.Error("깨진 JSON 이 통과했다")
		}
	})

	// 버전이 다르면 null·field 집합 검사보다 먼저 ErrVersion 이다. 새 Contract 의 payload 를
	// "깨진 payload" 가 아니라 "다른 Contract" 로 분류해야 cutover 판정이 갈리지 않는다.
	t.Run("다른 버전과 null", func(t *testing.T) {
		_, err := Decode([]byte(`{"contractVersion":3,"users":null}`))
		if !errors.Is(err, ErrVersion) {
			t.Errorf("errors.Is(err, ErrVersion) = false: %v", err)
		}
	})
}

func TestDecodeAck(t *testing.T) {
	a := Ack{ContractVersion: Version, AppliedGeneration: 4}
	raw, err := EncodeAck(a)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"contractVersion":2`, `"appliedGeneration":4`, `"selfResumed":false`} {
		if !strings.Contains(raw, want) {
			t.Errorf("Ack wire 에 %q 가 없다: %s", want, raw)
		}
	}
	got, err := DecodeAck(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, a) {
		t.Errorf("Ack 왕복이 다르다: %+v", got)
	}

	// selfResumed 는 선택 field 다
	optional := `{"contractVersion":2,"appliedGeneration":4}`
	got, err = DecodeAck(optional)
	if err != nil || got.SelfResumed {
		t.Errorf("selfResumed 생략 = %+v, err=%v", got, err)
	}
	if _, err := DecodeAck(`{"contractVersion":2,"appliedGeneration":4,"selfResumed":true}`); err != nil {
		t.Errorf("selfResumed=true: %v", err)
	}

	rejects := []struct {
		name      string
		raw       string
		wantIsErr bool
	}{
		{"appliedGeneration 0", `{"contractVersion":2,"appliedGeneration":0}`, false},
		{"다른 버전", `{"contractVersion":3,"appliedGeneration":4}`, true},
		{"옛 버전", `{"contractVersion":1,"appliedGeneration":4}`, true},
		{"상태 field", `{"contractVersion":2,"appliedGeneration":4,"ready":true}`, false},
		{"null", `{"contractVersion":2,"appliedGeneration":4,"selfResumed":null}`, false},
		{"trailing", `{"contractVersion":2,"appliedGeneration":4}{}`, false},
		{"다른 버전과 null", `{"contractVersion":3,"appliedGeneration":1,"selfResumed":null}`, true},
	}
	for _, tc := range rejects {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeAck(tc.raw)
			if err == nil {
				t.Fatalf("거부해야 하는 Ack 가 통과했다: %s", tc.raw)
			}
			if tc.wantIsErr && !errors.Is(err, ErrVersion) {
				t.Errorf("errors.Is(err, ErrVersion) = false: %v", err)
			}
		})
	}
}

func TestKeyAndPodConstants(t *testing.T) {
	if got := Key(1); got != "desired.v1.json" {
		t.Errorf("Key(1) = %q", got)
	}
	if got := Key(2); got != "desired.v2.json" {
		t.Errorf("Key(2) = %q", got)
	}
	if CurrentKey != "desired.v2.json" {
		t.Errorf("CurrentKey = %q", CurrentKey)
	}
	if got := ConfigMapName("orders", "reader"); got != "orders-reader" {
		t.Errorf("ConfigMapName = %q", got)
	}
	if got := ConfigMapName("orders", "reader-analytics"); got != "orders-reader-analytics" {
		t.Errorf("ConfigMapName = %q", got)
	}
	if FileINI != "/etc/pgbouncer/pgbouncer.ini" || FileUserlist != "/etc/pgbouncer/userlist.txt" ||
		FileMarker != "/etc/pgbouncer/render-marker.json" {
		t.Errorf("파일 경로 상수: %q %q %q", FileINI, FileUserlist, FileMarker)
	}
	if len(ReservedPaths) != 3 {
		t.Errorf("ReservedPaths = %v", ReservedPaths)
	}
}

func TestApplyModeClassification(t *testing.T) {
	cases := []struct {
		mode   ApplyMode
		valid  bool
		pauses bool
		kills  bool
	}{
		{ApplyReload, true, false, false},
		{ApplyReloadKill, true, false, true},
		{ApplyPauseReloadResume, true, true, false},
		{ApplyPauseReloadKillResume, true, true, true},
		{ApplyResume, true, false, false},
		{ApplyMode("bogus"), false, false, false},
	}
	for _, tc := range cases {
		if got := tc.mode.Valid(); got != tc.valid {
			t.Errorf("%q.Valid() = %v", tc.mode, got)
		}
		if got := tc.mode.Pauses(); got != tc.pauses {
			t.Errorf("%q.Pauses() = %v", tc.mode, got)
		}
		if got := tc.mode.Kills(); got != tc.kills {
			t.Errorf("%q.Kills() = %v", tc.mode, got)
		}
	}
}

func mustPatch(t *testing.T, s, old, new string) string {
	t.Helper()
	if !strings.Contains(s, old) {
		t.Fatalf("기준 payload 에 %q 가 없다", old)
	}
	return strings.Replace(s, old, new, 1)
}

func TestParseKey(t *testing.T) {
	for key, want := range map[string]int32{"desired.v1.json": 1, "desired.v12.json": 12, "desired.v01.json": 0, "desired.v+1.json": 0,
		"desired.v0.json": 0, "desired.v-1.json": 0, "desired.vx.json": 0, "other": 0, "desired.v1.yaml": 0} {
		got, ok := ParseKey(key)
		if got != want || ok != (want != 0) {
			t.Errorf("ParseKey(%q) = %d,%v", key, got, ok)
		}
	}
}

// reader 그룹은 빈 목록을 받는다. 그 그룹을 닫는 게시이고 wire 에는 null 이 아니라 [] 로 나간다. writer 는 받지 않는다.
func TestEmptyBackendHostsClosesAReaderGroup(t *testing.T) {
	d := sampleDesired()
	d.Role, d.Group, d.ApplyMode, d.BackendHosts = RoleReader, "reader-az", ApplyReload, []string{}
	raw, err := Encode(d)
	if err != nil || !bytes.Contains(raw, []byte(`"backendHosts":[]`)) {
		t.Fatalf("Encode = %s, %v", raw, err)
	}
	if got, err := Decode(raw); err != nil || len(got.BackendHosts) != 0 {
		t.Fatalf("Decode = %+v, %v", got, err)
	}
	d.BackendHosts = nil // nil 도 null 이 아니라 [] 로 나가야 같은 codec 이 다시 읽는다
	if raw, err := Encode(d); err != nil || !bytes.Contains(raw, []byte(`"backendHosts":[]`)) {
		t.Fatalf("Encode(nil hosts) = %s, %v", raw, err)
	}
	d.Role, d.Group = RoleWriter, "writer"
	if _, err := Encode(d); err == nil {
		t.Fatal("a writer group with no backend was accepted")
	}
}
