// §5.6 · internal/contract · 완료 기준: Desired 를 인코딩→디코딩하면 같은 바이트. 옛 Contract 값이 거부된다.
package contract

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func sample() Desired {
	return Desired{
		ContractVersion:           Version,
		DesiredGeneration:         8,
		Role:                      RoleReader,
		BackendHosts:              []string{"example-pg-01.example", "example-pg-02.example"},
		BackendPort:               5432,
		ApplyMode:                 ApplyReload,
		SkipReloadAfterGeneration: 0,
		Settings:                  map[string]string{"pool_mode": "transaction", "listen_port": "6432"},
		Databases:                 map[string]map[string]string{"*": {"dbname": "postgres"}},
		Users:                     map[string]map[string]string{},
	}
}

func TestRoundTripIsByteStable(t *testing.T) {
	first, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	// 1차 대표 모양(agent-contract.md)과 같은 field 이름이어야 한다.
	for _, key := range []string{`"contractVersion":1`, `"desiredGeneration":8`, `"role":"reader"`, `"backendHosts":["example-pg-01.example","example-pg-02.example"]`,
		`"backendPort":5432`, `"applyMode":"reload"`, `"skipReloadAfterGeneration":0`, `"settings":{"listen_port":"6432","pool_mode":"transaction"}`,
		`"databases":{"*":{"dbname":"postgres"}}`, `"users":{}`} {
		if !strings.Contains(string(first), key) {
			t.Errorf("인코딩에 %s 가 없다:\n%s", key, first)
		}
	}
	d, err := Decode(first)
	if err != nil {
		t.Fatal(err)
	}
	again, err := Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, again) {
		t.Fatalf("인코딩→디코딩→인코딩이 다르다:\n%s\n%s", first, again)
	}
	for range 20 {
		b, _ := Encode(sample())
		if !bytes.Equal(first, b) {
			t.Fatal("같은 값이 다른 바이트로 인코딩됐다")
		}
	}
	// nil map 과 빈 map 은 같은 바이트다. Manager 가 어느 쪽을 넘겨도 게시 diff 가 생기지 않는다.
	nilMaps := sample()
	nilMaps.Users = nil
	nilMaps.BackendHosts = nil
	b, _ := Encode(nilMaps)
	if !strings.Contains(string(b), `"users":{}`) || !strings.Contains(string(b), `"backendHosts":[]`) {
		t.Errorf("nil 은 {} / [] 로 써야 한다:\n%s", b)
	}
}

func TestDecodeIsExactMatch(t *testing.T) {
	good, _ := Encode(sample())
	cases := []struct {
		name    string
		mutate  func(string) string
		wantErr error  // errors.Is 로 볼 sentinel. nil 이면 메시지만 본다
		wantMsg string // 오류 메시지 조각
	}{
		{"다른 버전", func(s string) string { return strings.Replace(s, `"contractVersion":1`, `"contractVersion":2`, 1) }, ErrVersion, "version mismatch"},
		{"모르는 field", func(s string) string { return strings.Replace(s, `"role":"reader"`, `"role":"reader","extra":1`, 1) }, nil, "unknown field"},
		{"빠진 field 는 zero 값이라 검증에 걸린다", func(s string) string { return strings.Replace(s, `"applyMode":"reload",`, ``, 1) }, nil, "applyMode"},
		{"generation 0", func(s string) string { return strings.Replace(s, `"desiredGeneration":8`, `"desiredGeneration":0`, 1) }, nil, "desiredGeneration"},
		{"role 밖의 값", func(s string) string { return strings.Replace(s, `"role":"reader"`, `"role":"primary"`, 1) }, nil, "role"},
		{"applyMode 밖의 값", func(s string) string { return strings.Replace(s, `"applyMode":"reload"`, `"applyMode":"restart"`, 1) }, nil, "applyMode"},
		{"port 범위", func(s string) string { return strings.Replace(s, `"backendPort":5432`, `"backendPort":70000`, 1) }, nil, "backendPort"},
		{"빈 host", func(s string) string { return strings.Replace(s, `"example-pg-01.example"`, `""`, 1) }, nil, "backendHosts[0]"},
		{"trailing data", func(s string) string { return s + `{}` }, nil, "trailing"},
		{"깨진 JSON", func(s string) string { return s[:len(s)/2] }, nil, "decode"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode([]byte(c.mutate(string(good))))
			if err == nil {
				t.Fatal("거부돼야 한다")
			}
			if c.wantErr != nil && !errors.Is(err, c.wantErr) {
				t.Fatalf("errors.Is(%v) 가 아니다: %v", c.wantErr, err)
			}
			if !strings.Contains(err.Error(), c.wantMsg) {
				t.Fatalf("오류에 %q 가 없다: %v", c.wantMsg, err)
			}
		})
	}
}

func TestEncodeRejectsInvalidDesired(t *testing.T) {
	d := sample()
	d.ContractVersion = 0
	if _, err := Encode(d); !errors.Is(err, ErrVersion) {
		t.Errorf("Manager 도 현행 버전만 발행한다: %v", err)
	}
}

func TestAckRoundTrip(t *testing.T) {
	s, err := EncodeAck(Ack{ContractVersion: Version, AppliedGeneration: 8, SelfResumed: true})
	if err != nil {
		t.Fatal(err)
	}
	if s != `{"contractVersion":1,"appliedGeneration":8,"selfResumed":true}` {
		t.Errorf("Ack 형식이 1차 대표 모양과 다르다: %s", s)
	}
	a, err := DecodeAck(s)
	if err != nil || a.AppliedGeneration != 8 || !a.SelfResumed {
		t.Fatalf("DecodeAck = %+v, %v", a, err)
	}
	if _, err := DecodeAck(`{"contractVersion":2,"appliedGeneration":8,"selfResumed":false}`); !errors.Is(err, ErrVersion) {
		t.Errorf("다른 버전의 Ack 는 ErrVersion 이어야 한다: %v", err)
	}
	if _, err := DecodeAck(`{"contractVersion":1,"appliedGeneration":8,"ready":true}`); err == nil {
		t.Errorf("Ack 에 상태 field 를 더하면 거부해야 한다")
	}
	if _, err := DecodeAck(``); err == nil {
		t.Errorf("빈 annotation 은 Ack 가 아니다")
	}
}

func TestKeysAndNames(t *testing.T) {
	if CurrentKey != "desired.v1.json" || Key(2) != "desired.v2.json" {
		t.Errorf("key = %s, %s", CurrentKey, Key(2))
	}
	if ConfigMapName("orders", RoleWriter) != "orders-writer" || ConfigMapName("orders", RoleReader) != "orders-reader" {
		t.Errorf("ConfigMap 이름이 1차와 다르다")
	}
	for _, m := range []ApplyMode{ApplyReload, ApplyReloadKill, ApplyPauseReloadResume, ApplyPauseReloadKillResume, ApplyResume} {
		if !m.Valid() {
			t.Errorf("%s 는 유효해야 한다", m)
		}
	}
	if ApplyMode("").Valid() || ApplyMode("Reload").Valid() {
		t.Errorf("대소문자·빈 값은 유효하지 않다")
	}
	if !ApplyPauseReloadResume.Pauses() || ApplyReload.Pauses() || !ApplyPauseReloadKillResume.Kills() || ApplyResume.Kills() {
		t.Errorf("Pauses/Kills 분류가 틀렸다")
	}
}
