package postgres

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestCredentialsFromSecret(t *testing.T) {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"}, Data: map[string][]byte{
		"username": []byte("svc"),
		"password": []byte("pw"),
	}}
	creds, err := CredentialsFromSecret(secret)
	if err != nil {
		t.Fatal(err)
	}
	if creds.Username != "svc" || creds.Password != "pw" {
		t.Fatalf("creds = %#v", creds)
	}
}

func TestCredentialsFromSecretIgnoresSSLModeKeys(t *testing.T) {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "default"}, Data: map[string][]byte{
		"user":     []byte("svc"),
		"password": []byte("pw"),
		"sslmode":  []byte("disable"),
	}}
	creds, err := CredentialsFromSecret(secret)
	if err != nil {
		t.Fatal(err)
	}
	if creds.Username != "svc" || creds.Password != "pw" {
		t.Fatalf("creds = %#v", creds)
	}
}

func TestConnString(t *testing.T) {
	dsn := ConnString(ConnInfo{Host: "db.example", Port: 5433, Database: "app", Username: "svc", Password: "p@w", SSLMode: "disable"})
	for _, expected := range []string{"postgres://svc:p%40w@db.example:5433/app", "sslmode=disable"} {
		if !strings.Contains(dsn, expected) {
			t.Fatalf("dsn %q missing %q", dsn, expected)
		}
	}
}

func TestRedactCredentialValueCoversEncodedForms(t *testing.T) {
	secret := "p@ss:w rd"
	cases := []string{
		"failed: password p@ss:w rd rejected",             // raw
		"cannot parse postgres://svc:p%40ss%3Aw%20rd@h/d", // userinfo percent-encoding (ConnString)
		"query param pw=p%40ss%3Aw+rd rejected",           // query percent-encoding
	}
	for _, message := range cases {
		redacted := RedactCredentialValue(message, secret)
		if strings.Contains(redacted, "p@ss:w rd") || strings.Contains(redacted, "p%40ss%3Aw%20rd") || strings.Contains(redacted, "p%40ss%3Aw+rd") {
			t.Fatalf("credential form leaked: %q -> %q", message, redacted)
		}
		if !strings.Contains(redacted, "[redacted]") {
			t.Fatalf("redaction marker missing: %q -> %q", message, redacted)
		}
	}
	if got := RedactCredentialValue("no secret here", ""); got != "no secret here" {
		t.Fatalf("empty secret must be no-op: %q", got)
	}
}
