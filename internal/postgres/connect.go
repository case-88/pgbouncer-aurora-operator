package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type Credentials struct {
	Username string
	Password string
}

type ConnInfo struct {
	Host     string
	Port     int32
	Database string
	Username string
	Password string
	SSLMode  string
}

type DBFactory interface {
	Open(ctx context.Context, info ConnInfo) (*sql.DB, error)
}

type SQLDBFactory struct{}

func (SQLDBFactory) Open(ctx context.Context, info ConnInfo) (*sql.DB, error) {
	db, err := sql.Open("pgx", ConnString(info))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	db.SetConnMaxIdleTime(30 * time.Second)
	db.SetConnMaxLifetime(5 * time.Minute)
	return db, nil
}

func CredentialsFromSecret(secret *corev1.Secret) (Credentials, error) {
	if secret == nil {
		return Credentials{}, fmt.Errorf("secret is nil")
	}
	username := firstSecretValue(secret, "username", "user")
	password := firstSecretValue(secret, "password")
	if username == "" {
		return Credentials{}, fmt.Errorf("secret %s/%s missing username", secret.Namespace, secret.Name)
	}
	if password == "" {
		return Credentials{}, fmt.Errorf("secret %s/%s missing password", secret.Namespace, secret.Name)
	}
	return Credentials{Username: username, Password: password}, nil
}

func ConnString(info ConnInfo) string {
	port := info.Port
	if port == 0 {
		port = 5432
	}
	database := info.Database
	if database == "" {
		database = "postgres"
	}
	sslMode := info.SSLMode
	if sslMode == "" {
		sslMode = "require"
	}
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(info.Username, info.Password),
		Host:   info.Host + ":" + strconv.Itoa(int(port)),
		Path:   database,
	}
	q := u.Query()
	q.Set("sslmode", sslMode)
	u.RawQuery = q.Encode()
	return u.String()
}

func firstSecretValue(secret *corev1.Secret, keys ...string) string {
	for _, key := range keys {
		if value, ok := secret.Data[key]; ok {
			return string(value)
		}
		if value, ok := secret.StringData[key]; ok {
			return value
		}
	}
	return ""
}

// RedactCredentialValue masks every occurrence of secret in message so
// connection errors can be surfaced in logs, conditions, and the status
// page without leaking credentials. ConnString percent-encodes credentials,
// so the encoded forms are redacted alongside the raw value.
func RedactCredentialValue(message, secret string) string {
	if secret == "" {
		return message
	}
	for _, form := range credentialForms(secret) {
		message = strings.ReplaceAll(message, form, "[redacted]")
	}
	return message
}

// credentialForms returns the representations a credential can take in
// driver errors: the raw value, the userinfo percent-encoding produced by
// url.UserPassword in ConnString, and the query percent-encoding.
func credentialForms(secret string) []string {
	forms := []string{secret}
	if encoded := strings.TrimPrefix(url.UserPassword("", secret).String(), ":"); encoded != secret {
		forms = append(forms, encoded)
	}
	if escaped := url.QueryEscape(secret); escaped != secret {
		forms = append(forms, escaped)
	}
	return forms
}
