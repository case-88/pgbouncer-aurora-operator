//go:build live

package pg

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

// TestLive 는 승인된 환경에서만 돈다. PGBA_LIVE_HOST·PORT·DATABASE·SSLMODE·USER·PASSWORD 가 필요하다.
func TestLive(t *testing.T) {
	port, err := strconv.Atoi(os.Getenv("PGBA_LIVE_PORT"))
	if err != nil {
		t.Fatalf("PGBA_LIVE_PORT: %v", err)
	}
	target := DialTarget{
		Host: os.Getenv("PGBA_LIVE_HOST"), Port: port, Database: os.Getenv("PGBA_LIVE_DATABASE"),
		SSLMode: os.Getenv("PGBA_LIVE_SSLMODE"), Username: os.Getenv("PGBA_LIVE_USER"), Password: os.Getenv("PGBA_LIVE_PASSWORD"),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := PgxDialer{}.Dial(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	rs, err := c.Query(ctx, "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	rs.Close()
	var inRecovery bool
	var identity, readOnly string
	rs, err = c.Query(ctx, ProbeSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	if !rs.Next() {
		t.Fatalf("no probe row: %v", rs.Err())
	}
	if err := rs.Scan(&inRecovery, &identity, &readOnly); err != nil {
		t.Fatal(err)
	}
	t.Logf("identity=%s inRecovery=%v readOnly=%s", identity, inRecovery, readOnly)
}
