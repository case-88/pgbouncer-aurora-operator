// Package userlist renders the final PgBouncer auth file from two inputs: the
// user-owned application userlist (kept verbatim) and the operator-owned
// internal control accounts. Rendering is pure so both the operator and the
// agent can produce byte-identical output from the same inputs.
package userlist

import (
	"fmt"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Render merges the application userlist with the internal control accounts.
// The application content is preserved line-for-line; internal accounts are
// appended after it. A username that appears in both inputs must carry the
// same password, otherwise the merge is ambiguous and rendering fails instead
// of silently picking a side.
func Render(appUserlist string, internal contract.InternalControlSecret) (string, error) {
	if err := internal.Validate(); err != nil {
		return "", err
	}
	appUsers, err := parseEntries(appUserlist)
	if err != nil {
		return "", fmt.Errorf("parse application userlist: %w", err)
	}

	var out strings.Builder
	trimmed := strings.TrimRight(appUserlist, "\n")
	if trimmed != "" {
		out.WriteString(trimmed)
		out.WriteString("\n")
	}
	for _, user := range internal.AllUsers() {
		if existing, ok := appUsers[user.Username]; ok {
			if existing != user.Password {
				return "", fmt.Errorf("username %q exists in application userlist with a different password", user.Username)
			}
			continue
		}
		out.WriteString(quote(user.Username))
		out.WriteString(" ")
		out.WriteString(quote(user.Password))
		out.WriteString("\n")
	}
	return out.String(), nil
}

// parseEntries extracts username/password pairs from userlist.txt content so
// duplicates against internal accounts can be detected. Lines that are empty
// or comments are skipped; a malformed line fails the render because a broken
// auth file would take PgBouncer down at reload time.
func parseEntries(content string) (map[string]string, error) {
	entries := map[string]string{}
	for i, line := range strings.Split(content, "\n") {
		s := strings.TrimSpace(line)
		if s == "" || strings.HasPrefix(s, ";") || strings.HasPrefix(s, "#") {
			continue
		}
		fields, err := splitQuoted(s)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		if len(fields) < 2 {
			return nil, fmt.Errorf("line %d: expected quoted username and password", i+1)
		}
		entries[fields[0]] = fields[1]
	}
	return entries, nil
}

// splitQuoted reads the double-quoted fields of a userlist line. PgBouncer
// escapes a literal double quote by doubling it, and this parser honors that.
func splitQuoted(line string) ([]string, error) {
	var fields []string
	rest := line
	for {
		rest = strings.TrimLeft(rest, " \t")
		if rest == "" {
			return fields, nil
		}
		if rest[0] != '"' {
			return nil, fmt.Errorf("expected opening quote, got %q", rest)
		}
		rest = rest[1:]
		var field strings.Builder
		for {
			idx := strings.IndexByte(rest, '"')
			if idx < 0 {
				return nil, fmt.Errorf("unterminated quoted field")
			}
			if idx+1 < len(rest) && rest[idx+1] == '"' {
				field.WriteString(rest[:idx+1])
				rest = rest[idx+2:]
				continue
			}
			field.WriteString(rest[:idx])
			rest = rest[idx+1:]
			break
		}
		fields = append(fields, field.String())
	}
}

func quote(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}
