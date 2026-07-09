package render

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

const (
	defaultAuthFilePath              = "/etc/pgbouncer/userlist.txt"
	defaultListenAddr                = "0.0.0.0"
	defaultPgBouncerAuthType         = "md5"
	defaultPgBouncerListenPort int32 = 6432
)

var globalOnlyPgBouncerKeys = map[string]bool{
	"auth_file":   true,
	"listen_addr": true,
	"listen_port": true,
	"pidfile":     true,
}

func PgBouncerINI(spec v1alpha1.PgBouncerAuroraSpec, instance domain.InstanceObservation) string {
	return renderPgBouncerINI(spec, instance, nil)
}

// renderPgBouncerINI renders pgbouncer.ini. When manager is non-nil (the agent
// path), the operator-managed keys that keep the local admin console and unix
// socket working — auth_file, unix_socket_dir, and the manager admin/stats
// accounts — are forced AFTER the user override merge, so a writer/reader
// config override can never drop them (only auth_file/listen_* were previously
// merge-protected, leaving unix_socket_dir/admin_users/stats_users clobberable).
func renderPgBouncerINI(spec v1alpha1.PgBouncerAuroraSpec, instance domain.InstanceObservation, manager *contract.ManagerSecret) string {
	config := mergedConfig(spec, instance.Name)
	pgbouncerConfig := map[string]string{
		"auth_type":   defaultPgBouncerAuthType,
		"auth_file":   defaultAuthFilePath,
		"listen_addr": defaultListenAddr,
	}
	for key, value := range config.PgBouncer {
		pgbouncerConfig[key] = value
	}
	pgbouncerConfig["auth_file"] = authFilePathFromConfig(config)
	pgbouncerConfig["listen_port"] = fmt.Sprintf("%d", ListenPort(spec))
	if manager != nil {
		pgbouncerConfig["auth_file"] = WriterGeneratedAuthPath
		pgbouncerConfig["unix_socket_dir"] = WriterSocketDir
		// Merge the manager admin/stats accounts into the effective (post-override)
		// user values, keeping user entries first and dropping duplicates.
		if admins := mergeUsernames(pgbouncerConfig["admin_users"], manager.AdminUsernames()); admins != "" {
			pgbouncerConfig["admin_users"] = admins
		}
		if stats := mergeUsernames(pgbouncerConfig["stats_users"], manager.StatsUsernames()); stats != "" {
			pgbouncerConfig["stats_users"] = stats
		}
	}

	var builder strings.Builder
	writeDatabasesSection(&builder, spec, instance, config.Databases)
	writeKeyValueSection(&builder, "pgbouncer", pgbouncerConfig)
	writeNamedKeyValueSection(&builder, "users", config.Users, nil)
	writeNamedKeyValueSection(&builder, "peers", config.Peers, nil)
	return strings.TrimRight(builder.String(), "\n") + "\n"
}

func ListenPort(spec v1alpha1.PgBouncerAuroraSpec) int32 {
	value := strings.TrimSpace(mergedConfig(spec, "").PgBouncer["listen_port"])
	if value == "" {
		return defaultPgBouncerListenPort
	}
	port, err := strconv.Atoi(value)
	if err != nil || port <= 0 || port > 65535 {
		return defaultPgBouncerListenPort
	}
	return int32(port)
}

func AuthFilePath(spec v1alpha1.PgBouncerAuroraSpec, instanceName string) string {
	return authFilePathFromConfig(mergedConfig(spec, instanceName))
}

func IgnoredInstanceOverridePgBouncerKeys(spec v1alpha1.PgBouncerAuroraSpec) []string {
	var ignored []string
	for _, override := range spec.PgBouncer.Reader.InstanceOverrides {
		for key := range override.Config.PgBouncer {
			if globalOnlyPgBouncerKeys[strings.ToLower(key)] {
				ignored = append(ignored, fmt.Sprintf("%s.%s", override.Name, key))
			}
		}
		for databaseName, options := range override.Config.Databases {
			for key := range options {
				if isManagedDatabaseKey(key) {
					ignored = append(ignored, fmt.Sprintf("%s.databases.%s.%s", override.Name, databaseName, key))
				}
			}
		}
	}
	sort.Strings(ignored)
	return ignored
}

func authFilePathFromConfig(config v1alpha1.PgBouncerConfigSpec) string {
	value := strings.TrimSpace(config.PgBouncer["auth_file"])
	if value == "" {
		return defaultAuthFilePath
	}
	return value
}

func writeDatabasesSection(builder *strings.Builder, spec v1alpha1.PgBouncerAuroraSpec, instance domain.InstanceObservation, databases map[string]map[string]string) {
	builder.WriteString("[databases]\n")
	effectiveDatabases := make(map[string]map[string]string, len(databases)+1)
	if len(databases) == 0 {
		effectiveDatabases["*"] = map[string]string{}
	}
	for name, options := range databases {
		effectiveDatabases[name] = options
	}
	names := sortedNames(effectiveDatabases)
	for _, name := range names {
		builder.WriteString(databaseLine(name, spec, instance, effectiveDatabases[name]))
		builder.WriteByte('\n')
	}
	builder.WriteByte('\n')
}

// sanitizeIniToken strips CR/LF and other control characters from CR-supplied
// keys and values before they are written into pgbouncer.ini. Without this a
// value like "transaction\nadmin_users = attacker" would inject arbitrary ini
// directives (review finding F-7).
func sanitizeIniToken(value string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, value)
}

// sanitizeIniWord sanitizes tokens that must stay a single word on a
// single-line key=value list (entry names and keys): control characters and
// whitespace are stripped so a token cannot be split into extra tokens.
func sanitizeIniWord(value string) string {
	return strings.Map(func(r rune) rune {
		if r <= 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, value)
}

// quoteIniValueToken renders a value for a single-line key=value list
// ([databases]/[users]/[peers] entries) where whitespace separates tokens.
// Values containing whitespace or quotes are single-quoted (pgbouncer
// connstring quoting); embedded single quotes are escaped by doubling them
// into two consecutive single quotes so legitimate inputs such as
// auth_query SQL survive unchanged.
func quoteIniValueToken(value string) string {
	value = sanitizeIniToken(value)
	if !strings.ContainsAny(value, " \t'") {
		return value
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func databaseLine(name string, spec v1alpha1.PgBouncerAuroraSpec, instance domain.InstanceObservation, options map[string]string) string {
	port := instance.Port
	if port == 0 {
		port = spec.Discovery.Port
	}
	if port == 0 {
		port = 5432
	}
	parts := []string{
		fmt.Sprintf("%s =", sanitizeIniWord(name)),
		fmt.Sprintf("host=%s", instance.Endpoint),
		fmt.Sprintf("port=%d", port),
	}
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if isManagedDatabaseKey(key) {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%s", sanitizeIniWord(key), quoteIniValueToken(options[key])))
	}
	return strings.Join(parts, " ")
}

func writeKeyValueSection(builder *strings.Builder, name string, values map[string]string) {
	builder.WriteString("[")
	builder.WriteString(name)
	builder.WriteString("]\n")
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		builder.WriteString(sanitizeIniToken(key))
		builder.WriteString(" = ")
		builder.WriteString(sanitizeIniToken(values[key]))
		builder.WriteByte('\n')
	}
	builder.WriteByte('\n')
}

func writeNamedKeyValueSection(builder *strings.Builder, section string, values map[string]map[string]string, ignored map[string]bool) {
	if len(values) == 0 {
		return
	}
	builder.WriteString("[")
	builder.WriteString(section)
	builder.WriteString("]\n")
	for _, name := range sortedNames(values) {
		builder.WriteString(sanitizeIniWord(name))
		builder.WriteString(" =")
		keys := sortedKeys(values[name])
		for _, key := range keys {
			if ignored != nil && ignored[strings.ToLower(key)] {
				continue
			}
			builder.WriteByte(' ')
			builder.WriteString(sanitizeIniWord(key))
			builder.WriteByte('=')
			builder.WriteString(quoteIniValueToken(values[name][key]))
		}
		builder.WriteByte('\n')
	}
	builder.WriteByte('\n')
}

// mergedConfig resolves the effective PgBouncer config for one instance by
// deep-merging the role override, then any per-reader override, over the common
// base. The fixed writer ("writer") takes spec.pgbouncer.writer.config; every
// other instance takes spec.pgbouncer.reader.config plus its matching
// reader.instanceOverrides entry. The empty name is a global-only lookup
// (listen_port, auth_file) and reads the common base alone.
func mergedConfig(spec v1alpha1.PgBouncerAuroraSpec, instanceName string) v1alpha1.PgBouncerConfigSpec {
	config := deepCopyConfig(spec.PgBouncer.Config)
	switch instanceName {
	case "":
		return config
	case FixedWriterInstanceName:
		mergeInstanceOverrideConfigInto(&config, spec.PgBouncer.Writer.Config)
	default:
		mergeInstanceOverrideConfigInto(&config, spec.PgBouncer.Reader.Config)
		for _, override := range spec.PgBouncer.Reader.InstanceOverrides {
			if override.Name == instanceName {
				mergeInstanceOverrideConfigInto(&config, override.Config)
			}
		}
	}
	return config
}

func deepCopyConfig(in v1alpha1.PgBouncerConfigSpec) v1alpha1.PgBouncerConfigSpec {
	return v1alpha1.PgBouncerConfigSpec{
		PgBouncer: cloneMap(in.PgBouncer),
		Databases: cloneMapMap(in.Databases),
		Users:     cloneMapMap(in.Users),
		Peers:     cloneMapMap(in.Peers),
	}
}

func mergeInstanceOverrideConfigInto(base *v1alpha1.PgBouncerConfigSpec, overlay v1alpha1.PgBouncerConfigSpec) {
	mergeStringMapIntoIgnoring(&base.PgBouncer, overlay.PgBouncer, globalOnlyPgBouncerKeys)
	mergeStringMapMapInto(&base.Databases, overlay.Databases)
	mergeStringMapMapInto(&base.Users, overlay.Users)
	mergeStringMapMapInto(&base.Peers, overlay.Peers)
}

func mergeStringMapIntoIgnoring(base *map[string]string, overlay map[string]string, ignored map[string]bool) {
	if len(overlay) == 0 {
		return
	}
	if *base == nil {
		*base = map[string]string{}
	}
	for key, value := range overlay {
		if ignored != nil && ignored[strings.ToLower(key)] {
			continue
		}
		(*base)[key] = value
	}
}

func mergeStringMapMapInto(base *map[string]map[string]string, overlay map[string]map[string]string) {
	if len(overlay) == 0 {
		return
	}
	if *base == nil {
		*base = map[string]map[string]string{}
	}
	for name, values := range overlay {
		current := cloneMap((*base)[name])
		if current == nil {
			current = map[string]string{}
		}
		for key, value := range values {
			current[key] = value
		}
		(*base)[name] = current
	}
}

func cloneMapMap(in map[string]map[string]string) map[string]map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]string, len(in))
	for key, value := range in {
		out[key] = cloneMap(value)
	}
	return out
}

func sortedNames(values map[string]map[string]string) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func sortedKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func isManagedDatabaseKey(key string) bool {
	switch strings.ToLower(key) {
	case "host", "port":
		return true
	default:
		return false
	}
}
