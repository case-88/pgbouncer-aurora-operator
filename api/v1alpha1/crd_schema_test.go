package v1alpha1

import (
	"os"
	"path/filepath"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestCRDRequiresRuntimeCriticalFields(t *testing.T) {
	data := readCRDManifest(t)
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}

	specSchema := objectAt(t, doc,
		"spec", "versions", 0, "schema", "openAPIV3Schema", "properties", "spec",
	)
	assertRequired(t, specSchema, "discovery", "pgbouncer", "secrets")

	discovery := objectAt(t, specSchema, "properties", "discovery")
	assertRequired(t, discovery, "clusterName", "domainName")
	assertNoDefault(t, discovery)
	assertMinLength(t, objectAt(t, discovery, "properties", "clusterName"), 1)
	assertMinLength(t, objectAt(t, discovery, "properties", "domainName"), 1)
	assertMinLength(t, objectAt(t, discovery, "properties", "clusterEndpoints", "properties", "writer", "properties", "host"), 1)
	assertMinLength(t, objectAt(t, discovery, "properties", "clusterEndpoints", "properties", "reader", "properties", "host"), 1)
	sslMode := objectAt(t, discovery, "properties", "sslMode")
	assertDefault(t, sslMode, "require")
	assertEnum(t, sslMode, "disable", "allow", "prefer", "require", "verify-ca", "verify-full")

	secrets := objectAt(t, specSchema, "properties", "secrets")
	assertRequired(t, secrets, "manager", "user")
	assertMinLength(t, objectAt(t, secrets, "properties", "manager"), 1)
	assertMinLength(t, objectAt(t, secrets, "properties", "user"), 1)

	pgbouncer := objectAt(t, specSchema, "properties", "pgbouncer")
	assertRequired(t, pgbouncer, "image")
	assertNoDefault(t, pgbouncer)
	assertMinLength(t, objectAt(t, pgbouncer, "properties", "image"), 1)
	terminationGrace := objectAt(t, pgbouncer, "properties", "terminationGracePeriodSeconds")
	assertMinimum(t, terminationGrace, 0)
	assertDefault(t, terminationGrace, float64(30))
	instanceOverride := objectAt(t, pgbouncer, "properties", "reader", "properties", "instanceOverrides", "items")
	assertDefault(t, objectAt(t, instanceOverride, "properties", "enabled"), true)

	services := objectAt(t, specSchema, "properties", "services")
	assertDefault(t, objectAt(t, services, "properties", "writer", "properties", "name"), "writer")
	assertDefault(t, objectAt(t, services, "properties", "reader", "properties", "name"), "reader")

	agent := objectAt(t, specSchema, "properties", "agent")
	assertEnum(t, objectAt(t, agent, "properties", "upgradePolicy"), "None", "Rollout", "Smart")
	assertType(t, objectAt(t, agent, "properties", "upgradeWindow"), "string")

	topologyPolicy := objectAt(t, specSchema, "properties", "topologyPolicy")
	assertPropertyAbsent(t, topologyPolicy, "writerChangeConnectionHandling")
	assertDefault(t, objectAt(t, topologyPolicy, "properties", "removeAfterMissingCount"), float64(3))
	assertMinimum(t, objectAt(t, topologyPolicy, "properties", "removeAfterMissingCount"), 1)
	assertDefault(t, objectAt(t, topologyPolicy, "properties", "removeAfterMissingSeconds"), float64(10))
	assertMinimum(t, objectAt(t, topologyPolicy, "properties", "removeAfterMissingSeconds"), 1)
	rdsMetadata := objectAt(t, topologyPolicy, "properties", "rdsMetadata")
	assertDefault(t, objectAt(t, rdsMetadata, "properties", "defaultPolicy"), "Prefer")
	assertEnum(t, objectAt(t, rdsMetadata, "properties", "defaultPolicy"), "Prefer", "Require")
	readerReappearance := objectAt(t, rdsMetadata, "properties", "readerReappearance")
	assertObjectDefault(t, readerReappearance, map[string]any{
		"policy": "Prefer", "maxWait": "10s", "maxAttempts": float64(3),
	})
	assertMinimum(t, objectAt(t, readerReappearance, "properties", "maxAttempts"), 1)
	blueGreenSource1 := objectAt(t, rdsMetadata, "properties", "blueGreenSource1")
	assertObjectDefault(t, blueGreenSource1, map[string]any{
		"policy": "Prefer", "maxWait": "1500ms", "maxAttempts": float64(1),
	})
	assertEnum(t, objectAt(t, blueGreenSource1, "properties", "policy"), "Prefer")
	assertMinimum(t, objectAt(t, blueGreenSource1, "properties", "maxAttempts"), 1)
	assertPropertyAbsent(t, topologyPolicy, "readerEmptyFallback")
	assertPropertyAbsent(t, topologyPolicy, "zoneAware")
}

func readCRDManifest(t *testing.T) []byte {
	t.Helper()
	paths := []string{
		filepath.Join("..", "..", "deploy", "crd.yaml"),
	}
	var lastErr error
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err == nil {
			return data
		}
		if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		lastErr = err
	}
	t.Fatalf("CRD manifest not found in %v: %v", paths, lastErr)
	return nil
}

func objectAt(t *testing.T, value any, path ...any) map[string]any {
	t.Helper()
	current := value
	for _, part := range path {
		switch key := part.(type) {
		case string:
			m, ok := current.(map[string]any)
			if !ok {
				t.Fatalf("path %v: expected object before %q, got %T", path, key, current)
			}
			current = m[key]
		case int:
			s, ok := current.([]any)
			if !ok || key >= len(s) {
				t.Fatalf("path %v: expected index %d in %T", path, key, current)
			}
			current = s[key]
		default:
			t.Fatalf("unsupported path segment %T", part)
		}
	}
	m, ok := current.(map[string]any)
	if !ok {
		t.Fatalf("path %v: expected object, got %T", path, current)
	}
	return m
}

func assertRequired(t *testing.T, schema map[string]any, names ...string) {
	t.Helper()
	required, ok := schema["required"].([]any)
	if !ok {
		t.Fatalf("schema has no required list: %#v", schema)
	}
	seen := make(map[string]bool, len(required))
	for _, item := range required {
		name, ok := item.(string)
		if !ok {
			t.Fatalf("required item is not string: %#v", item)
		}
		seen[name] = true
	}
	for _, name := range names {
		if !seen[name] {
			t.Fatalf("required field %q not found in %v", name, required)
		}
	}
}

func assertMinLength(t *testing.T, schema map[string]any, want int) {
	t.Helper()
	got, ok := schema["minLength"].(float64)
	if !ok || int(got) != want {
		t.Fatalf("minLength mismatch: got %#v want %d in %#v", schema["minLength"], want, schema)
	}
}

func assertMinimum(t *testing.T, schema map[string]any, want int) {
	t.Helper()
	got, ok := schema["minimum"].(float64)
	if !ok || int(got) != want {
		t.Fatalf("minimum mismatch: got %#v want %d in %#v", schema["minimum"], want, schema)
	}
}

func assertNoDefault(t *testing.T, schema map[string]any) {
	t.Helper()
	if _, ok := schema["default"]; ok {
		t.Fatalf("required object schema must not set default: %#v", schema)
	}
}

func assertPropertyAbsent(t *testing.T, schema map[string]any, name string) {
	t.Helper()
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatalf("schema has no properties: %#v", schema)
	}
	if _, ok := properties[name]; ok {
		t.Fatalf("property %q should not exist in schema: %#v", name, properties[name])
	}
}

func assertDefault(t *testing.T, schema map[string]any, want any) {
	t.Helper()
	got, ok := schema["default"]
	if !ok || got != want {
		t.Fatalf("default mismatch: got %#v want %#v in %#v", schema["default"], want, schema)
	}
}

func assertObjectDefault(t *testing.T, schema map[string]any, want map[string]any) {
	t.Helper()
	got, ok := schema["default"].(map[string]any)
	if !ok {
		t.Fatalf("object default missing: %#v", schema["default"])
	}
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("object default %q mismatch: got %#v want %#v", key, got[key], value)
		}
	}
}

func assertEnum(t *testing.T, schema map[string]any, names ...string) {
	t.Helper()
	values, ok := schema["enum"].([]any)
	if !ok {
		t.Fatalf("schema has no enum: %#v", schema)
	}
	if len(values) != len(names) {
		t.Fatalf("enum length mismatch: got %v want %v", values, names)
	}
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		name, ok := value.(string)
		if !ok {
			t.Fatalf("enum value is not string: %#v", value)
		}
		seen[name] = true
	}
	for _, name := range names {
		if !seen[name] {
			t.Fatalf("enum value %q not found in %v", name, values)
		}
	}
}

func assertType(t *testing.T, schema map[string]any, want string) {
	t.Helper()
	got, ok := schema["type"].(string)
	if !ok || got != want {
		t.Fatalf("type mismatch: got %#v want %q in %#v", schema["type"], want, schema)
	}
}
