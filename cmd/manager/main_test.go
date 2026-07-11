package main

import (
	"net/http"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/statuspage"
)

func TestManagerCacheOptionsRestrictsNamespace(t *testing.T) {
	options := managerCacheOptions("pgbouncer-aurora", time.Minute)
	if _, ok := options.DefaultNamespaces["pgbouncer-aurora"]; !ok || len(options.DefaultNamespaces) != 1 {
		t.Fatalf("watch namespace should restrict cache namespace: %#v", options.DefaultNamespaces)
	}
	if options.SyncPeriod == nil || *options.SyncPeriod != time.Minute {
		t.Fatalf("sync period mismatch: %#v", options.SyncPeriod)
	}
	podOptions, ok := podCacheOptions(options.ByObject)
	if !ok || !podOptions.Label.Matches(labels.Set{render.LabelManagedBy: render.ManagedByValue}) {
		t.Fatalf("pod cache label selector missing: %#v", options.ByObject)
	}
}

func TestKubernetesAPITimeoutConfigCopiesConfig(t *testing.T) {
	config := &rest.Config{Host: "https://kubernetes.example"}
	got := kubernetesAPITimeoutConfig(config, 10*time.Second)
	if got == config {
		t.Fatalf("timeout config should be copied")
	}
	if config.Timeout != 0 {
		t.Fatalf("original manager config should not be mutated: %s", config.Timeout)
	}
	if got.Timeout != 10*time.Second || got.Host != config.Host {
		t.Fatalf("timeout config mismatch: %#v", got)
	}
	if got := kubernetesAPITimeoutConfig(config, 0); got != config {
		t.Fatalf("non-positive timeout should preserve original config")
	}
}

func TestClientOptionsWithKubernetesAPITimeoutUsesDedicatedHTTPClient(t *testing.T) {
	config := &rest.Config{Host: "https://kubernetes.example"}
	existingHTTPClient := &http.Client{Timeout: time.Minute}
	gotConfig, gotOptions, err := clientOptionsWithKubernetesAPITimeout(config, client.Options{HTTPClient: existingHTTPClient}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if gotConfig == config {
		t.Fatalf("client config should be copied")
	}
	if config.Timeout != 0 {
		t.Fatalf("original manager config should not be mutated: %s", config.Timeout)
	}
	if gotConfig.Timeout != 10*time.Second {
		t.Fatalf("client config timeout mismatch: %s", gotConfig.Timeout)
	}
	if gotOptions.HTTPClient == nil || gotOptions.HTTPClient == existingHTTPClient || gotOptions.HTTPClient.Timeout != 10*time.Second {
		t.Fatalf("dedicated HTTP client timeout mismatch: %#v", gotOptions.HTTPClient)
	}
	gotConfig, gotOptions, err = clientOptionsWithKubernetesAPITimeout(config, client.Options{HTTPClient: existingHTTPClient}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if gotConfig != config || gotOptions.HTTPClient != existingHTTPClient {
		t.Fatalf("non-positive timeout should preserve inputs")
	}
}

func TestEffectiveWatchNamespacePrefersFlagThenEnv(t *testing.T) {
	t.Setenv("WATCH_NAMESPACE", "env-ns")
	if got := effectiveWatchNamespace(" flag-ns "); got != "flag-ns" {
		t.Fatalf("flag namespace should win: %q", got)
	}
	if got := effectiveWatchNamespace(""); got != "env-ns" {
		t.Fatalf("env namespace should be used: %q", got)
	}
}

func TestEffectiveWatchNamesPrefersFlagsThenEnv(t *testing.T) {
	t.Setenv("WATCH_NAMES", "env-a, env-b")
	if got := effectiveWatchNames(" flag-a, flag-b ", true); got != "flag-a,flag-b" {
		t.Fatalf("watch-names flag should win: %q", got)
	}
	if got := effectiveWatchNames("", true); got != "*" {
		t.Fatalf("explicit empty watch-names flag should watch all: %q", got)
	}
	if got := effectiveWatchNames("", false); got != "env-a,env-b" {
		t.Fatalf("WATCH_NAMES env should be used: %q", got)
	}
	t.Setenv("WATCH_NAMES", "")
	if got := effectiveWatchNames("", false); got != "*" {
		t.Fatalf("empty watch names should watch all: %q", got)
	}
	if got := effectiveWatchNames(" * ", true); got != "*" {
		t.Fatalf("star should be preserved: %q", got)
	}
}

func TestNormalizeWatchNames(t *testing.T) {
	if got := normalizeWatchNames(" db-a, db-b ,, db-a "); got != "db-a,db-b" {
		t.Fatalf("normalized watch names = %q", got)
	}
	if got := normalizeWatchNames("db-a,*"); got != "*" {
		t.Fatalf("star should watch all: %q", got)
	}
}

func TestWatchNameListFlagAppendsRepeatedValues(t *testing.T) {
	var flag watchNameListFlag
	if err := flag.Set("db-a, db-b"); err != nil {
		t.Fatal(err)
	}
	if !flag.IsSet() {
		t.Fatal("watch names flag should be marked as set")
	}
	if err := flag.Set("db-c"); err != nil {
		t.Fatal(err)
	}
	if got := flag.String(); got != "db-a,db-b,db-c" {
		t.Fatalf("watch names flag = %q", got)
	}
	if err := flag.Set("*"); err != nil {
		t.Fatal(err)
	}
	if got := flag.String(); got != "*" {
		t.Fatalf("star should replace watch names: %q", got)
	}
}

func TestWatchNameListFlagExplicitEmptyOverridesEnv(t *testing.T) {
	t.Setenv("WATCH_NAMES", "env-a")
	var flag watchNameListFlag
	if err := flag.Set(""); err != nil {
		t.Fatal(err)
	}
	if !flag.IsSet() {
		t.Fatal("empty watch names flag should be marked as set")
	}
	if got := effectiveWatchNames(flag.String(), flag.IsSet()); got != "*" {
		t.Fatalf("explicit empty watch names should watch all: %q", got)
	}
}

func TestValidateWatchNamespace(t *testing.T) {
	for _, namespace := range []string{"", "a,b"} {
		if err := validateWatchNamespace(namespace); err == nil {
			t.Fatalf("namespace %q should be invalid", namespace)
		}
	}
	if err := validateWatchNamespace("db-pgbouncer"); err != nil {
		t.Fatalf("namespace should be valid: %v", err)
	}
}

func TestEffectiveDurationPrefersFlagThenEnvThenDefault(t *testing.T) {
	t.Setenv("RESYNC_PERIOD", "30s")
	if got, err := effectiveDuration(5*time.Second, "RESYNC_PERIOD", time.Minute); err != nil || got != 5*time.Second {
		t.Fatalf("flag duration should win: got=%s err=%v", got, err)
	}
	if got, err := effectiveDuration(0, "RESYNC_PERIOD", time.Minute); err != nil || got != 30*time.Second {
		t.Fatalf("env duration should be used: got=%s err=%v", got, err)
	}
	t.Setenv("RESYNC_PERIOD", "")
	if got, err := effectiveDuration(0, "RESYNC_PERIOD", time.Minute); err != nil || got != time.Minute {
		t.Fatalf("default duration should be used: got=%s err=%v", got, err)
	}
}

func TestEffectiveKubernetesAPITimeoutDefault(t *testing.T) {
	t.Setenv("K8S_API_TIMEOUT", "")
	if got, err := effectiveDuration(0, "K8S_API_TIMEOUT", defaultKubernetesAPITimeout); err != nil || got != 10*time.Second {
		t.Fatalf("default Kubernetes API timeout should be used: got=%s err=%v", got, err)
	}
}

func TestEffectiveDurationRejectsInvalidEnv(t *testing.T) {
	t.Setenv("RESYNC_PERIOD", "nope")
	if _, err := effectiveDuration(0, "RESYNC_PERIOD", time.Minute); err == nil {
		t.Fatalf("invalid env duration should fail")
	}
	t.Setenv("RESYNC_PERIOD", "0s")
	if _, err := effectiveDuration(0, "RESYNC_PERIOD", time.Minute); err == nil {
		t.Fatalf("non-positive env duration should fail")
	}
}

func TestEffectiveStatusRefreshMinIntervalClampsTooSmallValues(t *testing.T) {
	t.Setenv("STATUS_REFRESH_MIN_INTERVAL", "1s")
	if got, err := effectiveStatusRefreshMinInterval(0); err != nil || got != statuspage.HardRefreshMinInterval {
		t.Fatalf("env duration should be clamped: got=%s err=%v", got, err)
	}
	if got, err := effectiveStatusRefreshMinInterval(time.Second); err != nil || got != statuspage.HardRefreshMinInterval {
		t.Fatalf("flag duration should be clamped: got=%s err=%v", got, err)
	}
	t.Setenv("STATUS_REFRESH_MIN_INTERVAL", "30s")
	if got, err := effectiveStatusRefreshMinInterval(0); err != nil || got != 30*time.Second {
		t.Fatalf("larger env duration should be preserved: got=%s err=%v", got, err)
	}
}

func TestEffectiveRDSMetadataRefreshIntervalClampsTooSmallValues(t *testing.T) {
	t.Setenv("RDS_METADATA_REFRESH_INTERVAL", "1s")
	if got, err := effectiveRDSMetadataRefreshInterval(0); err != nil || got != minRDSMetadataRefresh {
		t.Fatalf("env duration should be clamped: got=%s err=%v", got, err)
	}
	if got, err := effectiveRDSMetadataRefreshInterval(time.Second); err != nil || got != minRDSMetadataRefresh {
		t.Fatalf("flag duration should be clamped: got=%s err=%v", got, err)
	}
	t.Setenv("RDS_METADATA_REFRESH_INTERVAL", "30s")
	if got, err := effectiveRDSMetadataRefreshInterval(0); err != nil || got != 30*time.Second {
		t.Fatalf("larger env duration should be preserved: got=%s err=%v", got, err)
	}
	t.Setenv("RDS_METADATA_REFRESH_INTERVAL", "")
	if got, err := effectiveRDSMetadataRefreshInterval(0); err != nil || got != defaultRDSMetadataRefresh {
		t.Fatalf("default duration should be used: got=%s err=%v", got, err)
	}
}

func TestEffectiveBlueGreenMetadataRefreshInterval(t *testing.T) {
	t.Setenv("BLUE_GREEN_METADATA_REFRESH_INTERVAL", "")
	if got, err := effectiveBlueGreenMetadataRefreshInterval(0); err != nil || got != 5*time.Minute {
		t.Fatalf("default Blue/Green interval: got=%s err=%v", got, err)
	}
	t.Setenv("BLUE_GREEN_METADATA_REFRESH_INTERVAL", "30s")
	if got, err := effectiveBlueGreenMetadataRefreshInterval(0); err != nil || got != 30*time.Second {
		t.Fatalf("env Blue/Green interval: got=%s err=%v", got, err)
	}
	if got, err := effectiveBlueGreenMetadataRefreshInterval(2 * time.Second); err != nil || got != minRDSMetadataRefresh {
		t.Fatalf("clamped flag Blue/Green interval: got=%s err=%v", got, err)
	}
}

func TestRDSMetadataCacheTTLLongerThanRefreshInterval(t *testing.T) {
	if got := rdsMetadataCacheTTL(10 * time.Second); got != minRDSMetadataCacheTTL {
		t.Fatalf("small refresh interval should use cache TTL floor: %s", got)
	}
	if got := rdsMetadataCacheTTL(10 * time.Minute); got != 30*time.Minute {
		t.Fatalf("large refresh interval should keep cache longer than refresh: %s", got)
	}
}

func TestEffectiveStatusRecentWindowClampsValues(t *testing.T) {
	t.Setenv("STATUS_RECENT_WINDOW", "30s")
	if got, err := effectiveStatusRecentWindow(0); err != nil || got != statuspage.MinRecentWindow {
		t.Fatalf("small env duration should be clamped: got=%s err=%v", got, err)
	}
	if got, err := effectiveStatusRecentWindow(30 * time.Second); err != nil || got != statuspage.MinRecentWindow {
		t.Fatalf("small flag duration should be clamped: got=%s err=%v", got, err)
	}
	t.Setenv("STATUS_RECENT_WINDOW", "15m")
	if got, err := effectiveStatusRecentWindow(0); err != nil || got != 15*time.Minute {
		t.Fatalf("env duration should be preserved: got=%s err=%v", got, err)
	}
	if got, err := effectiveStatusRecentWindow(48 * time.Hour); err != nil || got != statuspage.MaxRecentWindow {
		t.Fatalf("large flag duration should be clamped: got=%s err=%v", got, err)
	}
	t.Setenv("STATUS_RECENT_WINDOW", "")
	if got, err := effectiveStatusRecentWindow(0); err != nil || got != statuspage.DefaultRecentWindow {
		t.Fatalf("default duration should be used: got=%s err=%v", got, err)
	}
}

func TestEffectiveFloatPrefersFlagThenEnvThenDefault(t *testing.T) {
	t.Setenv("AWS_API_QPS", "3.5")
	if got, err := effectiveFloat(1.5, "AWS_API_QPS", 2); err != nil || got != 1.5 {
		t.Fatalf("flag float should win: got=%v err=%v", got, err)
	}
	if got, err := effectiveFloat(0, "AWS_API_QPS", 2); err != nil || got != 3.5 {
		t.Fatalf("env float should be used: got=%v err=%v", got, err)
	}
	t.Setenv("AWS_API_QPS", "")
	if got, err := effectiveFloat(0, "AWS_API_QPS", 2); err != nil || got != 2 {
		t.Fatalf("default float should be used: got=%v err=%v", got, err)
	}
}

func TestEffectiveIntPrefersFlagThenEnvThenDefault(t *testing.T) {
	t.Setenv("AWS_API_BURST", "7")
	if got, err := effectiveInt(3, "AWS_API_BURST", 5); err != nil || got != 3 {
		t.Fatalf("flag int should win: got=%v err=%v", got, err)
	}
	if got, err := effectiveInt(0, "AWS_API_BURST", 5); err != nil || got != 7 {
		t.Fatalf("env int should be used: got=%v err=%v", got, err)
	}
	t.Setenv("AWS_API_BURST", "")
	if got, err := effectiveInt(0, "AWS_API_BURST", 5); err != nil || got != 5 {
		t.Fatalf("default int should be used: got=%v err=%v", got, err)
	}
}

func podCacheOptions(byObject map[client.Object]cache.ByObject) (cache.ByObject, bool) {
	for object, options := range byObject {
		if _, ok := object.(*corev1.Pod); ok {
			return options, true
		}
	}
	return cache.ByObject{}, false
}
