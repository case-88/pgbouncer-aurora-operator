package main

import (
	"context"
	"os"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
)

// informer 는 우리 label 이 붙은 객체만 담고, Secret 은 label 없이도 담되 managedFields 를 뺀다.
func TestCacheOptionsKeepOnlyOurObjects(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = env.Stop() }()
	scheme := k8sruntime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	direct, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ours := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "ours", Namespace: "default", Labels: map[string]string{apply.LabelName: apply.AppName}}}
	theirs := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "theirs", Namespace: "default"}}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "creds", Namespace: "default"}, StringData: map[string]string{"discovery_username": "u"}}
	for _, o := range []client.Object{ours, theirs, secret} {
		if err := direct.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}

	opts := cacheOptions("")
	opts.Scheme = scheme
	c, err := ctrlcache.New(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = c.Start(ctx) }()
	if !c.WaitForCacheSync(ctx) {
		t.Fatal("cache did not start")
	}
	var cms corev1.ConfigMapList
	if err := c.List(ctx, &cms, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	if len(cms.Items) != 1 || cms.Items[0].Name != "ours" {
		names := []string{}
		for _, i := range cms.Items {
			names = append(names, i.Name)
		}
		t.Fatalf("cached config maps = %v, want only ours", names)
	}
	var got corev1.Secret
	if err := c.Get(ctx, client.ObjectKeyFromObject(secret), &got); err != nil {
		t.Fatalf("an unlabelled secret must still be readable: %v", err)
	}
	if len(got.ManagedFields) != 0 {
		t.Fatalf("managedFields must be stripped: %d entries", len(got.ManagedFields))
	}
}
