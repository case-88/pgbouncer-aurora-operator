package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
)

// fakeAPIServer 는 ConfigMap 하나와 Pod 하나만 아는 API server 다. watch 는 연결을 연 뒤 late 가 지나서야 사건을 보내고,
// Pod 읽기에는 응답하지 않는다. exists 가 거짓이면 ConfigMap Get 은 NotFound 다.
func fakeAPIServer(exists bool, late time.Duration) http.Handler {
	cm := func(rv, v string) *corev1.ConfigMap {
		return &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: "example-writer", Namespace: "db", ResourceVersion: rv},
			Data:       map[string]string{"k": v}}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/namespaces/db/configmaps/example-writer":
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(&metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
					Status: metav1.StatusFailure, Reason: metav1.StatusReasonNotFound, Code: http.StatusNotFound})
				return
			}
			_ = json.NewEncoder(w).Encode(cm("1", "early"))
		case r.URL.Path == "/api/v1/namespaces/db/configmaps" && r.URL.Query().Get("watch") == "true":
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			typ := map[string]watch.EventType{"": watch.Added, "1": watch.Modified}[r.URL.Query().Get("resourceVersion")]
			if typ != "" {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(late):
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"type": typ, "object": cm("2", "late")})
				w.(http.Flusher).Flush()
			}
			<-r.Context().Done()
		case r.URL.Path == "/api/v1/namespaces/db/pods/p":
			<-r.Context().Done() // 응답하지 않는다
		default:
			http.NotFound(w, r)
		}
	})
}

// watch 가 아닌 호출에는 rest.Config.Timeout 이 걸리고, ConfigMap watch 는 그 시간을 넘겨도 끊기지 않는다.
// 한 client 에 Timeout 을 걸면 http.Client.Timeout 이 watch 응답 본문 읽기까지 끊어, Timeout 뒤에 오는 사건을 받지 못한다.
func TestClientKubeTimeoutSparesWatch(t *testing.T) {
	t.Parallel()
	const timeout = 200 * time.Millisecond
	for name, exists := range map[string]bool{"configmap exists": true, "configmap not found yet": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(fakeAPIServer(exists, 3*timeout))
			defer srv.Close()
			k, err := newClientKube(&rest.Config{Host: srv.URL}, timeout, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			got := make(chan string, 16)
			done := make(chan error, 1)
			go func() {
				done <- k.WatchConfigMap(ctx, "db", "example-writer", func(d map[string]string) { got <- d["k"] })
			}()
			defer func() { cancel(); <-done }()
			deadline := time.After(5 * time.Second)
			for {
				select {
				case v := <-got:
					if v == "late" {
						return
					}
				case <-deadline:
					t.Fatalf("the event sent after the request timeout (%v) never arrived; the watch was cut", timeout)
				}
			}
		})
	}
	t.Run("non-watch call", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(fakeAPIServer(true, 0))
		defer func() { srv.CloseClientConnections(); srv.Close() }() // 끊지 않으면 Close 가 응답하지 않는 요청을 기다린다
		k, err := newClientKube(&rest.Config{Host: srv.URL}, timeout, nil)
		if err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() {
			_, err := k.GetPodAnnotations(context.Background(), "db", "p") // ctx 에 마감이 없다
			errc <- err
		}()
		select {
		case err := <-errc:
			if err == nil {
				t.Fatal("a call to an API server that never answers returned no error")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a non-watch call without a ctx deadline was not bounded by rest.Config.Timeout")
		}
	})
}
