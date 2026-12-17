package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func watchEvent(w http.ResponseWriter, typ watch.EventType, obj any) {
	_ = json.NewEncoder(w).Encode(map[string]any{"type": typ, "object": obj})
	w.(http.Flusher).Flush()
}

func watchMap(rv, value string) *corev1.ConfigMap {
	return &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: "example-writer", Namespace: "db", ResourceVersion: rv},
		Data:       map[string]string{contract.CurrentKey: value}}
}

func syncBookmark(rv string) *corev1.ConfigMap {
	cm := watchMap(rv, "")
	cm.Annotations = map[string]string{metav1.InitialEventsAnnotationKey: "true"}
	return cm
}

// 초기 동기화 뒤 late가 지나야 다음 변경을 보낸다. Pod 읽기에는 응답하지 않는다.
func fakeAPIServer(exists bool, late time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/namespaces/db/configmaps" && r.URL.Query().Get("watch") == "true":
			typ := watch.Added
			if exists {
				watchEvent(w, watch.Added, watchMap("1", "early"))
				typ = watch.Modified
			}
			watchEvent(w, watch.Bookmark, syncBookmark("100"))
			select {
			case <-r.Context().Done():
				return
			case <-time.After(late):
			}
			watchEvent(w, typ, watchMap("101", "late"))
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
				done <- k.WatchConfigMap(ctx, "db", "example-writer", func(d map[string]string) { got <- d[contract.CurrentKey] })
			}()
			defer func() { cancel(); <-done }()
			deadline := time.After(5 * time.Second)
			first := ""
			if exists {
				first = "early"
			}
			for _, want := range []string{first, "late"} {
				select {
				case v := <-got:
					if v != want {
						t.Fatalf("got %q, want %q", v, want)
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

func TestConfigMapWatchResyncAfterExpiry(t *testing.T) {
	t.Parallel()
	var streams atomic.Int32
	gen := func(n int64) string { return string(encode(t, desired(n, contract.ApplyReload))) }
	first, missed, next := gen(1), gen(2), gen(3)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		q := r.URL.Query()
		if q.Get("watch") != "true" || q.Get("fieldSelector") != "metadata.name=example-writer" ||
			q.Get("resourceVersion") != "" || q.Get("sendInitialEvents") != "true" ||
			q.Get("resourceVersionMatch") != "NotOlderThan" || q.Get("allowWatchBookmarks") != "true" {
			t.Errorf("expected a consistent, name-scoped watch: %s", r.URL)
			http.Error(w, "invalid watch", http.StatusBadRequest)
			return
		}
		switch streams.Add(1) {
		case 1:
			watchEvent(w, watch.Added, watchMap("1", first))
			watchEvent(w, watch.Bookmark, syncBookmark("900"))
			watchEvent(w, watch.Error, metav1.Status{
				TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
				Status:   metav1.StatusFailure, Reason: metav1.StatusReasonExpired, Code: http.StatusGone,
			})
		case 2:
			// 연결이 끊긴 사이에 바뀐 세대는 새 watch의 초기 목록에서만 온다.
			watchEvent(w, watch.Added, watchMap("901", missed))
			watchEvent(w, watch.Bookmark, syncBookmark("1000"))
			watchEvent(w, watch.Bookmark, watchMap("1001", ""))
			return // EOF 뒤에는 ConfigMap이 사라졌다.
		default:
			watchEvent(w, watch.Bookmark, syncBookmark("1100"))
			watchEvent(w, watch.Added, watchMap("1101", next))
			watchEvent(w, watch.Deleted, watchMap("1102", next))
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	k, err := NewClientKube(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	f := newFixture(t, nil)
	want := []string{first, missed, "", next, ""}
	i := 0
	err = k.WatchConfigMap(ctx, "db", "example-writer", func(data map[string]string) {
		if i >= len(want) || data[contract.CurrentKey] != want[i] || (want[i] == "" && data != nil) {
			t.Fatalf("unexpected ConfigMap state at event %d", i)
		}
		if data != nil {
			if out := f.app.Apply(ctx, []byte(data[contract.CurrentKey])); out != OutcomeAcked {
				t.Fatalf("event %d was not applied: %v", i, out)
			}
		}
		i++
		if i == len(want) {
			cancel()
		}
	})
	ack, ok := f.app.Current()
	if err != nil || i != len(want) || !ok || ack.AppliedGeneration != 3 {
		t.Fatalf("events=%d ack=%v err=%v", i, ack, err)
	}
}
