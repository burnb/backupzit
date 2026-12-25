package backend

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

func TestGlacierRetrievalExplicit(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "HEAD":
			w.Header().Set("Content-Length", "123")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("x-amz-storage-class", "GLACIER")
			if strings.HasSuffix(r.URL.Path, "pending") {
				w.Header().Set("x-amz-restore", `ongoing-request="true"`)
			}
			if strings.HasSuffix(r.URL.Path, "restored") {
				w.Header().Set("x-amz-restore", `ongoing-request="false", expiry-date="Wed, 21 Oct 2037 07:28:00 GMT"`)
			}
		case "POST":
			b, _ := io.ReadAll(r.Body)
			if !r.URL.Query().Has("restore") || !strings.Contains(string(b), "<Days>3</Days>") {
				t.Errorf("invalid restore %s %s", r.URL, b)
			}
			posts.Add(1)
			w.WriteHeader(202)
		default:
			t.Errorf("unexpected %s", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer srv.Close()
	client, e := minio.New(strings.TrimPrefix(srv.URL, "http://"), &minio.Options{Region: "fr-par", Creds: credentials.NewStaticV4("k", "s", "")})
	if e != nil {
		t.Fatal(e)
	}
	b := &S3{client: client, bucket: "archive"}
	for _, c := range []struct {
		name    string
		request bool
		want    string
		count   int32
	}{{"original", false, "archived", 0}, {"pending", true, "pending", 0}, {"restored", true, "ready", 0}, {"original", true, "pending", 1}} {
		got, n, e := ArchiveState(context.Background(), b, c.name, c.request, 3)
		if e != nil || n != 123 || got != c.want || posts.Load() != c.count {
			t.Fatal(c, got, n, e, posts.Load())
		}
	}
}
