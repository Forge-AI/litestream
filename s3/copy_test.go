package s3

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

func TestReplicaClient_CopyLTXFileCopiesInsideTheBucketInOneRequest(t *testing.T) {
	created := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPut || r.URL.Path != "/test-bucket/replica/0009/0000000000000001-0000000000000001.ltx" {
			t.Errorf("%s %s, want PUT of the level-9 key", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("X-Amz-Copy-Source"); got != "test-bucket/replica/0000/0000000000000001-0000000000000001.ltx" {
			t.Errorf("copy source %q, want the level-0 key", got)
		}
		if got := r.Header.Get("X-Amz-Metadata-Directive"); got != "REPLACE" {
			t.Errorf("metadata directive %q, want REPLACE", got)
		}
		if got := r.Header.Get("X-Amz-Meta-Litestream-Timestamp"); got != created.Format(time.RFC3339Nano) {
			t.Errorf("timestamp metadata %q, want %q", got, created.Format(time.RFC3339Nano))
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"e"</ETag><LastModified>2026-12-05T00:00:00.000Z</LastModified></CopyObjectResult>`)
	}))
	t.Cleanup(server.Close)
	client := NewReplicaClient()
	client.Bucket, client.Path, client.Region = "test-bucket", "replica", "us-east-1"
	client.Endpoint, client.ForcePathStyle = server.URL, true
	client.AccessKeyID, client.SecretAccessKey = "test-key", "test-secret"

	info, err := client.CopyLTXFile(t.Context(), &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1, Size: 587, CreatedAt: created}, 9)
	if err != nil {
		t.Fatal(err)
	}
	if info.Level != 9 || info.MinTXID != 1 || info.MaxTXID != 1 || info.Size != 587 || !info.CreatedAt.Equal(created) {
		t.Fatalf("copied %+v, want level 9 txid 1 of 587 bytes created %s", info, created)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("the copy made %d requests, want 1", n)
	}
}
