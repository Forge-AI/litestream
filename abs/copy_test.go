package abs

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

func TestReplicaClient_CopyLTXFileCopiesInsideTheContainerInOneRequest(t *testing.T) {
	created := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodPut || r.URL.Path != "/test-container/replica/ltx/9/0000000000000001-0000000000000001.ltx" {
			t.Errorf("%s %s, want PUT of the level-9 blob", r.Method, r.URL.Path)
		}
		source, err := url.Parse(r.Header.Get("X-Ms-Copy-Source"))
		if err != nil || source.Path != "/test-container/replica/ltx/0/0000000000000001-0000000000000001.ltx" || source.RawQuery != "sv=2024-01-01" {
			t.Errorf("copy source %q, want the level-0 blob with the SAS", r.Header.Get("X-Ms-Copy-Source"))
		}
		if got := r.Header.Get("X-Ms-Meta-Litestreamtimestamp"); got != created.Format(time.RFC3339Nano) {
			t.Errorf("timestamp metadata %q, want %q", got, created.Format(time.RFC3339Nano))
		}
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(server.Close)
	client := NewReplicaClient()
	client.Bucket, client.Path = "test-container", "replica"
	client.Endpoint, client.SASToken = server.URL, "sv=2024-01-01"

	info, err := client.CopyLTXFile(t.Context(), &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1, Size: 587, CreatedAt: created}, 9)
	if err != nil {
		t.Fatal(err)
	}
	if info.Level != 9 || info.Size != 587 || !info.CreatedAt.Equal(created) {
		t.Fatalf("copied %+v, want level 9 of 587 bytes created %s", info, created)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("the copy made %d requests, want 1", n)
	}
}

func TestReplicaClient_CopyLTXFileIsUnavailableWithoutASAS(t *testing.T) {
	client := NewReplicaClient()
	client.Bucket, client.Path, client.AccountName, client.AccountKey = "test-container", "replica", "account", "a2V5"
	client.Endpoint = "http://127.0.0.1:1"
	if _, err := client.CopyLTXFile(t.Context(), &ltx.FileInfo{Level: 0, MinTXID: 1, MaxTXID: 1, Size: 587}, 9); !errors.Is(err, litestream.ErrLTXCopyUnavailable) {
		t.Fatalf("a shared-key client's copy returned %v, want %v", err, litestream.ErrLTXCopyUnavailable)
	}
}
