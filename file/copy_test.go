package file_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/benbjohnson/litestream/file"
)

func TestReplicaClient_CopyLTXFileWritesTheSameBytesAtTheNewLevel(t *testing.T) {
	client := file.NewReplicaClient(t.TempDir())
	want := createLTXData(1, 1, []byte("pages"))
	first, err := client.WriteLTXFile(t.Context(), 0, 1, 1, bytes.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}

	copied, err := client.CopyLTXFile(t.Context(), first, 9)
	if err != nil {
		t.Fatal(err)
	}
	if copied.Level != 9 || copied.Size != first.Size || !copied.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("copied %+v, want level 9 with the first file's size and time %+v", copied, first)
	}
	rc, err := client.OpenLTXFile(t.Context(), 9, 1, 1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("the level-9 copy differs from the level-0 file")
	}
}
