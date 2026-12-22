package litestream

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/superfly/ltx"
)

func TestServer_AnOpenAfterTwoWritersSharedOnePrefixNumbersItsUploadsPastEveryFileInTheReplica(t *testing.T) {
	ctx := context.Background()
	histories := map[string]func(t *testing.T, old, taker *hostOnASharedPrefix){
		"the old holder is ahead when the new holder compacts": func(t *testing.T, old, taker *hostOnASharedPrefix) {
			old.writeAndSync(t, 1004)
			taker.writeAndSync(t, 2001)
			old.writeAndSync(t, 1005)
			old.writeAndSync(t, 1006)
			taker.writeAndSync(t, 2002)
			old.writeAndSync(t, 1007)
			old.writeAndSync(t, 1008)
			taker.compactEveryLevel(t)
		},
		"the new holder is ahead when the old holder compacts": func(t *testing.T, old, taker *hostOnASharedPrefix) {
			old.writeAndSync(t, 1004)
			for row := 2001; row <= 2005; row++ {
				taker.writeAndSync(t, row)
			}
			old.compactEveryLevel(t)
		},
		"the old holder holds its uploads back, compacts, then uploads": func(t *testing.T, old, taker *hostOnASharedPrefix) {
			for row := 1004; row <= 1008; row++ {
				old.write(t, row)
				if err := old.db().Sync(ctx); err != nil {
					t.Logf("%s: local sync of row %d: %v", old.name, row, err)
				}
			}
			taker.writeAndSync(t, 2001)
			taker.writeAndSync(t, 2002)
			if compacted, err := old.db().Compact(ctx, 1); err != nil {
				t.Logf("%s: compact into level 1: %v", old.name, err)
			} else {
				t.Logf("%s: compacted level 1 through %s", old.name, compacted.MaxTXID)
			}
			if err := old.db().Replica.Sync(ctx); err != nil {
				t.Logf("%s: held-back upload: %v", old.name, err)
			}
			old.logPosition(t, "after its held-back upload")
			taker.compactEveryLevel(t)
		},
	}
	openers := []string{
		"a new host that names the position it restored",
		"a new host that names no position",
		"the new holder closed and attached again at its own last upload",
	}
	for history, write := range histories {
		for _, opener := range openers {
			t.Run(history+"/"+opener, func(t *testing.T) {
				dir := t.TempDir()
				replicaDir := filepath.Join(dir, "replica")
				old := newHostOnASharedPrefix(t, "old holder", filepath.Join(dir, "old", "db"), replicaDir)
				old.create(t)
				old.attach(t, 0)
				for row := 1001; row <= 1003; row++ {
					old.writeAndSync(t, row)
				}
				if snapshot, err := old.db().Snapshot(ctx); err != nil {
					t.Fatalf("the old holder's snapshot: %v", err)
				} else {
					t.Logf("old holder: snapshot through %s", snapshot.MaxTXID)
				}

				taker := newHostOnASharedPrefix(t, "new holder", filepath.Join(dir, "taker", "db"), replicaDir)
				taken, err := taker.restore(ctx)
				if err != nil {
					t.Fatalf("the new holder's restore of the replica head: %v", err)
				}
				taker.attach(t, uint64(taken))
				taker.sync(t)

				write(t, old, taker)
				shared := filesOnASharedPrefix(t, replicaDir)
				t.Logf("replica after both writers and the compaction: %s", shared)
				for level := 1; level < SnapshotLevel; level++ {
					if shared.end(level) > shared.end(0) {
						t.Errorf("level %d ends at %s past level 0 at %s, the shape an open that skips levels 1 to 8 misreads", level, shared.end(level), shared.end(0))
					}
				}

				reader := taker
				row := 2999
				switch opener {
				case "the new holder closed and attached again at its own last upload":
					taker.detach(t)
					taker.attach(t, taker.replicated)
				default:
					reader = newHostOnASharedPrefix(t, "third host", filepath.Join(dir, "third", "db"), replicaDir)
					row = 3001
					restored, err := reader.restore(ctx)
					if err != nil {
						t.Logf("third host: restore refused, so it starts from a copy of the new holder's file: %v", err)
						if _, err := taker.app.Exec(`VACUUM INTO ?`, reader.path); err != nil {
							t.Fatal(err)
						}
						restored = ltx.TXID(taker.replicated)
					}
					t.Logf("third host: restored through %s holding rows %s", restored, rowsIn(t, reader.path))
					named := uint64(restored)
					if opener == "a new host that names no position" {
						named = 0
					}
					reader.attach(t, named)
				}
				reader.uploadsAndRestores(t, nil, row)
			})
		}
	}
}

func TestServer_AnOpenAfterADeleteOnlyRepairNumbersItsUploadsPastEveryFileInTheReplica(t *testing.T) {
	ctx := context.Background()
	for _, opener := range []string{
		"a new host that names the position it restored",
		"a new host that names no position",
	} {
		t.Run(opener, func(t *testing.T) {
			dir := t.TempDir()
			replicaDir := filepath.Join(dir, "replica")
			writer := newHostOnASharedPrefix(t, "writer", filepath.Join(dir, "writer", "db"), replicaDir)
			writer.create(t)
			writer.attach(t, 0)
			var wrote []int
			for row := 1001; row <= 1010; row++ {
				writer.writeAndSync(t, row)
				wrote = append(wrote, row)
				if row != 1002 {
					continue
				}
				snapshot, err := writer.db().Snapshot(ctx)
				if err != nil {
					t.Fatalf("the writer's snapshot: %v", err)
				}
				t.Logf("writer: snapshot through %s", snapshot.MaxTXID)
			}
			compacted, err := writer.db().Compact(ctx, 1)
			if err != nil {
				t.Fatalf("compact into level 1: %v", err)
			}
			t.Logf("writer: compacted level 1 as %s-%s", compacted.MinTXID, compacted.MaxTXID)
			writer.detach(t)

			complete := filesOnASharedPrefix(t, replicaDir)
			t.Logf("replica before the repair: %s", complete)
			kept := complete.end(0) - 5
			for _, file := range complete[0] {
				if file.MaxTXID <= kept {
					continue
				}
				if err := os.Remove(LTXFilePath(replicaDir, 0, file.MinTXID, file.MaxTXID)); err != nil {
					t.Fatal(err)
				}
			}
			repaired := filesOnASharedPrefix(t, replicaDir)
			t.Logf("replica after the repair deleted level 0 past %s: %s", kept, repaired)
			if repaired.end(0) == 0 || repaired.end(1) <= repaired.end(0) || repaired.end(SnapshotLevel) >= repaired.end(1) {
				t.Fatalf("the fixture must leave an older level-0 file under a level-1 file no snapshot covers: %s", repaired)
			}

			reader := newHostOnASharedPrefix(t, "third host", filepath.Join(dir, "third", "db"), replicaDir)
			restored, err := reader.restore(ctx)
			if err != nil {
				t.Fatalf("the third host's restore of the repaired replica: %v", err)
			}
			t.Logf("third host: restored through %s holding rows %s", restored, rowsIn(t, reader.path))
			named := uint64(restored)
			if opener == "a new host that names no position" {
				named = 0
			}
			reader.attach(t, named)
			reader.uploadsAndRestores(t, wrote, 3001, 3002, 3003)
		})
	}
}

type hostOnASharedPrefix struct {
	name, path, replicaDir string
	server                 *Server
	app                    *sql.DB
	replicated             uint64
}

func newHostOnASharedPrefix(t *testing.T, name, path, replicaDir string) *hostOnASharedPrefix {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	host := &hostOnASharedPrefix{
		name:       name,
		path:       path,
		replicaDir: replicaDir,
		server:     NewServer(NewStore(nil, CompactionLevels{{Level: 0}})),
	}
	t.Cleanup(func() {
		if host.app != nil {
			_ = host.app.Close()
		}
		_ = host.server.store.UnregisterDB(context.Background(), path)
	})
	return host
}

func (h *hostOnASharedPrefix) create(t *testing.T) {
	t.Helper()
	seed, err := sql.Open("sqlite", h.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(`CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
}

func (h *hostOnASharedPrefix) uploadsAndRestores(t *testing.T, held []int, rows ...int) {
	t.Helper()
	before := filesOnASharedPrefix(t, h.replicaDir)
	h.logPosition(t, "after it attached")
	h.sync(t)
	h.logPosition(t, "after its first sync")
	for _, row := range rows {
		if written := h.writeAndSync(t, row); written <= uint64(before.newest()) {
			t.Errorf("%s uploaded row %d as transaction %d, inside history the replica already held through %s", h.name, row, written, before.newest())
		}
	}
	t.Logf("replica after %s uploaded rows %v: %s", h.name, rows, filesOnASharedPrefix(t, h.replicaDir))

	final := newHostOnASharedPrefix(t, "final restore", filepath.Join(filepath.Dir(h.replicaDir), "final", "db"), h.replicaDir)
	restored, err := final.restore(context.Background())
	if err != nil {
		t.Errorf("the final restore refused: %v", err)
		return
	}
	found := rowsIn(t, final.path)
	t.Logf("final restore through %s holds rows %s", restored, found)
	for _, row := range append(held, rows...) {
		if !strings.Contains(found, fmt.Sprint(row)) {
			t.Errorf("the final restore holds rows %s without row %d", found, row)
		}
	}
}

func (h *hostOnASharedPrefix) restore(ctx context.Context) (ltx.TXID, error) {
	client, err := NewReplicaClientFromURL("file://" + h.replicaDir)
	if err != nil {
		return 0, err
	}
	opt := NewRestoreOptions()
	opt.OutputPath = h.path
	return NewReplicaWithClient(nil, client).RestoreWithTXID(ctx, opt)
}

func (h *hostOnASharedPrefix) attach(t *testing.T, replicated uint64) {
	t.Helper()
	body := fmt.Sprintf(`{"path": %q, "replica_url": %q, "replicated_txid": %d}`, h.path, "file://"+h.replicaDir, replicated)
	rec := httptest.NewRecorder()
	h.server.handleRegisterDriven(rec, httptest.NewRequest(http.MethodPost, "/register-driven", strings.NewReader(body)))
	t.Logf("%s: attached naming position %d, status %d: %s", h.name, replicated, rec.Code, strings.TrimSpace(rec.Body.String()))
	if rec.Code != http.StatusOK {
		t.Fatalf("%s could not attach", h.name)
	}
}

func (h *hostOnASharedPrefix) detach(t *testing.T) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.server.handleUnregister(rec, httptest.NewRequest(http.MethodPost, "/unregister", strings.NewReader(fmt.Sprintf(`{"path": %q}`, h.path))))
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: unregister status=%d body=%s, want 200", h.name, rec.Code, rec.Body)
	}
}

func (h *hostOnASharedPrefix) db() *DB {
	return h.server.store.FindDB(h.path)
}

func (h *hostOnASharedPrefix) write(t *testing.T, row int) {
	t.Helper()
	if h.app == nil {
		app, err := sql.Open("sqlite", h.path)
		if err != nil {
			t.Fatal(err)
		}
		h.app = app
	}
	if _, err := h.app.Exec(`INSERT INTO t VALUES (?)`, row); err != nil {
		t.Fatalf("%s: write row %d: %v", h.name, row, err)
	}
}

func (h *hostOnASharedPrefix) sync(t *testing.T) uint64 {
	t.Helper()
	code, synced := syncThrough(t, h.server, fmt.Sprintf(`{"path": %q, "wait": true, "timeout": 20}`, h.path))
	t.Logf("%s: sync status %d, at transaction %d, replicated through %d", h.name, code, synced.TXID, synced.ReplicatedTXID)
	if code == http.StatusOK {
		h.replicated = synced.ReplicatedTXID
	}
	return synced.TXID
}

func (h *hostOnASharedPrefix) writeAndSync(t *testing.T, row int) uint64 {
	t.Helper()
	h.write(t, row)
	t.Logf("%s: wrote row %d", h.name, row)
	return h.sync(t)
}

func (h *hostOnASharedPrefix) compactEveryLevel(t *testing.T) {
	t.Helper()
	for level := 1; level < SnapshotLevel; level++ {
		compacted, err := h.db().Compact(context.Background(), level)
		if err != nil {
			t.Logf("%s: compact into level %d: %v", h.name, level, err)
			continue
		}
		t.Logf("%s: compacted level %d as %s-%s", h.name, level, compacted.MinTXID, compacted.MaxTXID)
	}
}

func (h *hostOnASharedPrefix) logPosition(t *testing.T, when string) {
	t.Helper()
	pos, err := h.db().Pos()
	t.Logf("%s: local position %s, replica position %s %s (err=%v)", h.name, pos.TXID, h.db().Replica.Pos().TXID, when, err)
}

type sharedPrefixFile struct {
	MinTXID, MaxTXID ltx.TXID
	Size             int64
}

type sharedPrefixFiles map[int][]sharedPrefixFile

func filesOnASharedPrefix(t *testing.T, replicaDir string) sharedPrefixFiles {
	t.Helper()
	client, err := NewReplicaClientFromURL("file://" + replicaDir)
	if err != nil {
		t.Fatal(err)
	}
	files := sharedPrefixFiles{}
	for level := 0; level <= SnapshotLevel; level++ {
		itr, err := client.LTXFiles(context.Background(), level, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		for itr.Next() {
			item := itr.Item()
			files[level] = append(files[level], sharedPrefixFile{MinTXID: item.MinTXID, MaxTXID: item.MaxTXID, Size: item.Size})
		}
		if err := itr.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return files
}

func (f sharedPrefixFiles) end(level int) ltx.TXID {
	var end ltx.TXID
	for _, file := range f[level] {
		end = max(end, file.MaxTXID)
	}
	return end
}

func (f sharedPrefixFiles) newest() ltx.TXID {
	var newest ltx.TXID
	for level := range f {
		newest = max(newest, f.end(level))
	}
	return newest
}

func (f sharedPrefixFiles) String() string {
	var b strings.Builder
	for level := 0; level <= SnapshotLevel; level++ {
		if len(f[level]) == 0 {
			continue
		}
		fmt.Fprintf(&b, " L%d[", level)
		for i, file := range f[level] {
			if i > 0 {
				b.WriteByte(' ')
			}
			fmt.Fprintf(&b, "%d-%d:%db", uint64(file.MinTXID), uint64(file.MaxTXID), file.Size)
		}
		b.WriteByte(']')
	}
	return b.String()
}

func rowsIn(t *testing.T, path string) string {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var rows sql.NullString
	if err := db.QueryRow(`SELECT group_concat(id, ' ') FROM (SELECT id FROM t ORDER BY id)`).Scan(&rows); err != nil {
		return fmt.Sprintf("unreadable (%v)", err)
	}
	return "[" + rows.String + "]"
}
