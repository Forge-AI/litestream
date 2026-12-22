package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/superfly/ltx"
)

func TestServer_DatabasesOpenedBySyncAloneDoNoWorkWhileIdle(t *testing.T) {
	lists := map[int]int64{}
	for _, n := range []int{1, 1000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var records atomic.Int64
				store := NewStore(nil, CompactionLevels{
					{Level: 0},
					{Level: 1, Interval: time.Minute},
					{Level: 2, Interval: time.Hour},
					{Level: 3, Interval: 24 * time.Hour},
				})
				store.Logger = slog.New(countedHandler{&records})
				store.L0Retention = 15 * time.Minute
				store.RetentionEnabled = false
				if err := store.Open(context.Background()); err != nil {
					t.Fatal(err)
				}
				server := NewServer(store)
				dir := t.TempDir()
				seeded := make([]*unregisteredDB, n)
				for i := range seeded {
					seeded[i] = seedUnregistered(t, dir, i)
				}
				if held := len(server.store.DBs()); held != 0 {
					t.Fatalf("the store holds %d of %d databases nobody synced, want none", held, n)
				}
				dbs := make([]*DB, n)
				for i, db := range seeded {
					db.mustSync(t, server, 0)
					dbs[i] = server.store.FindDB(db.path)
					lists[n] += db.client.lists.Load()
				}
				calls := func() (sum int64) {
					for _, db := range seeded {
						sum += db.client.calls.Load()
					}
					return sum
				}

				time.Sleep(48 * time.Hour)
				synctest.Wait()
				worked, called, logged := idleWork(dbs), calls(), records.Load()
				time.Sleep(72 * time.Hour)
				synctest.Wait()

				if idle := idleWork(dbs); idle != worked {
					t.Errorf("%d databases a sync opened went from %+v to %+v over three idle days, want no sync or checkpoint", n, worked, idle)
				}
				if idle := calls() - called; idle != 0 {
					t.Errorf("%d databases a sync opened made %d replica calls over three idle days, want none", n, idle)
				}
				if idle := records.Load() - logged; idle != 0 {
					t.Errorf("the store logged %d records over three idle days, want none: an idle database wakes nothing", idle)
				}
				if monitors := monitorGoroutines(t); monitors != 0 {
					t.Errorf("%d databases a sync opened run %d monitor goroutines, want none", n, monitors)
				}
				if err := store.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
	if lists[1000] != 1000*lists[1] {
		t.Errorf("1,000 databases listed their replicas %d times to open and one listed its replica %d times, want exactly 1,000 times as many", lists[1000], lists[1])
	}
}

func TestServer_ASyncOnAWrittenDatabaseUploadsOnlyThatWriteAndAnswersItsPosition(t *testing.T) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	db := seedUnregistered(t, t.TempDir(), 0)
	db.fill(t)
	opened := db.mustSync(t, server, 0)
	t.Cleanup(func() { _ = server.store.UnregisterDB(context.Background(), db.path) })
	app := db.write(t, 1)
	t.Cleanup(func() { _ = app.Close() })

	uploaded := db.client.writes.Load()
	written := db.mustSync(t, server, opened.ReplicatedTXID)
	if written.TXID != opened.TXID+1 {
		t.Fatalf("one write moved the database from txid %d to %d, want one transaction", opened.TXID, written.TXID)
	}
	if uploads := db.client.writes.Load() - uploaded; uploads != 1 {
		t.Fatalf("one write uploaded %d LTX files, want one", uploads)
	}
	if pages, size := db.uploadedPages(t, written.TXID); pages >= size {
		t.Fatalf("one write uploaded %d of the database's %d pages, a full snapshot", pages, size)
	}
}

func TestServer_ADatabaseClosedAndWrittenReopensOnItsNextSyncAtTheSamePosition(t *testing.T) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	db := seedUnregistered(t, t.TempDir(), 0)
	db.fill(t)
	opened := db.mustSync(t, server, 0)
	app := db.write(t, 1)
	t.Cleanup(func() { _ = app.Close() })
	closed := db.mustSync(t, server, opened.ReplicatedTXID)
	db.unregister(t, server)
	if _, err := app.Exec(`INSERT INTO t VALUES (2)`); err != nil {
		t.Fatal(err)
	}

	uploaded, whole := db.client.writes.Load(), db.client.wholeLevelZeroLists.Load()
	reopened := db.mustSync(t, server, closed.ReplicatedTXID)
	t.Cleanup(func() { _ = server.store.UnregisterDB(context.Background(), db.path) })
	if listed := db.client.wholeLevelZeroLists.Load() - whole; listed != 0 {
		t.Fatalf("the reopened database listed level 0 from its start %d times, want none: its position anchors the listing", listed)
	}
	if reopened.TXID != closed.TXID+1 {
		t.Fatalf("the reopened database answered txid %d after one write past %d, want the next transaction", reopened.TXID, closed.TXID)
	}
	if uploads := db.client.writes.Load() - uploaded; uploads != 1 {
		t.Fatalf("the reopened database uploaded %d LTX files for one write, want one and no snapshot", uploads)
	}
	if pages, size := db.uploadedPages(t, reopened.TXID); pages >= size {
		t.Fatalf("the write made while closed uploaded %d of the database's %d pages, a full snapshot", pages, size)
	}
}

func TestServer_ASyncThatOpensWithAHandoverClaimAnswersItsProof(t *testing.T) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	db, position := closedAtItsLastUpload(t, server, t.TempDir(), 0)
	code, claimed := syncThrough(t, server, db.claiming(position))
	t.Cleanup(func() { _ = server.store.UnregisterDB(context.Background(), db.path) })
	if code != http.StatusOK {
		t.Fatalf("status=%d, want 200", code)
	}
	if claimed.Handover == nil || !claimed.Handover.Continued || claimed.Handover.TXID != position {
		t.Fatalf("a claim at the copy's own position %d answered %+v, want it continued there", position, claimed.Handover)
	}
	if _, held := syncThrough(t, server, db.claiming(position)); held.Handover == nil || *held.Handover != *claimed.Handover {
		t.Fatalf("a sync naming the same claim on the open database answered %+v, want the proof %+v again", held.Handover, claimed.Handover)
	}
}

func TestServer_ADatabaseASyncOpenedCheckpointsOnceASyncLeavesItsWALPastTheThreshold(t *testing.T) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	seeded := seedUnregistered(t, t.TempDir(), 0)
	seeded.mustSync(t, server, 0)
	db := server.store.FindDB(seeded.path)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	app, err := sql.Open("sqlite", db.Path())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	synced := func(row int) work {
		t.Helper()
		if _, err := app.Exec(`INSERT INTO t VALUES (?)`, row); err != nil {
			t.Fatal(err)
		}
		if _, err := server.store.SyncDB(context.Background(), db.Path(), true, false); err != nil {
			t.Fatal(err)
		}
		return idleWork([]*DB{db})
	}
	before := idleWork([]*DB{db})
	under := synced(1)
	if under.passive != before.passive || under.truncate != before.truncate {
		t.Fatalf("a write synced under the WAL threshold went from %+v to %+v, want no checkpoint", before, under)
	}
	db.MinCheckpointPageN = 1
	past := synced(2)
	if past.passive != under.passive+1 || past.truncate != under.truncate {
		t.Fatalf("a write synced past the WAL threshold went from %+v to %+v, want one PASSIVE checkpoint and no TRUNCATE", under, past)
	}
	if _, err := server.store.SyncDB(context.Background(), db.Path(), true, false); err != nil {
		t.Fatal(err)
	}
	if idle := idleWork([]*DB{db}); idle.passive != past.passive || idle.truncate != past.truncate {
		t.Fatalf("a sync with nothing new went from %+v to %+v, want no checkpoint", past, idle)
	}
}

func TestServer_ASyncThatOpensAStoppedDatabaseTakesTheReplicaAndRetentionItNames(t *testing.T) {
	dir := t.TempDir()
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	seeded := seedUnregistered(t, dir, 0)
	seeded.mustSync(t, server, 0)
	stopped := server.store.FindDB(seeded.path)
	stop := httptest.NewRecorder()
	server.handleStop(stop, httptest.NewRequest(http.MethodPost, "/stop", strings.NewReader(fmt.Sprintf(`{"path": %q}`, seeded.path))))
	if stop.Code != http.StatusOK {
		t.Fatalf("stop status=%d body=%s, want 200", stop.Code, stop.Body)
	}
	if err := os.RemoveAll(stopped.MetaPath()); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(dir, "moved")
	code, _ := syncThrough(t, server, fmt.Sprintf(`{"path": %q, "replica_url": %q, "retention": false, "journal_size_limit": 0}`, seeded.path, "file://"+moved))
	db := server.store.FindDB(seeded.path)
	if code != http.StatusOK || db == stopped {
		t.Fatalf("status=%d, want the stopped database replaced by a fresh open", code)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	if db.RetentionEnabled {
		t.Fatal("the database took the store's retention over the false it opened with")
	}
	if db.JournalSizeLimit != 0 {
		t.Fatalf("journal size limit=%d, want the opened 0", db.JournalSizeLimit)
	}
	app := seeded.write(t, 1)
	t.Cleanup(func() { _ = app.Close() })
	if _, err := server.store.SyncDB(context.Background(), seeded.path, true, false); err != nil {
		t.Fatal(err)
	}
	if shipped, err := os.ReadDir(LTXLevelDir(moved, 0)); err != nil || len(shipped) == 0 {
		t.Fatalf("the moved replica holds %d files (%v), want the write shipped there", len(shipped), err)
	}
}

func TestServer_AWriteCheckpointedIntoAClosedDatabaseReachesTheReplicaOnItsNextSync(t *testing.T) {
	for name, checkpoint := range map[string]string{
		"a checkpoint that truncates the WAL":                              "TRUNCATE",
		"a passive checkpoint, then a write over the start of the old WAL": "PASSIVE",
	} {
		t.Run(name, func(t *testing.T) {
			server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
			db := seedUnregistered(t, t.TempDir(), 0)
			opened := db.mustSync(t, server, 0)
			app := db.write(t, 1)
			t.Cleanup(func() { _ = app.Close() })
			for row := 2; row <= 4; row++ {
				if _, err := app.Exec(`INSERT INTO t VALUES (?)`, row); err != nil {
					t.Fatal(err)
				}
			}
			closed := db.mustSync(t, server, opened.ReplicatedTXID)
			db.unregister(t, server)
			shipped := db.walEnd(t)

			if _, err := app.Exec(`CREATE TABLE written_while_closed AS SELECT 2 AS id`); err != nil {
				t.Fatal(err)
			}
			var busy, logged, checkpointed int
			if err := app.QueryRow(`PRAGMA wal_checkpoint(`+checkpoint+`)`).Scan(&busy, &logged, &checkpointed); err != nil || busy != 0 || checkpointed != logged {
				t.Fatalf("checkpoint busy=%d folded %d of %d frames err=%v, want the write folded into the database file", busy, checkpointed, logged, err)
			}
			if _, err := app.Exec(`INSERT INTO t VALUES (5)`); err != nil {
				t.Fatal(err)
			}
			restarted := db.walEnd(t)
			if restarted.Salt == shipped.Salt {
				t.Fatalf("the WAL kept salt %d across the checkpoint, want a new log", shipped.Salt)
			}
			if checkpoint == "PASSIVE" && restarted.Frames <= shipped.Frames {
				t.Fatalf("the WAL holds %d frames after the checkpoint and %d were shipped, want the new log written over the start of the old frames", restarted.Frames, shipped.Frames)
			}

			code, reopened := syncThrough(t, server, fmt.Sprintf(`{"path": %q, "replica_url": %q, "replicated_txid": %d, "retention": false, "wait": true}`, db.path, db.replica, closed.ReplicatedTXID))
			t.Cleanup(func() { _ = server.store.UnregisterDB(context.Background(), db.path) })
			if code != http.StatusOK || reopened.TXID == 0 || reopened.ReplicatedTXID != reopened.TXID {
				t.Fatalf("status=%d txid=%d replicated through %d, want the reopened database caught up", code, reopened.TXID, reopened.ReplicatedTXID)
			}

			options := NewRestoreOptions()
			options.OutputPath = filepath.Join(t.TempDir(), "restored")
			if err := NewReplicaWithClient(nil, db.client).Restore(context.Background(), options); err != nil {
				t.Fatal(err)
			}
			restored, err := sql.Open("sqlite", options.OutputPath)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restored.Close() })
			var id int
			if err := restored.QueryRow(`SELECT id FROM written_while_closed`).Scan(&id); err != nil || id != 2 {
				t.Fatalf("the replica restores id=%d err=%v from the table written and checkpointed while the database was closed, after a sync that answered caught up at txid %d, want 2", id, err, reopened.TXID)
			}
		})
	}
}

func TestServer_WritesAfterAnOpenOfAReplicaMissingItsNewestLevel0FilesAreRestored(t *testing.T) {
	for name, namesItsRestoredPosition := range map[string]bool{
		"the new host names the position it restored": true,
		"the new host names no position":              false,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			oldHost := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
			writer := seedUnregistered(t, dir, 0)
			uploaded := writer.mustSync(t, oldHost, 0)
			t.Cleanup(func() { _ = oldHost.store.UnregisterDB(context.Background(), writer.path) })
			for row := 1001; row <= 1010; row++ {
				app := writer.write(t, row)
				if err := app.Close(); err != nil {
					t.Fatal(err)
				}
				uploaded = writer.mustSync(t, oldHost, uploaded.ReplicatedTXID)
			}
			compacted, err := oldHost.store.FindDB(writer.path).Compact(ctx, 1)
			if err != nil || uint64(compacted.MaxTXID) != uploaded.TXID {
				t.Fatalf("level 1 compacted as %+v err=%v, want one file through transaction %d", compacted, err, uploaded.TXID)
			}
			writer.unregister(t, oldHost)
			for txid := uploaded.TXID - 4; txid <= uploaded.TXID; txid++ {
				if err := os.Remove(LTXFilePath(writer.replicaDir, 0, ltx.TXID(txid), ltx.TXID(txid))); err != nil {
					t.Fatalf("delete the level-0 file of transaction %d, as a delete-only repair does: %v", txid, err)
				}
			}

			reader := &unregisteredDB{path: filepath.Join(dir, "new-host-db"), replica: writer.replica, replicaDir: writer.replicaDir, client: writer.client}
			options := NewRestoreOptions()
			options.OutputPath = reader.path
			restored, err := NewReplicaWithClient(nil, writer.client).RestoreWithTXID(ctx, options)
			if err != nil || uint64(restored) != uploaded.TXID {
				t.Fatalf("the new host restored through transaction %d err=%v, want %d from the level-1 file", restored, err, uploaded.TXID)
			}
			named := uint64(restored)
			if !namesItsRestoredPosition {
				named = 0
			}
			newHost := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
			opened := reader.mustSync(t, newHost, named)
			t.Cleanup(func() { _ = newHost.store.UnregisterDB(context.Background(), reader.path) })
			for row := 3001; row <= 3003; row++ {
				app := reader.write(t, row)
				if err := app.Close(); err != nil {
					t.Fatal(err)
				}
				reader.mustSync(t, newHost, opened.ReplicatedTXID)
			}

			options.OutputPath = filepath.Join(dir, "restored-after")
			through, err := NewReplicaWithClient(nil, writer.client).RestoreWithTXID(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			final, err := sql.Open("sqlite", options.OutputPath)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = final.Close() })
			var fromTheOldHost, fromTheNewHost int
			if err := final.QueryRow(`SELECT sum(id <= 1010), sum(id >= 3001) FROM t`).Scan(&fromTheOldHost, &fromTheNewHost); err != nil || fromTheOldHost != 10 || fromTheNewHost != 3 {
				t.Fatalf("the replica restores through transaction %d with %d of the old host's 10 rows and %d of the new host's 3 err=%v, after the new host opened at transaction %d over a replica through %d, want every row", through, fromTheOldHost, fromTheNewHost, err, opened.TXID, uploaded.TXID)
			}
		})
	}
}

func TestServer_ASyncThatNamesNoReplicaOpensNothing(t *testing.T) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	db := seedUnregistered(t, t.TempDir(), 0)
	bare := fmt.Sprintf(`{"path": %q, "wait": true}`, db.path)
	if code, _ := syncThrough(t, server, bare); code != http.StatusNotFound {
		t.Fatalf("status=%d, want 404 for a database nobody opened", code)
	}
	if held := len(server.store.DBs()); held != 0 {
		t.Fatalf("a sync naming no replica left the store holding %d databases, want none", held)
	}

	db.mustSync(t, server, 0)
	t.Cleanup(func() { _ = server.store.UnregisterDB(context.Background(), db.path) })
	stop := httptest.NewRecorder()
	server.handleStop(stop, httptest.NewRequest(http.MethodPost, "/stop", strings.NewReader(fmt.Sprintf(`{"path": %q}`, db.path))))
	if stop.Code != http.StatusOK {
		t.Fatalf("stop status=%d body=%s, want 200", stop.Code, stop.Body)
	}
	if code, _ := syncThrough(t, server, bare); code != http.StatusConflict {
		t.Fatalf("status=%d, want 409 for a stopped database", code)
	}
}

func BenchmarkServer_SyncOpensAnUnregisteredDatabase(b *testing.B) {
	server := NewServer(NewStore(nil, CompactionLevels{{Level: 0}}))
	dir := b.TempDir()
	dbs := make([]*unregisteredDB, b.N)
	positions := make([]uint64, b.N)
	for i := range dbs {
		dbs[i], positions[i] = closedAtItsLastUpload(b, server, dir, i)
	}
	var lists, calls int64
	for _, db := range dbs {
		lists -= db.client.lists.Load()
		calls -= db.client.calls.Load()
	}
	b.ResetTimer()
	for i, db := range dbs {
		db.mustSync(b, server, positions[i])
	}
	b.StopTimer()
	for _, db := range dbs {
		lists += db.client.lists.Load()
		calls += db.client.calls.Load()
		if err := server.store.UnregisterDB(context.Background(), db.path); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(lists)/float64(b.N), "lists/op")
	b.ReportMetric(float64(calls)/float64(b.N), "replica-calls/op")
}

type unregisteredDB struct {
	path, replica, replicaDir string
	client                    *countedClient
}

var (
	countedReplicas   sync.Map
	countedReplicaSeq atomic.Int64
)

func init() {
	RegisterReplicaClientFactory("counted", func(_, host, _ string, _ url.Values, _ *url.Userinfo) (ReplicaClient, error) {
		client, ok := countedReplicas.Load(host)
		if !ok {
			return nil, fmt.Errorf("no counted replica %q", host)
		}
		return client.(*countedClient), nil
	})
}

func seedUnregistered(t testing.TB, dir string, i int) *unregisteredDB {
	t.Helper()
	db := &unregisteredDB{
		path:       filepath.Join(dir, fmt.Sprintf("db%d", i)),
		replicaDir: filepath.Join(dir, "replica", fmt.Sprint(i)),
	}
	create, err := sql.Open("sqlite", db.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.Exec(`CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := create.Close(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewReplicaClientFromURL("file://" + db.replicaDir)
	if err != nil {
		t.Fatal(err)
	}
	db.client = &countedClient{ReplicaClient: inner}
	host := fmt.Sprintf("r%d", countedReplicaSeq.Add(1))
	countedReplicas.Store(host, db.client)
	db.replica = "counted://" + host
	return db
}

func closedAtItsLastUpload(t testing.TB, server *Server, dir string, i int) (*unregisteredDB, uint64) {
	t.Helper()
	db := seedUnregistered(t, dir, i)
	opened := db.mustSync(t, server, 0)
	app := db.write(t, 1)
	uploaded := db.mustSync(t, server, opened.ReplicatedTXID)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	db.unregister(t, server)
	return db, uploaded.ReplicatedTXID
}

func (db *unregisteredDB) claiming(position uint64) string {
	return fmt.Sprintf(`{"path": %q, "replica_url": %q, "replicated_txid": %d, "handover_txid": %d, "retention": false, "wait": true}`, db.path, db.replica, position, position)
}

func (db *unregisteredDB) mustSync(t testing.TB, server *Server, replicated uint64) SyncResponse {
	t.Helper()
	body := fmt.Sprintf(`{"path": %q, "replica_url": %q, "replicated_txid": %d, "retention": false, "wait": true}`, db.path, db.replica, replicated)
	code, synced := syncThrough(t, server, body)
	if code != http.StatusOK {
		t.Fatalf("status=%d, want 200", code)
	}
	if synced.TXID == 0 || synced.ReplicatedTXID != synced.TXID {
		t.Fatalf("the sync answered txid %d replicated through %d, want everything written in the replica", synced.TXID, synced.ReplicatedTXID)
	}
	return synced
}

func (db *unregisteredDB) fill(t testing.TB) {
	t.Helper()
	filler, err := sql.Open("sqlite", db.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := filler.Exec(`CREATE TABLE filler AS SELECT randomblob(65536) AS body`); err != nil {
		t.Fatal(err)
	}
	if err := filler.Close(); err != nil {
		t.Fatal(err)
	}
}

func (db *unregisteredDB) uploadedPages(t testing.TB, txid uint64) (pages, size int) {
	t.Helper()
	f, err := os.Open(LTXFilePath(db.replicaDir, 0, ltx.TXID(txid), ltx.TXID(txid)))
	if err != nil {
		t.Fatalf("the replica holds no level-0 file for transaction %d alone: %v", txid, err)
	}
	defer f.Close()
	dec := ltx.NewDecoder(f)
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, dec.Header().PageSize)
	for {
		var hdr ltx.PageHeader
		if err := dec.DecodePage(&hdr, data); errors.Is(err, io.EOF) {
			return pages, int(dec.Header().Commit)
		} else if err != nil {
			t.Fatal(err)
		}
		pages++
	}
}

func (db *unregisteredDB) write(t testing.TB, row int) *sql.DB {
	t.Helper()
	app, err := sql.Open("sqlite", db.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := app.Exec(`INSERT INTO t VALUES (?)`, row); err != nil {
		t.Fatal(err)
	}
	return app
}

func (db *unregisteredDB) walEnd(t testing.TB) WALEnd {
	t.Helper()
	wal, err := os.ReadFile(db.path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	return WALEnd{
		Salt:   binary.BigEndian.Uint64(wal[16:]),
		Frames: uint32((len(wal) - WALHeaderSize) / (WALFrameHeaderSize + int(binary.BigEndian.Uint32(wal[8:])))),
	}
}

func (db *unregisteredDB) unregister(t testing.TB, server *Server) {
	t.Helper()
	rec := httptest.NewRecorder()
	server.handleUnregister(rec, httptest.NewRequest(http.MethodPost, "/unregister", strings.NewReader(fmt.Sprintf(`{"path": %q}`, db.path))))
	if rec.Code != http.StatusOK || server.store.FindDB(db.path) != nil {
		t.Fatalf("unregister status=%d body=%s, want the database closed and gone from the store", rec.Code, rec.Body)
	}
}

func syncThrough(t testing.TB, server *Server, body string) (int, SyncResponse) {
	t.Helper()
	rec := httptest.NewRecorder()
	server.handleSync(rec, httptest.NewRequest(http.MethodPost, "/sync", strings.NewReader(body)))
	var synced SyncResponse
	if rec.Code != http.StatusOK {
		t.Logf("sync answered %d: %s", rec.Code, rec.Body)
		return rec.Code, synced
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &synced); err != nil {
		t.Fatal(err)
	}
	return rec.Code, synced
}

func monitorGoroutines(t testing.TB) int {
	t.Helper()
	var stacks bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
		t.Fatal(err)
	}
	return strings.Count(stacks.String(), "litestream.(*DB).monitor(") + strings.Count(stacks.String(), "litestream.(*Replica).monitor(")
}

type work struct {
	syncs, passive, truncate float64
	replicated               time.Time
}

func idleWork(dbs []*DB) (w work) {
	for _, db := range dbs {
		w.syncs += testutil.ToFloat64(syncNCounterVec.WithLabelValues(db.Path()))
		w.passive += testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModePassive))
		w.truncate += testutil.ToFloat64(checkpointNCounterVec.WithLabelValues(db.Path(), CheckpointModeTruncate))
		if at := db.LastSuccessfulSyncAt(); at.After(w.replicated) {
			w.replicated = at
		}
	}
	return w
}
