package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

const walKept int64 = 64 << 10

func TestDB_APassiveCheckpointCutsTheWALBackToTheJournalSizeLimit(t *testing.T) {
	var logs bytes.Buffer
	db := openJournalLimitedDB(t, &logs)
	writer := openConn(t, db, 10*time.Second)
	growWALPastTheLimit(t, db, writer)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	before := walSalts(t, db)
	if err := db.Checkpoint(t.Context(), CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	if walSalts(t, db) == before {
		t.Fatal("the checkpoint left the wal unrestarted")
	}
	if size := walSize(t, db); size != walKept {
		t.Fatalf("the wal holds %d bytes after the restart's first commit, want the limit %d", size, walKept)
	}
	insertRows(t, writer, 1, 1)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if size := walSize(t, db); size != walKept {
		t.Fatalf("the wal holds %d bytes after the next commit, want the limit %d", size, walKept)
	}

	if copies := laneSnapshotTXIDs(t, &logs); !slices.Equal(copies, []uint64{1}) {
		t.Fatalf("full copies at txids %v, want only the first sync's", copies)
	}
	requireRestoredRows(t, db, writer)
}

func TestDB_ASyncThatWritesNothingAfterAShrinkingRestartKeepsTheLaneIncremental(t *testing.T) {
	var logs bytes.Buffer
	db := openJournalLimitedDB(t, &logs)
	writer := openConn(t, db, 10*time.Second)
	growWALPastTheLimit(t, db, writer)
	db.AddCuts([]Cut{cutAt(t, db, time.Now().Add(-time.Minute).UnixMilli())})
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	sealed := mustPos(t, db).TXID

	before := walSalts(t, db)
	if err := db.Checkpoint(t.Context(), CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	after := walSalts(t, db)
	if after == before {
		t.Fatal("the checkpoint left the wal unrestarted")
	}
	if size := walSize(t, db); size != walKept {
		t.Fatalf("the wal holds %d bytes after the restart, want the limit %d", size, walKept)
	}
	if pos := mustPos(t, db).TXID; pos != sealed {
		t.Fatalf("the sync after the restart landed txid %s, want none past %s while its frames wait for their cut", pos, sealed)
	}

	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	release := db.flushCuts()
	err := db.Sync(t.Context())
	release()
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(logs.Bytes(), []byte("wal truncated by another process")) {
		t.Fatalf("a sync read the shrunk wal as a foreign truncation:\n%s", logs.String())
	}
	if copies := laneSnapshotTXIDs(t, &logs); !slices.Equal(copies, []uint64{1}) {
		t.Fatalf("full copies at txids %v, want only the first sync's", copies)
	}
	headers := levelZeroAfter(t, db, sealed)
	if len(headers) != 1 {
		t.Fatalf("%d level-0 files after the restart, want the new log's one", len(headers))
	}
	if hdr := headers[0]; hdr.WALOffset != WALHeaderSize || [2]uint32{hdr.WALSalt1, hdr.WALSalt2} != after {
		t.Fatalf("the new log's first file starts at offset %d salts %d/%d, want offset %d salts %v", hdr.WALOffset, hdr.WALSalt1, hdr.WALSalt2, WALHeaderSize, after)
	}
	requireRestoredRows(t, db, writer)
}

func TestDB_AWriteAfterAParkShrinksTheWALAndTheNextLaneContinuesIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	server, err := sql.Open("sqlite", fmt.Sprintf("%s?_pragma=busy_timeout(5000)&_pragma=wal_autocheckpoint(0)&_pragma=journal_size_limit(%d)", path, walKept))
	if err != nil {
		t.Fatal(err)
	}
	server.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = server.Close() })
	if _, err := server.Exec(`PRAGMA journal_mode = wal; CREATE TABLE t (id INT, body BLOB)`); err != nil {
		t.Fatal(err)
	}
	client := &testReplicaClient{dir: t.TempDir()}

	parked := NewDB(path)
	parked.JournalSizeLimit = walKept
	parked.MonitorInterval = 0
	parked.Replica = NewReplicaWithClient(parked, client)
	parked.Replica.MonitorEnabled = false
	if err := parked.Open(); err != nil {
		t.Fatal(err)
	}
	if err := parked.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	growWALPastTheLimit(t, parked, server)
	if err := parked.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	landed := mustPos(t, parked).TXID
	if err := parked.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	before := walSalts(t, parked)
	var busy, frames, folded int
	if err := server.QueryRow(`PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &frames, &folded); err != nil {
		t.Fatal(err)
	}
	if busy != 0 || folded != frames {
		t.Fatalf("the park checkpoint folded %d of %d frames, busy=%d; want all", folded, frames, busy)
	}
	insertRows(t, server, 1, 1)
	if walSalts(t, parked) == before {
		t.Fatal("the write after the park left the wal unrestarted")
	}
	if size := walSize(t, parked); size != walKept {
		t.Fatalf("the wal holds %d bytes after the write that restarted it, want the limit %d", size, walKept)
	}

	var logs bytes.Buffer
	lane := NewDB(path)
	lane.JournalSizeLimit = walKept
	lane.MonitorInterval = 0
	lane.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	lane.Replica = NewReplicaWithClient(lane, client)
	lane.Replica.MonitorEnabled = false
	lane.SetHandover(Handover{TXID: landed, WAL: WALEnd{Salt: uint64(before[0])<<32 | uint64(before[1]), Frames: uint32(frames)}})
	if err := lane.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := lane.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	if err := lane.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(logs.Bytes(), []byte("wal truncated by another process")) {
		t.Fatalf("the lane read the shrunk wal as a foreign truncation:\n%s", logs.String())
	}
	if copies := laneSnapshotTXIDs(t, &logs); len(copies) != 0 {
		t.Fatalf("the lane took full copies at txids %v, want it to continue the parked chain", copies)
	}
	headers := levelZeroAfter(t, lane, landed)
	if len(headers) != 1 || headers[0].WALOffset != WALHeaderSize || [2]uint32{headers[0].WALSalt1, headers[0].WALSalt2} != walSalts(t, lane) {
		t.Fatalf("level-0 files after the park %+v, want one starting the restarted log at offset %d", headers, WALHeaderSize)
	}
	requireRestoredRows(t, lane, server)
}

func openJournalLimitedDB(t *testing.T, logs *bytes.Buffer) *DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	setup, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := setup.Exec(`CREATE TABLE t (id INT, body BLOB)`); err != nil {
		t.Fatal(err)
	}
	if err := setup.Close(); err != nil {
		t.Fatal(err)
	}
	db := NewDB(path)
	db.JournalSizeLimit = walKept
	db.MonitorInterval = 0
	db.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	db.Replica = NewReplicaWithClient(db, &testReplicaClient{dir: t.TempDir()})
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

func growWALPastTheLimit(t *testing.T, db *DB, writer *sql.DB) {
	t.Helper()
	if _, err := writer.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) INSERT INTO t (id, body) SELECT i, randomblob(400) FROM n`); err != nil {
		t.Fatal(err)
	}
	if size := walSize(t, db); size <= 4*walKept {
		t.Fatalf("the wal holds %d bytes, want well past the limit %d", size, walKept)
	}
}

func requireRestoredRows(t *testing.T, db *DB, primary *sql.DB) {
	t.Helper()
	if err := db.Replica.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(t.TempDir(), "restored.db")
	opt := NewRestoreOptions()
	opt.OutputPath = restored
	if err := NewReplicaWithClient(nil, db.Replica.Client).Restore(t.Context(), opt); err != nil {
		t.Fatal(err)
	}
	copied, err := sql.Open("sqlite", restored)
	if err != nil {
		t.Fatal(err)
	}
	defer copied.Close()
	const digest = `SELECT count(*), coalesce(sum(id), 0) FROM t`
	var wantRows, wantIDs, gotRows, gotIDs int64
	if err := primary.QueryRow(digest).Scan(&wantRows, &wantIDs); err != nil {
		t.Fatal(err)
	}
	if err := copied.QueryRow(digest).Scan(&gotRows, &gotIDs); err != nil {
		t.Fatal(err)
	}
	if gotRows != wantRows || gotIDs != wantIDs {
		t.Fatalf("the replica restores rows=%d ids=%d, the primary holds rows=%d ids=%d", gotRows, gotIDs, wantRows, wantIDs)
	}
}
