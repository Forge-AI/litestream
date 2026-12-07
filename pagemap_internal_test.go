package litestream

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

const pageMapExample = "52554e53020000000010000058020000090000000000000002000000000000000901000000000000000500000000000000e093040000000000020000000000000000060000000000000009000000000000008813000000000000020000000000000001000000ff00e8036400000000000000010100002be0ab0064e8030000000000020000000140060064000000000000005802000000b00400a40600000000000054f0a6ab734304d1"

func TestPageMap_WritesTheSpecExampleByteForByte(t *testing.T) {
	type frame struct {
		pgno         uint32
		offset, size int64
	}
	var snapshot []frame
	for pgno := uint32(1); pgno <= 300; pgno++ {
		snapshot = append(snapshot, frame{pgno, 100 + int64(pgno-1)*1000, 1000})
	}
	frames := map[ltx.TXID][]frame{
		5: snapshot,
		9: {{2, 100, 700}, {3, 800, 900}, {600, 1700, 1200}},
	}
	plan := []*ltx.FileInfo{
		{Level: SnapshotLevel, MinTXID: 1, MaxTXID: 5, Size: 300000},
		{Level: 0, MinTXID: 6, MaxTXID: 9, Size: 5000},
	}

	f, err := os.Create(filepath.Join(t.TempDir(), PageMapName))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	size, err := encodePageMap(f, ltx.Header{PageSize: 4096, Commit: 600}, plan, func(w io.Writer, info *ltx.FileInfo) (uint64, error) {
		runs := &pageMapRuns{w: w}
		for _, fr := range frames[info.MaxTXID] {
			if err := runs.add(fr.pgno, fr.offset, fr.size); err != nil {
				return 0, err
			}
		}
		if err := runs.flush(); err != nil {
			return 0, err
		}
		return runs.records, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(b); got != pageMapExample || size != int64(len(b)) {
		t.Fatalf("encoded %d bytes, reported %d:\n%s\nwant 170:\n%s", len(b), size, got, pageMapExample)
	}

	last, err := readPageMap(f, size)
	if err != nil {
		t.Fatal(err)
	}
	if sections := last.sections; last.txID != 9 || last.pageSize != 4096 || last.commit != 600 || len(sections) != 2 || sections[0].at != 98 || sections[0].records != 2 || sections[1].at != 130 || sections[1].records != 2 || *sections[1].info != *plan[1] {
		t.Fatalf("read the example as txid %s, %d-byte pages and %d pages over %+v, want txid 9, 4096-byte pages and 600 pages with two sections of two runs at 98 and 130", last.txID, last.pageSize, last.commit, sections)
	}
}

type deferredPageMapClient struct {
	fullReplicaClient
	mu            sync.Mutex
	onWriteHeadIf func()
	reads         []string
	lists         int
	mapWrites     int
	failMap       error
	failRead      error
}

func (c *deferredPageMapClient) WriteHeadIf(ctx context.Context, key string, r *io.SectionReader, version string) (string, error) {
	if key == c.ObjectKey(PageMapName) {
		c.mu.Lock()
		c.mapWrites++
		hook := c.onWriteHeadIf
		fail := c.failMap
		c.mu.Unlock()
		if hook != nil {
			hook()
		}
		if fail != nil {
			return "", fail
		}
	}
	return c.fullReplicaClient.WriteHeadIf(ctx, key, r, version)
}

func (c *deferredPageMapClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	c.mu.Lock()
	c.reads = append(c.reads, fmt.Sprintf("%d/%s", level, ltx.FormatFilename(minTXID, maxTXID)))
	fail := c.failRead
	c.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	return c.fullReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *deferredPageMapClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.mu.Lock()
	c.lists++
	c.mu.Unlock()
	return c.fullReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (c *deferredPageMapClient) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads = nil
	c.lists = 0
	c.mapWrites = 0
}

func (c *deferredPageMapClient) counts() (reads []string, lists, mapWrites int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reads), c.lists, c.mapWrites
}

func openDeferredPageMapDB(t *testing.T, ctx context.Context) (*DB, *sql.DB, *deferredPageMapClient) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	raw, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica"))
	if err != nil {
		t.Fatal(err)
	}
	client := &deferredPageMapClient{fullReplicaClient: raw.(fullReplicaClient)}

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.L0Retention = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sqldb.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `PRAGMA busy_timeout = 5000`); err != nil {
		t.Fatal(err)
	}
	return db, sqldb, client
}

func readLocalPageMapFile(t *testing.T, db *DB) pageMapLast {
	t.Helper()
	f, err := os.Open(filepath.Join(db.MetaPath(), PageMapName))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	last, err := readPageMap(f, fi.Size())
	if err != nil {
		t.Fatal(err)
	}
	return last
}

func TestPageMap_UploadsDeferAndCoalesceIntoOnePayOutsideSyncSem(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, sqldb, client := openDeferredPageMapDB(t, ctx)

	var (
		semFreeInWrite bool
		posInWrite     ltx.TXID
	)
	client.onWriteHeadIf = func() {
		if db.Replica.syncSem.TryAcquire(1) {
			semFreeInWrite = true
			db.Replica.syncSem.Release(1)
		}
		posInWrite = db.Replica.Pos().TXID
	}

	upload := func(query string, args ...any) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}

	upload(`CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	for i := 1; i < PageMapUploadsPerPublish; i++ {
		upload(`INSERT INTO t (id) VALUES (?)`, i)
	}

	if got := db.Replica.Pos().TXID; got != PageMapUploadsPerPublish {
		t.Fatalf("Replica.Pos().TXID=%s before pay, want %d", got, PageMapUploadsPerPublish)
	}
	if _, err := os.Stat(filepath.Join(db.MetaPath(), PageMapName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local page map stat before pay=%v, want os.ErrNotExist", err)
	}
	if reads, _, mapWrites := client.counts(); len(reads) != 0 || mapWrites != 0 {
		t.Fatalf("uploads before pay made reads=%v mapWrites=%d, want none", reads, mapWrites)
	}
	client.reset()

	db.pay(ctx)

	if reads, lists, mapWrites := client.counts(); len(reads) != 0 || lists != 0 || mapWrites != 1 {
		t.Fatalf("one pay after %d uploads made reads=%v lists=%d mapWrites=%d, want 0 reads, 0 lists, 1 write", PageMapUploadsPerPublish, reads, lists, mapWrites)
	}
	if !semFreeInWrite {
		t.Fatal("replica sync semaphore was held during page-map write")
	}
	if posInWrite != PageMapUploadsPerPublish {
		t.Fatalf("Replica.Pos().TXID during page-map write=%s, want %d", posInWrite, PageMapUploadsPerPublish)
	}

	local := readLocalPageMapFile(t, db)
	if local.txID != PageMapUploadsPerPublish || len(local.sections) != PageMapUploadsPerPublish {
		t.Fatalf("local page map txid=%s sections=%d, want %d and %d", local.txID, len(local.sections), PageMapUploadsPerPublish, PageMapUploadsPerPublish)
	}
	raw, err := client.ReadHead(ctx, client.ObjectKey(PageMapName))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := readPageMap(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if remote.txID != PageMapUploadsPerPublish || len(remote.sections) != PageMapUploadsPerPublish {
		t.Fatalf("remote page map txid=%s sections=%d, want %d and %d", remote.txID, len(remote.sections), PageMapUploadsPerPublish, PageMapUploadsPerPublish)
	}

	client.reset()
	for i := PageMapUploadsPerPublish; i < PageMapUploadsPerPublish+3; i++ {
		upload(`INSERT INTO t (id) VALUES (?)`, i)
	}
	if got := db.Replica.Pos().TXID; got != PageMapUploadsPerPublish+3 {
		t.Fatalf("Replica.Pos().TXID=%s before second pay, want %d", got, PageMapUploadsPerPublish+3)
	}
	if before := readLocalPageMapFile(t, db); before.txID != PageMapUploadsPerPublish {
		t.Fatalf("local page map advanced to %s during uploads, want %d", before.txID, PageMapUploadsPerPublish)
	}

	db.pay(ctx)
	if reads, lists, mapWrites := client.counts(); len(reads) != 0 || lists != 0 || mapWrites != 0 {
		t.Fatalf("sub-cadence pay made reads=%v lists=%d mapWrites=%d, want none", reads, lists, mapWrites)
	}
	if after := readLocalPageMapFile(t, db); after.txID != PageMapUploadsPerPublish+3 || len(after.sections) != PageMapUploadsPerPublish+3 {
		t.Fatalf("local page map after second pay txid=%s sections=%d, want %d and %d", after.txID, len(after.sections), PageMapUploadsPerPublish+3, PageMapUploadsPerPublish+3)
	}
}

func TestPageMap_StorePayRunsWithCompactionMonitorDisabled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	raw, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica"))
	if err != nil {
		t.Fatal(err)
	}
	client := &deferredPageMapClient{fullReplicaClient: raw.(fullReplicaClient)}

	store := NewStore(nil, CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Nanosecond},
	})
	store.CompactionMonitorEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})

	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.L0Retention = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	registered, err := store.RegisterDB(db)
	if err != nil {
		t.Fatal(err)
	}

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sqldb.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}

	var semFree bool
	client.onWriteHeadIf = func() {
		if registered.Replica.syncSem.TryAcquire(1) {
			semFree = true
			registered.Replica.syncSem.Release(1)
		}
	}

	for i := range PageMapUploadsPerPublish {
		query := `INSERT INTO t (id) VALUES (?)`
		var args []any
		if i == 0 {
			query = `CREATE TABLE t (id INTEGER PRIMARY KEY)`
		} else {
			args = []any{i}
		}
		if _, err := sqldb.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
		if err := registered.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := registered.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := os.Stat(filepath.Join(registered.MetaPath(), PageMapName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local page map stat before store.pay=%v, want os.ErrNotExist", err)
	}

	client.reset()
	store.pay(ctx, registered)

	if !semFree {
		t.Fatal("replica sync semaphore was held during store.pay page-map write")
	}
	if reads, lists, mapWrites := client.counts(); len(reads) != 0 || lists != 0 || mapWrites != 1 {
		t.Fatalf("store.pay made reads=%v lists=%d mapWrites=%d, want 0 reads, 0 lists, 1 write", reads, lists, mapWrites)
	}
	b, err := client.ReadHead(ctx, client.ObjectKey(PageMapName))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := readPageMap(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if remote.txID != PageMapUploadsPerPublish || len(remote.sections) != PageMapUploadsPerPublish {
		t.Fatalf("remote page map txid=%s sections=%d, want %d and %d", remote.txID, len(remote.sections), PageMapUploadsPerPublish, PageMapUploadsPerPublish)
	}
	itr, err := client.fullReplicaClient.LTXFiles(ctx, 1, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = itr.Close() }()
	if itr.Next() {
		t.Fatal("compaction ran despite CompactionMonitorEnabled=false")
	}
}

func TestPageMap_MissingLocalL0FallsBackToBucketAndDebtSurvivesFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, sqldb, client := openDeferredPageMapDB(t, ctx)

	upload := func(query string, args ...any) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}

	upload(`CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	for i := 1; i < PageMapUploadsPerPublish; i++ {
		upload(`INSERT INTO t (id) VALUES (?)`, i)
	}

	if err := os.Remove(db.LTXPath(0, 3, 3)); err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	client.failRead = errors.New("temporary bucket read failure")
	client.mu.Unlock()

	db.pay(ctx)

	if _, err := os.Stat(filepath.Join(db.MetaPath(), PageMapName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local page map stat after failed pay=%v, want os.ErrNotExist", err)
	}
	db.pageMapDebt.Lock()
	debtAfterReadFail := len(db.pageMapDebt.uploads)
	db.pageMapDebt.Unlock()
	if debtAfterReadFail != PageMapUploadsPerPublish {
		t.Fatalf("pending debt after failed pay=%d, want %d", debtAfterReadFail, PageMapUploadsPerPublish)
	}

	upload(`INSERT INTO t (id) VALUES (?)`, PageMapUploadsPerPublish)

	client.mu.Lock()
	client.failRead = nil
	client.failMap = errors.New("temporary publish failure")
	client.mu.Unlock()
	client.reset()

	db.pay(ctx)

	wantRead := []string{fmt.Sprintf("0/%s", ltx.FormatFilename(3, 3))}
	if reads, lists, mapWrites := client.counts(); !slices.Equal(reads, wantRead) || lists != 0 || mapWrites != 1 {
		t.Fatalf("retry after read failure made reads=%v lists=%d mapWrites=%d, want reads=%v lists=0 mapWrites=1", reads, lists, mapWrites, wantRead)
	}
	if local := readLocalPageMapFile(t, db); local.txID != PageMapUploadsPerPublish+1 || len(local.sections) != PageMapUploadsPerPublish+1 {
		t.Fatalf("local page map after publish failure txid=%s sections=%d, want %d and %d", local.txID, len(local.sections), PageMapUploadsPerPublish+1, PageMapUploadsPerPublish+1)
	}

	client.mu.Lock()
	client.failMap = nil
	client.mu.Unlock()
	client.reset()

	db.pay(ctx)

	if reads, lists, mapWrites := client.counts(); !slices.Equal(reads, wantRead) || lists != 0 || mapWrites != 1 {
		t.Fatalf("retry after publish failure made reads=%v lists=%d mapWrites=%d, want reads=%v lists=0 mapWrites=1", reads, lists, mapWrites, wantRead)
	}
	b, err := client.ReadHead(ctx, client.ObjectKey(PageMapName))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := readPageMap(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	if remote.txID != PageMapUploadsPerPublish+1 || len(remote.sections) != PageMapUploadsPerPublish+1 {
		t.Fatalf("remote page map txid=%s sections=%d, want %d and %d", remote.txID, len(remote.sections), PageMapUploadsPerPublish+1, PageMapUploadsPerPublish+1)
	}
	db.pageMapDebt.Lock()
	debtAfterPublish := len(db.pageMapDebt.uploads)
	db.pageMapDebt.Unlock()
	if debtAfterPublish != 0 {
		t.Fatalf("pending debt after successful publish=%d, want 0", debtAfterPublish)
	}
}
