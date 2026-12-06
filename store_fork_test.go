package litestream

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
)

func TestStore_ForkNeverSnapshotsCompactsAndRetains(t *testing.T) {
	template, base, commit := makeForkTemplate(t)

	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		levels := CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
			{Level: 2, Interval: time.Hour},
			{Level: 3, Interval: 24 * time.Hour},
		}
		store := NewStore(nil, levels)
		store.L0Retention = 15 * time.Minute
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}

		dir := t.TempDir()
		path := filepath.Join(dir, "fork")
		if err := os.WriteFile(path, template, 0o600); err != nil {
			t.Fatal(err)
		}
		raw, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica"))
		if err != nil {
			t.Fatal(err)
		}
		client := &fullForkClient{fullReplicaClient: raw.(fullReplicaClient)}
		baseRecord := []byte(`{"base":1}`)
		if err := client.WriteHead(ctx, client.ObjectKey(BaseName), baseRecord); err != nil {
			t.Fatal(err)
		}

		db := NewDB(path)
		db.SyncDriven = true
		db.BaseTXID = base
		db.SetHandover(Handover{TXID: base})
		db.Replica = NewReplica(db)
		db.Replica.Client = client
		registered, err := store.RegisterDB(db)
		if err != nil {
			t.Fatal(err)
		}

		app, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		app.SetMaxOpenConns(1)
		if _, err := app.ExecContext(ctx, `PRAGMA wal_autocheckpoint = 0`); err != nil {
			t.Fatal(err)
		}

		time.Sleep(time.Second)
		if _, err := app.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (1000, x'01')`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(ctx, path, true, false); err != nil {
			t.Fatal(err)
		}

		time.Sleep(24 * time.Hour)
		synctest.Wait()
		if _, err := store.CompactDB(ctx, registered, store.SnapshotLevel()); !errors.Is(err, ErrNoCompaction) {
			t.Fatalf("CompactDB(SnapshotLevel) after 24h returned %v, want ErrNoCompaction", err)
		}

		if _, err := app.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (1001, x'02')`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(ctx, path, true, false); err != nil {
			t.Fatal(err)
		}
		time.Sleep(24 * time.Hour)
		synctest.Wait()
		store.pay(registered)
		synctest.Wait()

		allLevels := append(slices.Clone(levels[1:]), store.SnapshotLevel())
		for _, lvl := range allLevels {
			if _, err := store.CompactDB(ctx, registered, lvl); !errors.Is(err, ErrNoCompaction) {
				t.Fatalf("CompactDB(level %d) after pay returned %v, want ErrNoCompaction", lvl.Level, err)
			}
		}

		if snaps := client.snapshotWrites.Load(); snaps != 0 {
			t.Fatalf("fork wrote %d snapshot files, want 0", snaps)
		}
		if snaps := sortedFiles(t, client, SnapshotLevel); len(snaps) != 0 {
			t.Fatalf("fork snapshot files=%v, want none", snaps)
		}

		l0 := sortedFiles(t, client, 0)
		if len(l0) != 1 || l0[0].MinTXID != base+2 || l0[0].MaxTXID != base+2 {
			t.Fatalf("fork L0 after 24h retention=%v, want only %s..%s", l0, base+2, base+2)
		}
		for _, level := range []int{1, 2, 3} {
			files := sortedFiles(t, client, level)
			if len(files) != 2 || files[0].MinTXID != base+1 || files[0].MaxTXID != base+1 || files[1].MinTXID != base+2 || files[1].MaxTXID != base+2 {
				t.Fatalf("fork L%d files=%v, want [%s..%s, %s..%s]", level, files, base+1, base+1, base+2, base+2)
			}
		}
		for _, level := range []int{0, 1, 2, 3} {
			for _, info := range sortedFiles(t, client, level) {
				pages, hdr := countForkLTXPages(t, client, info)
				if pages == 0 || pages >= int(commit) || hdr.Commit < commit {
					t.Fatalf("fork L%d %s..%s wrote %d pages with commit=%d (base commit=%d), want incremental write without whole-database read", level, info.MinTXID, info.MaxTXID, pages, hdr.Commit, commit)
				}
			}
		}

		rawMap, err := client.ReadHead(ctx, client.ObjectKey(PageMapName))
		if err != nil {
			t.Fatalf("read page map: %v", err)
		}
		pm, err := readPageMap(bytes.NewReader(rawMap), int64(len(rawMap)))
		if err != nil {
			t.Fatalf("parse page map: %v", err)
		}
		if pm.txID != base+2 || len(pm.sections) != 2 ||
			pm.sections[0].info.Level != 3 || pm.sections[0].info.MinTXID != base+1 || pm.sections[0].info.MaxTXID != base+1 ||
			pm.sections[1].info.Level != 3 || pm.sections[1].info.MinTXID != base+2 || pm.sections[1].info.MaxTXID != base+2 {
			t.Fatalf("fork page map txID=%s sections=%+v, want L3 [%s..%s, %s..%s]", pm.txID, pm.sections, base+1, base+1, base+2, base+2)
		}

		time.Sleep(48 * time.Hour)
		if err := store.EnforceSnapshotRetention(ctx, registered); err != nil {
			t.Fatalf("store EnforceSnapshotRetention: %v", err)
		}
		if minTXID, err := registered.compactor.EnforceSnapshotRetention(ctx, store.SnapshotRetention); err != nil || minTXID != 0 {
			t.Fatalf("compactor EnforceSnapshotRetention = (%s, %v), want (0, nil)", minTXID, err)
		}
		for _, level := range []int{1, 2, 3} {
			if files := sortedFiles(t, client, level); len(files) != 2 {
				t.Fatalf("fork L%d files after retention=%v, want 2 retained", level, files)
			}
		}
		gotBase, err := client.ReadHead(ctx, client.ObjectKey(BaseName))
		if err != nil || !bytes.Equal(gotBase, baseRecord) {
			t.Fatalf("fork base record after retention = (%q, %v), want %q", gotBase, err, baseRecord)
		}

		if err := app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ForkNeverSnapshotsAtScale(t *testing.T) {
	template, base, commit := makeForkTemplate(t)
	many := 100
	if os.Getenv("FORGE_CI_AT_SCALE") == "1" {
		many = 1000
	}
	writes := map[int]int64{}
	for _, n := range []int{1, many} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				writes[n] = runForksAcrossDayBoundary(t, template, base, commit, n)
			})
		})
	}
	if writes[many] != int64(many)*writes[1] {
		t.Errorf("%d forks made %d replica writes and 1 fork made %d, want exactly %d times as many", many, writes[many], writes[1], many)
	}
}

func runForksAcrossDayBoundary(t *testing.T, template []byte, base ltx.TXID, commit uint32, n int) int64 {
	ctx := context.Background()
	levels := CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
		{Level: 2, Interval: time.Hour},
		{Level: 3, Interval: 24 * time.Hour},
	}
	store := NewStore(nil, levels)
	store.L0Retention = 15 * time.Minute
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	forks := make([]*countedDB, n)
	dbs := make([]*DB, n)
	for i := range forks {
		forks[i], dbs[i] = registerForkCounted(t, store, dir, fmt.Sprint(i), template, base)
	}

	time.Sleep(time.Second)
	for _, f := range forks {
		if _, err := f.app.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (1000, x'01')`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(ctx, f.path, true, false); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(24 * time.Hour)
	synctest.Wait()

	for _, f := range forks {
		if _, err := f.app.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (1001, x'02')`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(ctx, f.path, true, false); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(24 * time.Hour)
	synctest.Wait()

	allLevels := append(slices.Clone(levels[1:]), store.SnapshotLevel())
	var totalWrites int64
	for i, f := range forks {
		store.pay(dbs[i])
		synctest.Wait()
		for _, lvl := range allLevels {
			if _, err := store.CompactDB(ctx, dbs[i], lvl); !errors.Is(err, ErrNoCompaction) {
				t.Fatalf("fork %d level %d returned %v, want ErrNoCompaction", i, lvl.Level, err)
			}
		}
		if snaps := f.client.snapshotWrites.Load(); snaps != 0 {
			t.Fatalf("fork %d wrote %d snapshots, want 0", i, snaps)
		}
		if snaps := sortedFiles(t, f.client, SnapshotLevel); len(snaps) != 0 {
			t.Fatalf("fork %d snapshot files=%v, want none", i, snaps)
		}
		l1 := sortedFiles(t, f.client, 1)
		if len(l1) != 2 || l1[0].MinTXID != base+1 || l1[len(l1)-1].MaxTXID != base+2 {
			t.Fatalf("fork %d L1=%v, want range %s..%s", i, l1, base+1, base+2)
		}
		pages, _ := countForkLTXPages(t, f.client, l1[0])
		if pages == 0 || pages >= int(commit) {
			t.Fatalf("fork %d L1 wrote %d pages (base commit=%d), want incremental write", i, pages, commit)
		}
		totalWrites += f.client.writes.Load()
	}

	for _, f := range forks {
		if err := f.app.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(ctx); err != nil {
		t.Fatal(err)
	}
	return totalWrites
}

func TestStore_DatabaseWithoutBaseStillSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
			{Level: 2, Interval: time.Hour},
			{Level: 3, Interval: 24 * time.Hour},
		})
		store.L0Retention = 15 * time.Minute
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		db := registerCounted(t, store, t.TempDir(), "root")

		time.Sleep(time.Second)
		db.write(t, store, 0)
		synctest.Wait()
		snaps := sortedFiles(t, db.client, SnapshotLevel)
		if len(snaps) != 1 || snaps[0].MaxTXID != 1 {
			t.Fatalf("after first write snapshots=%v, want 1 snapshot at txid 1", snaps)
		}

		time.Sleep(24 * time.Hour)
		db.write(t, store, 1)
		synctest.Wait()
		snaps = sortedFiles(t, db.client, SnapshotLevel)
		if len(snaps) != 2 || snaps[1].MaxTXID != 2 {
			t.Fatalf("after 24h boundary snapshots=%v, want 2 snapshots through txid 2", snaps)
		}

		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

type fullReplicaClient interface {
	ReplicaClient
	HoldClient
	PageMapClient
}

type fullForkClient struct {
	fullReplicaClient
	snapshotWrites atomic.Int64
}

func (c *fullForkClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == SnapshotLevel {
		c.snapshotWrites.Add(1)
	}
	return c.fullReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

func makeForkTemplate(t *testing.T) ([]byte, ltx.TXID, uint32) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	parentPath := filepath.Join(dir, "parent")

	client, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "parent-replica"))
	if err != nil {
		t.Fatal(err)
	}
	parent := NewDB(parentPath)
	parent.MonitorInterval = 0
	parent.ShutdownSyncTimeout = 0
	parent.Replica = NewReplicaWithClient(parent, client)
	parent.Replica.MonitorEnabled = false
	if err := parent.Open(); err != nil {
		t.Fatal(err)
	}

	sqldb, err := sql.Open("sqlite", parentPath)
	if err != nil {
		t.Fatal(err)
	}
	sqldb.SetMaxOpenConns(1)
	if _, err := sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `PRAGMA wal_autocheckpoint = 0`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 12; i++ {
		if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (?, randomblob(4000))`, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := parent.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `INSERT INTO t (id, body) VALUES (13, randomblob(4000))`); err != nil {
		t.Fatal(err)
	}
	if err := parent.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	pageSize := parent.PageSize()
	if err := parent.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}

	_, base, err := parent.MaxLTX()
	if err != nil {
		t.Fatal(err)
	}
	if base < 2 {
		t.Fatalf("parent base txid=%s, want >= 2", base)
	}
	template, err := os.ReadFile(parentPath)
	if err != nil {
		t.Fatal(err)
	}
	commit := uint32(len(template) / pageSize)
	if commit < 12 {
		t.Fatalf("parent page count=%d, want >= 12", commit)
	}
	return template, base, commit
}

func registerForkCounted(t *testing.T, store *Store, dir, name string, template []byte, base ltx.TXID) (*countedDB, *DB) {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, template, 0o600); err != nil {
		t.Fatal(err)
	}
	inner, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica", name))
	if err != nil {
		t.Fatal(err)
	}
	client := &countedClient{ReplicaClient: inner}
	db := NewDB(path)
	db.SyncDriven = true
	db.BaseTXID = base
	db.SetHandover(Handover{TXID: base})
	db.Replica = NewReplica(db)
	db.Replica.Client = client
	registered, err := store.RegisterDB(db)
	if err != nil {
		t.Fatal(err)
	}
	app, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	app.SetMaxOpenConns(1)
	if _, err := app.Exec(`PRAGMA wal_autocheckpoint = 0`); err != nil {
		t.Fatal(err)
	}
	return &countedDB{path: path, app: app, client: client}, registered
}

func sortedFiles(t *testing.T, client ReplicaClient, level int) []*ltx.FileInfo {
	t.Helper()
	infos, err := FindLTXFiles(context.Background(), client, level, false, func(*ltx.FileInfo) (bool, error) {
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(infos, func(a, b *ltx.FileInfo) int {
		return cmp.Or(cmp.Compare(a.MinTXID, b.MinTXID), cmp.Compare(a.MaxTXID, b.MaxTXID))
	})
	return infos
}

func countForkLTXPages(t *testing.T, client ReplicaClient, info *ltx.FileInfo) (int, ltx.Header) {
	t.Helper()
	rc, err := client.OpenLTXFile(context.Background(), info.Level, info.MinTXID, info.MaxTXID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	dec := ltx.NewDecoder(rc)
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, dec.Header().PageSize)
	pages := 0
	for {
		var phdr ltx.PageHeader
		if err := dec.DecodePage(&phdr, buf); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		pages++
	}
	return pages, dec.Header()
}
