package litestream

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
)

func TestStore_IdleDatabasesAfterABurstMakeNoCallsAndDoNoWork(t *testing.T) {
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
		dir := t.TempDir()
		healthy := registerCounted(t, store, dir, "healthy")
		refused := registerCounted(t, store, dir, "refused")
		for i := range 30 {
			for _, db := range []*countedDB{healthy, refused} {
				db.write(t, store, i)
			}
			time.Sleep(10 * time.Second)
		}
		refused.client.refusing.Store(true)

		time.Sleep(48 * time.Hour)
		synctest.Wait()
		calls, logged := healthy.client.calls.Load()+refused.client.calls.Load(), records.Load()
		time.Sleep(72 * time.Hour)
		synctest.Wait()

		if idle := healthy.client.calls.Load() + refused.client.calls.Load() - calls; idle != 0 {
			t.Errorf("two idle databases, one refused, made %d replica calls over three idle days, want none", idle)
		}
		if idle := records.Load() - logged; idle != 0 {
			t.Errorf("the store logged %d records over three idle days, want none: an idle database wakes no monitor", idle)
		}
		for _, db := range []*countedDB{healthy, refused} {
			if err := db.app.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ADatabaseWrittenOnceADayNamesItsUploadsAndStartsLevelOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
			{Level: 2, Interval: time.Hour},
			{Level: 3, Interval: 24 * time.Hour},
		})
		store.L0Retention = 15 * time.Minute
		store.RetentionEnabled = false
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		db := registerCounted(t, store, dir, "sparse")
		time.Sleep(time.Second)

		const days = 5
		for day := range days {
			db.write(t, store, day)
			synctest.Wait()
			if err := store.FindDB(db.path).EnforceL0RetentionByTime(ctx); err != nil {
				t.Fatal(err)
			}
			time.Sleep(24 * time.Hour)
		}

		named := namedFiles(t, store, db)
		for _, level := range []int{1, 2, 3, SnapshotLevel} {
			for _, info := range uploadedFiles(t, db, level) {
				name := compactedName{Level: level, Min: uint64(info.MinTXID), Max: uint64(info.MaxTXID)}
				if !slices.Contains(named, name) {
					t.Errorf("level %d file %v was uploaded and never named", level, name)
				}
			}
		}
		if len(uploadedFiles(t, db, 1)) == 0 {
			t.Error("level 1 never started, so level-zero retention can never run")
		}
		levelZero, err := os.ReadDir(store.FindDB(db.path).LTXLevelDir(0))
		if err != nil {
			t.Fatal(err)
		}
		if got := len(levelZero); got > 2 {
			t.Errorf("%d local level-zero files remain after %d daily writes, want retention to keep at most 2", got, days)
		}

		restored := filepath.Join(dir, "restored")
		opt := NewRestoreOptions()
		opt.OutputPath = restored
		if err := NewReplicaWithClient(nil, db.client).Restore(ctx, opt); err != nil {
			t.Fatal(err)
		}
		check, err := sql.Open("sqlite", restored)
		if err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := check.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != days {
			t.Errorf("a restore read %d rows, want %d", rows, days)
		}

		for _, closer := range []io.Closer{check, db.app} {
			if err := closer.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ALevelCompactsOncePerIntervalAndPaysWhatItOwesAfterTheBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{
			{Level: 0},
			{Level: 1, Interval: time.Minute},
		})
		store.L0Retention = 15 * time.Minute
		store.RetentionEnabled = false
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		db := registerCounted(t, store, t.TempDir(), "burst")
		registered := store.FindDB(db.path)
		owesLevelOne := func() bool {
			store.mu.Lock()
			defer store.mu.Unlock()
			_, ok := store.owed[1][registered]
			return ok
		}

		time.Sleep(time.Second)
		db.write(t, store, 0)
		time.Sleep(58 * time.Second)
		db.write(t, store, 1)
		time.Sleep(2 * time.Second)
		store.pay(registered)
		synctest.Wait()
		if got := len(uploadedFiles(t, db, 1)); got != 1 {
			t.Fatalf("the first pay after the boundary left %d level-one files, want 1", got)
		}

		time.Sleep(time.Second)
		db.write(t, store, 2)
		synctest.Wait()
		if got := len(uploadedFiles(t, db, 1)); got != 1 {
			t.Errorf("a write in the interval level one already compacted in left %d level-one files, want 1: the level compacts once per interval", got)
		}
		if !owesLevelOne() {
			t.Error("the write level one could not compact yet is no longer owed")
		}

		time.Sleep(time.Minute)
		store.pay(registered)
		synctest.Wait()
		if got := len(uploadedFiles(t, db, 1)); got != 2 {
			t.Errorf("the first pay after the next boundary left %d level-one files, want 2", got)
		}

		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ASyncAnswersBeforeTheCompactionItOwesAtAnyDatabaseSize(t *testing.T) {
	for _, rows := range []int{1, 4096} {
		for _, level := range []int{1, SnapshotLevel} {
			t.Run(fmt.Sprintf("%d rows, level %d held", rows, level), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { syncPastAHeldLevel(t, rows, level) })
			})
		}
	}
}

func syncPastAHeldLevel(t *testing.T, rows, level int) {
	ctx := context.Background()
	store := NewStore(nil, CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
	})
	store.RetentionEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "served")
	create, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.Exec(`CREATE TABLE t (id INT, b BLOB)`); err != nil {
		t.Fatal(err)
	}
	if err := create.Close(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica"))
	if err != nil {
		t.Fatal(err)
	}
	client := &heldLevelClient{ReplicaClient: inner, level: level, held: make(chan struct{}), release: make(chan struct{})}
	db := NewDB(path)
	db.MonitorInterval = 0
	db.RetentionEnabled = false
	db.Replica = NewReplica(db)
	db.Replica.MonitorEnabled = false
	db.Replica.Client = client
	if _, err := store.RegisterDB(db); err != nil {
		t.Fatal(err)
	}
	app, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	syncAndWait := func(checkpoint bool) {
		t.Helper()
		if _, err := store.SyncDB(ctx, path, true, checkpoint); err != nil {
			t.Fatal(err)
		}
	}
	insert := func(n int) {
		t.Helper()
		if _, err := app.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?) INSERT INTO t SELECT i, randomblob(1024) FROM n`, n); err != nil {
			t.Fatal(err)
		}
	}

	insert(rows)
	syncAndWait(false)
	if level == 1 {
		synctest.Wait()
		time.Sleep(time.Minute)
		insert(1)
		syncAndWait(false)
	}
	<-client.held
	uploaded := client.levelZero.Load()
	insert(1)
	syncAndWait(false)
	insert(1)
	syncAndWait(true)
	insert(1)
	syncAndWait(false)
	if got := client.levelZero.Load() - uploaded; got < 2 {
		t.Errorf("syncs while level %d was held uploaded %d level-zero files, want at least 2", level, got)
	}

	close(client.release)
	synctest.Wait()
	files, err := FindLTXFiles(ctx, inner, level, false, func(*ltx.FileInfo) (bool, error) { return true, nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Errorf("the released level %d left no file", level)
	}

	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

type heldLevelClient struct {
	ReplicaClient
	level     int
	held      chan struct{}
	holding   sync.Once
	release   chan struct{}
	levelZero atomic.Int64
}

func (c *heldLevelClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == c.level {
		c.holding.Do(func() { close(c.held) })
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil && level == 0 {
		c.levelZero.Add(1)
	}
	return info, err
}

type compactedName struct {
	Level int    `json:"level"`
	Min   uint64 `json:"min"`
	Max   uint64 `json:"max"`
}

func namedFiles(t *testing.T, store *Store, db *countedDB) []compactedName {
	t.Helper()
	log, err := os.ReadFile(filepath.Join(store.FindDB(db.path).MetaPath(), "compacted"))
	if err != nil {
		t.Fatal(err)
	}
	var names []compactedName
	for line := range strings.Lines(string(log)) {
		var name compactedName
		if err := json.Unmarshal([]byte(line), &name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	return names
}

func TestStore_ANewDatabaseUploadsItsFirstLevelZeroFileWhenAnotherDatabasesSyncWakesTheSnapshotWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}})
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		uploading := func(c *countedClient) ReplicaClient { return uploadingClient{c} }
		waking := registerCountedThrough(t, store, dir, "waking", uploading)
		fresh := registerCountedThrough(t, store, dir, "fresh", uploading)

		time.Sleep(time.Second)
		if _, err := fresh.app.Exec(`INSERT INTO t VALUES (0)`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(ctx, fresh.path, false, false); err != nil {
			t.Fatal(err)
		}
		waking.write(t, store, 0)
		synctest.Wait()
		fresh.write(t, store, 1)
		synctest.Wait()

		if l0 := uploadedFiles(t, fresh, 0); len(l0) != 2 || l0[0].MinTXID != 1 {
			t.Fatalf("fresh database level-0 files=%v, want txids 1 and 2", l0)
		}
		if snaps := uploadedFiles(t, fresh, SnapshotLevel); len(snaps) != 1 || snaps[0].MaxTXID != 2 {
			t.Fatalf("fresh database snapshots=%v, want one through txid 2", snaps)
		}

		for _, db := range []*countedDB{waking, fresh} {
			if err := db.app.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ANewDatabaseThatUnregistersRightAfterItsFirstSyncHasASnapshotAndCompacts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}})
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		db := registerCounted(t, store, dir, "db")

		time.Sleep(time.Second)
		db.write(t, store, 0)
		if err := store.UnregisterDB(ctx, db.path); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if snaps := uploadedFiles(t, db, SnapshotLevel); len(snaps) != 1 || snaps[0].MinTXID != 1 || snaps[0].MaxTXID != 1 {
			t.Fatalf("snapshots after an unregister right after the first sync=%v, want one for txid 1", snaps)
		}
		if copies, writes := db.client.copies.Load(), db.client.snapshotWrites.Load(); copies != 1 || writes != 0 {
			t.Fatalf("the first sync made %d copies and %d snapshot uploads, want 1 copy and no upload", copies, writes)
		}
		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}

		again := registerCounted(t, store, dir, "db")
		time.Sleep(time.Minute)
		again.write(t, store, 1)
		synctest.Wait()
		if l1 := uploadedFiles(t, again, 1); len(l1) != 1 {
			t.Fatalf("level-one files after the next registration's write=%v, want one", l1)
		}

		if err := again.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ANewDatabaseWhoseFirstSyncCopyFailsSyncsAndUploadsItsSnapshotInTheBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}})
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		db := registerCountedThrough(t, store, t.TempDir(), "db", func(c *countedClient) ReplicaClient { return copyFailingClient{c} })

		time.Sleep(time.Second)
		db.write(t, store, 0)
		synctest.Wait()

		if snaps := uploadedFiles(t, db, SnapshotLevel); len(snaps) != 1 || snaps[0].MinTXID != 1 || snaps[0].MaxTXID != 1 {
			t.Fatalf("snapshots after a failed first-sync copy=%v, want one uploaded for txid 1", snaps)
		}
		if writes := db.client.snapshotWrites.Load(); writes != 1 {
			t.Fatalf("snapshot uploads after a failed first-sync copy=%d, want 1", writes)
		}

		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_ADatabaseWithNoSnapshotAndAChainFromTheFirstTransactionCompacts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}})
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		db := registerCountedThrough(t, store, t.TempDir(), "db", func(c *countedClient) ReplicaClient { return snapshotRefusingClient{c} })

		time.Sleep(time.Second)
		db.write(t, store, 0)
		time.Sleep(time.Minute)
		db.write(t, store, 1)
		synctest.Wait()

		if snaps := uploadedFiles(t, db, SnapshotLevel); len(snaps) != 0 {
			t.Fatalf("snapshots=%v, want none", snaps)
		}
		l1 := uploadedFiles(t, db, 1)
		if len(l1) == 0 || l1[0].MinTXID != 1 || l1[len(l1)-1].MaxTXID != 2 {
			t.Fatalf("level-one files=%d, want a chain from txid 1 through 2", len(l1))
		}

		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStore_TheFirstSyncCopyCostsEveryDatabaseTheSameAtAnyNAndLessThanUploadingTheSnapshot(t *testing.T) {
	type cost struct{ calls, lists int64 }
	firstSyncs := func(t *testing.T, n int, wrap func(*countedClient) ReplicaClient) []cost {
		ctx := context.Background()
		store := NewStore(nil, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Minute}})
		if err := store.Open(ctx); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		dbs := make([]*countedDB, n)
		for i := range dbs {
			dbs[i] = registerCountedThrough(t, store, dir, fmt.Sprint(i), wrap)
		}
		time.Sleep(time.Second)
		for _, db := range dbs {
			db.write(t, store, 0)
		}
		synctest.Wait()
		costs := make([]cost, n)
		for i, db := range dbs {
			if copies, writes := db.client.copies.Load(), db.client.snapshotWrites.Load(); copies+writes != 1 {
				t.Fatalf("db %d made %d snapshot copies and %d snapshot uploads, want one of them", i, copies, writes)
			}
			costs[i] = cost{db.client.calls.Load(), db.client.lists.Load()}
			if err := db.app.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(ctx); err != nil {
			t.Fatal(err)
		}
		return costs
	}
	uploading := func(c *countedClient) ReplicaClient { return uploadingClient{c} }
	copying := func(c *countedClient) ReplicaClient { return c }

	for _, n := range []int{1, 100} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				uploaded := firstSyncs(t, n, uploading)
				copied := firstSyncs(t, n, copying)
				for i := range copied {
					if copied[i] != copied[0] {
						t.Fatalf("db %d of %d: a first sync that copies its snapshot cost %+v, want %+v as for db 0", i, n, copied[i], copied[0])
					}
					if copied[i].calls >= uploaded[i].calls || copied[i].lists > uploaded[i].lists {
						t.Fatalf("db %d of %d: a first sync that copies its snapshot cost %+v, want fewer calls and no more listings than uploading it in the background, %+v", i, n, copied[i], uploaded[i])
					}
				}
			})
		})
	}
}

func uploadedFiles(t *testing.T, db *countedDB, level int) []*ltx.FileInfo {
	t.Helper()
	infos, err := FindLTXFiles(context.Background(), db.client, level, false, func(*ltx.FileInfo) (bool, error) {
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return infos
}

func TestStore_AfterANetworkDropIdleDatabasesMakeNoCalls(t *testing.T) {
	total := map[int]int64{}
	for _, n := range []int{1, 1000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { total[n] = dropAndIdle(t, n) })
		})
	}
	if total[1000] != 1000*total[1] {
		t.Errorf("1,000 databases made %d replica calls and one made %d, want exactly 1,000 times as many", total[1000], total[1])
	}
}

func dropAndIdle(t *testing.T, n int) int64 {
	store := NewStore(nil, CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
		{Level: 2, Interval: time.Hour},
		{Level: 3, Interval: 24 * time.Hour},
	})
	store.L0Retention = 15 * time.Minute
	store.RetentionEnabled = false
	if err := store.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	var down atomic.Bool
	dir := t.TempDir()
	dbs := make([]*countedDB, n)
	for i := range dbs {
		dbs[i] = registerCounted(t, store, dir, fmt.Sprint(i))
		dbs[i].client.down = &down
	}
	calls := func() (sum int64) {
		for _, db := range dbs {
			sum += db.client.calls.Load()
		}
		return sum
	}
	lists := func() (sum int64) {
		for _, db := range dbs {
			sum += db.client.lists.Load()
		}
		return sum
	}
	time.Sleep(time.Second)
	for _, db := range dbs {
		db.write(t, store, 0)
	}
	time.Sleep(time.Minute)
	for _, db := range dbs {
		db.write(t, store, 1)
	}
	synctest.Wait()

	down.Store(true)
	for _, db := range dbs {
		if _, err := db.app.Exec(`INSERT INTO t VALUES (2)`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.SyncDB(context.Background(), db.path, true, false); err == nil {
			t.Fatal("a sync with the network down succeeded")
		}
	}
	time.Sleep(time.Second)
	down.Store(false)
	listed := lists()
	for _, db := range dbs {
		written := db.client.writes.Load()
		result, err := store.SyncDB(context.Background(), db.path, true, false)
		if err != nil {
			t.Fatal(err)
		}
		if db.client.writes.Load() == written || result.ReplicatedTXID != result.TXID {
			t.Fatalf("the retry after the drop replicated through txid %d of %d with %d uploads, want the write the drop held uploaded", result.ReplicatedTXID, result.TXID, db.client.writes.Load()-written)
		}
	}
	if relisted := lists() - listed; relisted != 0 {
		t.Errorf("the retry after the drop listed the replica %d times for %d databases, want none: the position survives the failure", relisted, n)
	}

	landed := calls()
	time.Sleep(2 * time.Hour)
	synctest.Wait()
	if idle := calls() - landed; idle != 0 {
		t.Errorf("%d databases made %d replica calls in the two idle hours after the drop healed, want none", n, idle)
	}
	for _, db := range dbs {
		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	return calls()
}

func TestStore_EachSyncDrivenWriteUploadsOneLTXFileAndSyncsOnce(t *testing.T) {
	store := NewStore(nil, CompactionLevels{{Level: 0}})
	db := registerCounted(t, store, t.TempDir(), "drafts")
	t.Cleanup(func() {
		_ = db.app.Close()
		_ = store.UnregisterDB(context.Background(), db.path)
	})
	db.write(t, store, 0)
	registered := store.FindDB(db.path)
	uploaded, synced := db.client.writes.Load(), idleWork([]*DB{registered}).syncs
	const writes = 20
	for i := 1; i <= writes; i++ {
		db.write(t, store, i)
	}
	if uploads := db.client.writes.Load() - uploaded; uploads != writes {
		t.Errorf("%d writes, each followed by a sync, uploaded %d LTX files, want %d: one per write and none for checkpoint bookkeeping", writes, uploads, writes)
	}
	if syncs := idleWork([]*DB{registered}).syncs - synced; syncs != writes {
		t.Errorf("%d writes, each followed by a sync, ran %v syncs, want %d", writes, syncs, writes)
	}
}

func TestServer_ASyncWhoseUploadIsRefusedAnswersForbidden(t *testing.T) {
	store := NewStore(nil, CompactionLevels{{Level: 0}})
	db := registerCounted(t, store, t.TempDir(), "refused")
	t.Cleanup(func() {
		_ = db.app.Close()
		_ = store.UnregisterDB(context.Background(), db.path)
	})
	db.client.refusing.Store(true)
	if _, err := db.app.Exec(`INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	body := fmt.Sprintf(`{"path": %q, "wait": true}`, db.path)
	NewServer(store).handleSync(rec, httptest.NewRequest(http.MethodPost, "/sync", strings.NewReader(body)))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s, want 403: a refused upload is a refusal, not a server error", rec.Code, rec.Body)
	}
}

type countedDB struct {
	path   string
	app    *sql.DB
	client *countedClient
}

func registerCounted(t *testing.T, store *Store, dir, name string) *countedDB {
	t.Helper()
	return registerCountedThrough(t, store, dir, name, func(c *countedClient) ReplicaClient { return c })
}

func registerCountedThrough(t *testing.T, store *Store, dir, name string, wrap func(*countedClient) ReplicaClient) *countedDB {
	t.Helper()
	path := filepath.Join(dir, name)
	create, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.Exec(`CREATE TABLE IF NOT EXISTS t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := create.Close(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica", name))
	if err != nil {
		t.Fatal(err)
	}
	client := &countedClient{ReplicaClient: inner}
	db := NewDB(path)
	db.SyncDriven = true
	db.RetentionEnabled = false
	db.Replica = NewReplica(db)
	db.Replica.Client = wrap(client)
	if _, err := store.RegisterDB(db); err != nil {
		t.Fatal(err)
	}
	app, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	return &countedDB{path: path, app: app, client: client}
}

func (db *countedDB) write(t *testing.T, store *Store, i int) {
	t.Helper()
	if _, err := db.app.Exec(`INSERT INTO t VALUES (?)`, i); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SyncDB(context.Background(), db.path, true, false); err != nil {
		t.Fatal(err)
	}
}

type countedClient struct {
	ReplicaClient
	calls          atomic.Int64
	lists          atomic.Int64
	writes         atomic.Int64
	snapshotWrites atomic.Int64
	copies         atomic.Int64
	refusing       atomic.Bool
	down           *atomic.Bool
}

func (c *countedClient) call() error {
	c.calls.Add(1)
	if c.refusing.Load() {
		return refusal{}
	}
	if c.down != nil && c.down.Load() {
		return errNetworkDown
	}
	return nil
}

var errNetworkDown = errors.New("dial tcp: connect: network is unreachable")

func (c *countedClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	c.lists.Add(1)
	if err := c.call(); err != nil {
		return nil, err
	}
	return c.ReplicaClient.LTXFiles(ctx, level, seek, useMetadata)
}

func (c *countedClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if err := c.call(); err != nil {
		return nil, err
	}
	return c.ReplicaClient.OpenLTXFile(ctx, level, minTXID, maxTXID, offset, size)
}

func (c *countedClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if err := c.call(); err != nil {
		return nil, err
	}
	if level == SnapshotLevel {
		c.snapshotWrites.Add(1)
	}
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err == nil {
		c.writes.Add(1)
	}
	return info, err
}

func (c *countedClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if err := c.call(); err != nil {
		return err
	}
	return c.ReplicaClient.DeleteLTXFiles(ctx, a)
}

func (c *countedClient) CopyLTXFile(ctx context.Context, src *ltx.FileInfo, level int) (*ltx.FileInfo, error) {
	c.copies.Add(1)
	if err := c.call(); err != nil {
		return nil, err
	}
	return c.ReplicaClient.(LTXCopier).CopyLTXFile(ctx, src, level)
}

type uploadingClient struct{ ReplicaClient }

type copyFailingClient struct{ ReplicaClient }

func (copyFailingClient) CopyLTXFile(context.Context, *ltx.FileInfo, int) (*ltx.FileInfo, error) {
	return nil, errNetworkDown
}

type snapshotRefusingClient struct{ ReplicaClient }

func (c snapshotRefusingClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == SnapshotLevel {
		return nil, refusal{}
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

type refusal struct{}

func (refusal) Error() string { return "403 Forbidden" }

func (refusal) HTTPStatusCode() int { return http.StatusForbidden }

type countedHandler struct{ records *atomic.Int64 }

func (h countedHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h countedHandler) Handle(context.Context, slog.Record) error {
	h.records.Add(1)
	return nil
}

func (h countedHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h countedHandler) WithGroup(string) slog.Handler { return h }
