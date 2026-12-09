package litestream

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type releaseFixture struct {
	db     *DB
	sqldb  *sql.DB
	client *countedClient
	logs   *bytes.Buffer
}

func openReleaseFixture(t *testing.T) *releaseFixture {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	sqldb, err := sql.Open("sqlite", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqldb.Close() })
	_, err = sqldb.ExecContext(t.Context(), `PRAGMA journal_mode = wal; CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB); INSERT INTO t (body) VALUES (zeroblob(65536))`)
	require.NoError(t, err)

	inner, err := NewReplicaClientFromURL("file://" + filepath.Join(dir, "replica"))
	require.NoError(t, err)
	client := &countedClient{ReplicaClient: inner}

	logs := &bytes.Buffer{}
	db := NewDB(dbPath)
	db.Logger = slog.New(slog.NewJSONHandler(logs, nil))
	db.MonitorInterval = 0
	db.ShutdownSyncTimeout = 0
	db.L0Retention = time.Hour
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	require.NoError(t, db.Open())
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	return &releaseFixture{db: db, sqldb: sqldb, client: client, logs: logs}
}

type releaseLogLine struct {
	Msg          string `json:"msg"`
	DeletedCount int    `json:"deleted_count"`
	Bytes        int64  `json:"bytes"`
	CoveringTXID uint64 `json:"covering_txid"`
}

func parseReleaseLogs(t *testing.T, data []byte) []releaseLogLine {
	t.Helper()
	var lines []releaseLogLine
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		var line releaseLogLine
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &line))
		lines = append(lines, line)
	}
	require.NoError(t, scanner.Err())
	return lines
}

func countLogMsg(t *testing.T, data []byte, msg string) int {
	t.Helper()
	var n int
	for _, line := range parseReleaseLogs(t, data) {
		if line.Msg == msg {
			n++
		}
	}
	return n
}

func releaseLogs(t *testing.T, data []byte) []releaseLogLine {
	t.Helper()
	var out []releaseLogLine
	for _, line := range parseReleaseLogs(t, data) {
		if line.Msg == "released local l0 files" {
			out = append(out, line)
		}
	}
	return out
}

func localL0Names(t *testing.T, db *DB) []string {
	t.Helper()
	ents, err := os.ReadDir(db.LTXLevelDir(0))
	require.NoError(t, err)
	names := make([]string, 0, len(ents))
	for _, ent := range ents {
		names = append(names, ent.Name())
	}
	return names
}

func TestDB_ReleaseCoveredLocalL0(t *testing.T) {
	t.Run("SnapshotReleasesCoveredOlderLocalL0", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		snapMin, snapMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.NotZero(t, snapMin)
		snapInfo, err := os.Stat(fix.db.LTXPath(0, snapMin, snapMax))
		require.NoError(t, err)
		require.NoError(t, fix.db.Replica.Sync(ctx))

		_, err = fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (x'01')`)
		require.NoError(t, err)
		require.NoError(t, fix.db.Sync(ctx))
		require.NoError(t, fix.db.Replica.Sync(ctx))
		newestMin, newestMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.Greater(t, newestMin, snapMax)

		posBefore, err := fix.db.Pos()
		require.NoError(t, err)
		laneSnapshotsBefore := countLogMsg(t, fix.logs.Bytes(), "lane snapshot")
		require.Equal(t, 1, laneSnapshotsBefore)
		callsBefore := fix.client.calls.Load()
		listsBefore := fix.client.lists.Load()

		_, err = fix.db.Snapshot(ctx)
		require.NoError(t, err)
		require.Equal(t, callsBefore+1, fix.client.calls.Load())
		require.Equal(t, listsBefore, fix.client.lists.Load())

		_, err = os.Stat(fix.db.LTXPath(0, snapMin, snapMax))
		require.True(t, os.IsNotExist(err))
		require.FileExists(t, fix.db.LTXPath(0, newestMin, newestMax))

		posAfter, err := fix.db.Pos()
		require.NoError(t, err)
		require.Equal(t, posBefore, posAfter)

		l0BeforeSync := localL0Names(t, fix.db)
		require.NoError(t, fix.db.Sync(ctx))
		require.Equal(t, laneSnapshotsBefore, countLogMsg(t, fix.logs.Bytes(), "lane snapshot"))
		require.Equal(t, l0BeforeSync, localL0Names(t, fix.db))

		rc, err := fix.client.OpenLTXFile(ctx, 0, snapMin, snapMax, 0, 0)
		require.NoError(t, err)
		require.NoError(t, rc.Close())

		released := releaseLogs(t, fix.logs.Bytes())
		require.Len(t, released, 1)
		require.Equal(t, 1, released[0].DeletedCount)
		require.Equal(t, snapInfo.Size(), released[0].Bytes)
		require.Equal(t, uint64(newestMax), released[0].CoveringTXID)
	})

	t.Run("SnapshotKeepsNewestLocalL0", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		snapMin, snapMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.NotZero(t, snapMin)
		require.NoError(t, fix.db.Replica.Sync(ctx))

		posBefore, err := fix.db.Pos()
		require.NoError(t, err)
		laneSnapshotsBefore := countLogMsg(t, fix.logs.Bytes(), "lane snapshot")

		_, err = fix.db.Snapshot(ctx)
		require.NoError(t, err)

		require.FileExists(t, fix.db.LTXPath(0, snapMin, snapMax))

		posAfter, err := fix.db.Pos()
		require.NoError(t, err)
		require.Equal(t, posBefore, posAfter)

		l0BeforeSync := localL0Names(t, fix.db)
		require.NoError(t, fix.db.Sync(ctx))
		require.Equal(t, laneSnapshotsBefore, countLogMsg(t, fix.logs.Bytes(), "lane snapshot"))
		require.Equal(t, l0BeforeSync, localL0Names(t, fix.db))

		rc, err := fix.client.OpenLTXFile(ctx, 0, snapMin, snapMax, 0, 0)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Empty(t, releaseLogs(t, fix.logs.Bytes()))
	})

	t.Run("L1CompactReleasesCoveredLocalL0Immediately", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		snapMin, snapMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.NoError(t, fix.db.Replica.Sync(ctx))

		_, err = fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (x'01')`)
		require.NoError(t, err)
		require.NoError(t, fix.db.Sync(ctx))
		require.NoError(t, fix.db.Replica.Sync(ctx))
		newestMin, newestMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.Greater(t, newestMin, snapMax)

		posBefore, err := fix.db.Pos()
		require.NoError(t, err)

		_, err = fix.db.Compact(ctx, 1)
		require.NoError(t, err)

		_, err = os.Stat(fix.db.LTXPath(0, snapMin, snapMax))
		require.True(t, os.IsNotExist(err))
		require.FileExists(t, fix.db.LTXPath(0, newestMin, newestMax))

		posAfter, err := fix.db.Pos()
		require.NoError(t, err)
		require.Equal(t, posBefore, posAfter)

		rc, err := fix.client.OpenLTXFile(ctx, 0, snapMin, snapMax, 0, 0)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
	})

	t.Run("UnuploadedLocalL0Stays", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		firstMin, firstMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.NoError(t, fix.db.Replica.Sync(ctx))

		_, err = fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (x'01')`)
		require.NoError(t, err)
		require.NoError(t, fix.db.Sync(ctx))
		secondMin, secondMax, err := fix.db.MaxLTX()
		require.NoError(t, err)

		_, err = fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (x'02')`)
		require.NoError(t, err)
		require.NoError(t, fix.db.Sync(ctx))
		thirdMin, thirdMax, err := fix.db.MaxLTX()
		require.NoError(t, err)

		_, err = fix.db.Snapshot(ctx)
		require.NoError(t, err)

		_, err = os.Stat(fix.db.LTXPath(0, firstMin, firstMax))
		require.True(t, os.IsNotExist(err))
		require.FileExists(t, fix.db.LTXPath(0, secondMin, secondMax))
		require.FileExists(t, fix.db.LTXPath(0, thirdMin, thirdMax))

		require.NoError(t, fix.db.Replica.Sync(ctx))
		_, err = fix.db.Snapshot(ctx)
		require.NoError(t, err)

		_, err = os.Stat(fix.db.LTXPath(0, secondMin, secondMax))
		require.True(t, os.IsNotExist(err))
		require.FileExists(t, fix.db.LTXPath(0, thirdMin, thirdMax))
	})

	t.Run("BusyExecSemSkipsReleaseAndNextEventRetries", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		snapMin, snapMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.NoError(t, fix.db.Replica.Sync(ctx))

		_, err = fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (x'01')`)
		require.NoError(t, err)
		require.NoError(t, fix.db.Sync(ctx))
		require.NoError(t, fix.db.Replica.Sync(ctx))
		newestMin, newestMax, err := fix.db.MaxLTX()
		require.NoError(t, err)

		require.NoError(t, fix.db.execSem.Acquire(ctx, 1))
		_, err = fix.db.Compact(ctx, 1)
		fix.db.execSem.Release(1)
		require.NoError(t, err)

		require.FileExists(t, fix.db.LTXPath(0, snapMin, snapMax))
		require.FileExists(t, fix.db.LTXPath(0, newestMin, newestMax))

		_, err = fix.db.Snapshot(ctx)
		require.NoError(t, err)

		_, err = os.Stat(fix.db.LTXPath(0, snapMin, snapMax))
		require.True(t, os.IsNotExist(err))
		require.FileExists(t, fix.db.LTXPath(0, newestMin, newestMax))
	})

	t.Run("LargeCoveredHeadIsCheckpointedPastAndReleased", func(t *testing.T) {
		ctx := t.Context()
		fix := openReleaseFixture(t)

		_, err := fix.sqldb.ExecContext(ctx, `INSERT INTO t (body) VALUES (randomblob(2097152))`)
		require.NoError(t, err)
		require.NoError(t, fix.db.ResetLocalState(ctx))
		require.NoError(t, fix.db.Sync(ctx))
		headMin, headMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		head, err := os.Stat(fix.db.LTXPath(0, headMin, headMax))
		require.NoError(t, err)
		require.GreaterOrEqual(t, head.Size(), int64(largeCoveredHeadBytes))
		require.NoError(t, fix.db.Replica.Sync(ctx))
		laneSnapshots := countLogMsg(t, fix.logs.Bytes(), "lane snapshot")

		_, err = fix.db.Compact(ctx, 1)
		require.NoError(t, err)
		require.FileExists(t, fix.db.LTXPath(0, headMin, headMax))

		require.NoError(t, fix.db.Sync(ctx))
		nextMin, nextMax, err := fix.db.MaxLTX()
		require.NoError(t, err)
		require.Equal(t, headMax+1, nextMin)
		next, err := os.Stat(fix.db.LTXPath(0, nextMin, nextMax))
		require.NoError(t, err)
		require.Less(t, next.Size(), int64(largeCoveredHeadBytes))
		require.NoError(t, fix.db.Replica.Sync(ctx))

		_, err = fix.db.Compact(ctx, 1)
		require.NoError(t, err)
		_, err = os.Stat(fix.db.LTXPath(0, headMin, headMax))
		require.True(t, os.IsNotExist(err))
		require.Equal(t, []string{filepath.Base(fix.db.LTXPath(0, nextMin, nextMax))}, localL0Names(t, fix.db))
		require.Equal(t, laneSnapshots, countLogMsg(t, fix.logs.Bytes(), "lane snapshot"))
		require.Equal(t, 1, countLogMsg(t, fix.logs.Bytes(), "checkpointed past a covered local l0 head so the next sync releases it"))
	})
}

func TestStore_IdleDatabasesAfterReleaseMakeNoCallsAndKeepLocalL0(t *testing.T) {
	total := map[int]int64{}
	for _, n := range []int{1, 100} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { total[n] = releaseAndIdleCompactionRounds(t, n) })
		})
	}
	if total[100] != 100*total[1] {
		t.Errorf("100 databases made %d replica calls and one made %d, want exactly 100 times as many", total[100], total[1])
	}
}

func releaseAndIdleCompactionRounds(t *testing.T, n int) int64 {
	ctx := context.Background()
	levels := CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
		{Level: 2, Interval: time.Hour},
		{Level: 3, Interval: 24 * time.Hour},
	}
	store := NewStore(nil, levels)
	store.L0Retention = 15 * time.Minute
	store.RetentionEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	dbs := make([]*countedDB, n)
	registered := make([]*DB, n)
	for i := range dbs {
		dbs[i] = registerCounted(t, store, dir, fmt.Sprint(i))
		registered[i] = store.FindDB(dbs[i].path)
	}

	calls := func() (sum int64) {
		for _, db := range dbs {
			sum += db.client.calls.Load()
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
	time.Sleep(24 * time.Hour)
	for _, db := range registered {
		store.pay(ctx, db)
	}
	synctest.Wait()

	wantLocal := make([][]string, n)
	for i, db := range registered {
		names := localL0Names(t, db)
		if len(names) != 1 {
			t.Fatalf("db %d has %v local L0 files after release, want only the newest file", i, names)
		}
		wantLocal[i] = names
	}

	settledCalls := calls()
	roundLevels := []*CompactionLevel{levels[1], levels[2], levels[3], store.SnapshotLevel()}
	for range 3 {
		time.Sleep(24 * time.Hour)
		synctest.Wait()
		for _, db := range registered {
			store.pay(ctx, db)
			for _, lvl := range roundLevels {
				if _, err := store.CompactDB(ctx, db, lvl); !errors.Is(err, ErrNoCompaction) {
					t.Fatalf("idle compaction level %d returned %v, want ErrNoCompaction", lvl.Level, err)
				}
			}
			db.releaseCoveredLocalL0(0)
		}
	}
	synctest.Wait()

	if idle := calls() - settledCalls; idle != 0 {
		t.Errorf("%d idle databases made %d replica calls across compaction rounds after release, want none", n, idle)
	}
	for i, db := range registered {
		if got := localL0Names(t, db); !slices.Equal(got, wantLocal[i]) {
			t.Errorf("db %d local L0 files=%v, want %v", i, got, wantLocal[i])
		}
	}

	for _, db := range dbs {
		if err := db.app.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(ctx); err != nil {
		t.Fatal(err)
	}
	return calls()
}
