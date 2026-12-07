package litestream

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

type blockingL1WriteClient struct {
	ReplicaClient
	entered  chan struct{}
	canceled chan struct{}
	release  chan struct{}
	returned atomic.Bool
	l1Writes atomic.Int64
}

func (c *blockingL1WriteClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level != 1 {
		return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	}
	if c.l1Writes.Add(1) > 1 {
		return nil, errors.New("unexpected level-1 write")
	}
	close(c.entered)
	<-ctx.Done()
	if c.canceled != nil {
		close(c.canceled)
	}
	if c.release != nil {
		<-c.release
	}
	c.returned.Store(true)
	return nil, ctx.Err()
}

func setupUnregisterPayDB(t *testing.T, client *blockingL1WriteClient) (*Store, *DB, *sql.DB) {
	t.Helper()
	ctx := t.Context()
	store := NewStore(nil, CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: time.Minute},
	})
	store.L0Retention = 0
	store.RetentionEnabled = false
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	dir := t.TempDir()
	path := filepath.Join(dir, "db")
	create, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := create.ExecContext(ctx, `CREATE TABLE t (id INT)`); err != nil {
		t.Fatal(err)
	}
	if err := create.Close(); err != nil {
		t.Fatal(err)
	}

	client.ReplicaClient = &testReplicaClient{dir: filepath.Join(dir, "replica")}
	db := NewDB(path)
	db.SyncDriven = true
	db.RetentionEnabled = false
	db.Replica = NewReplicaWithClient(db, client)
	registered, err := store.RegisterDB(db)
	if err != nil {
		t.Fatal(err)
	}

	app, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })

	if _, err := app.ExecContext(ctx, `INSERT INTO t VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SyncDB(ctx, path, true, false); err != nil {
		t.Fatal(err)
	}
	return store, registered, app
}

func TestStore_UnregisterDBWaitsForInFlightPay(t *testing.T) {
	t.Run("SyncDB", func(t *testing.T) {
		ctx := t.Context()
		client := &blockingL1WriteClient{
			entered:  make(chan struct{}),
			canceled: make(chan struct{}),
			release:  make(chan struct{}),
		}
		store, db, app := setupUnregisterPayDB(t, client)
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(client.release) }) }
		t.Cleanup(release)

		if _, err := app.ExecContext(ctx, `INSERT INTO t VALUES (2)`); err != nil {
			t.Fatal(err)
		}
		synced := make(chan error, 1)
		go func() {
			_, err := store.SyncDB(ctx, db.Path(), true, false)
			synced <- err
		}()
		<-client.entered

		unregistered := make(chan error, 1)
		go func() {
			unregistered <- store.UnregisterDB(ctx, db.Path())
		}()
		<-client.canceled

		select {
		case err := <-unregistered:
			t.Fatalf("UnregisterDB returned (%v) while compaction write was still blocked", err)
		default:
		}

		release()
		if err := <-unregistered; err != nil {
			t.Fatalf("UnregisterDB: %v", err)
		}
		if !client.returned.Load() {
			t.Fatal("UnregisterDB returned before WriteLTXFile returned")
		}
		if err := <-synced; err != nil {
			t.Fatalf("SyncDB: %v", err)
		}

		store.mu.Lock()
		store.owed[1][db] = struct{}{}
		store.mu.Unlock()
		store.pay(ctx, db)
		db.pay(ctx)
		if got := client.l1Writes.Load(); got != 1 {
			t.Fatalf("level-1 writes after UnregisterDB = %d, want 1", got)
		}
	})

	t.Run("DirectPay", func(t *testing.T) {
		ctx := t.Context()
		client := &blockingL1WriteClient{
			entered: make(chan struct{}),
		}
		store, db, app := setupUnregisterPayDB(t, client)

		if _, err := app.ExecContext(ctx, `INSERT INTO t VALUES (2)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.Replica.Sync(ctx); err != nil {
			t.Fatal(err)
		}

		paid := make(chan struct{})
		go func() {
			defer close(paid)
			store.pay(context.Background(), db)
		}()
		<-client.entered

		if err := store.UnregisterDB(ctx, db.Path()); err != nil {
			t.Fatalf("UnregisterDB: %v", err)
		}
		if !client.returned.Load() {
			t.Fatal("UnregisterDB returned before WriteLTXFile returned")
		}
		<-paid

		store.mu.Lock()
		store.owed[1][db] = struct{}{}
		store.mu.Unlock()
		store.pay(context.Background(), db)
		db.pay(context.Background())
		if got := client.l1Writes.Load(); got != 1 {
			t.Fatalf("level-1 writes after UnregisterDB = %d, want 1", got)
		}
	})
}
