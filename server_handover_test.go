package litestream_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
)

func TestServer_HandoverRefusesAReplicaAdvancedAfterRestore(t *testing.T) {
	for _, route := range []string{"/register", "/register-driven", "/start"} {
		for _, level := range []int{0, litestream.SnapshotLevel} {
			t.Run(fmt.Sprintf("%s/level=%d", route, level), func(t *testing.T) {
				ctx := t.Context()
				dir := t.TempDir()
				remote := file.NewReplicaClient(filepath.Join(dir, "replica"))
				publisher := openHandoverPublisher(t, filepath.Join(dir, "outgoing.db"), remote)
				t.Cleanup(func() { _ = publisher.Close(ctx) })
				app := openServerSQLDB(t, ctx, publisher.Path())
				t.Cleanup(func() { _ = app.Close() })
				_, err := app.ExecContext(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
				require.NoError(t, err)
				require.NoError(t, publisher.SyncAndWait(ctx))
				claim, err := publisher.Pos()
				require.NoError(t, err)

				restoredPath := filepath.Join(dir, "incoming.db")
				options := litestream.NewRestoreOptions()
				options.OutputPath = restoredPath
				require.NoError(t, litestream.NewReplicaWithClient(nil, remote).Restore(ctx, options))
				_, err = app.ExecContext(ctx, "INSERT INTO t VALUES (2)")
				require.NoError(t, err)
				require.NoError(t, publisher.SyncAndWait(ctx))
				if level == litestream.SnapshotLevel {
					_, err = publisher.Snapshot(ctx)
					require.NoError(t, err)
				}
				head, err := publisher.Replica.MaxLTXFileInfo(ctx, level)
				require.NoError(t, err)
				require.Greater(t, head.MaxTXID, claim.TXID)
				require.NoError(t, publisher.Close(ctx))

				files := func() map[string]string {
					contents := make(map[string]string)
					require.NoError(t, filepath.WalkDir(remote.Path(), func(path string, entry fs.DirEntry, err error) error {
						if err != nil || entry.IsDir() {
							return err
						}
						data, err := os.ReadFile(path)
						contents[path] = string(data)
						return err
					}))
					return contents
				}
				before := files()
				store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
				store.CompactionMonitorEnabled = false
				require.NoError(t, store.Open(ctx))
				t.Cleanup(func() { _ = store.Close(ctx) })
				if route == "/start" {
					stopped := litestream.NewDB(restoredPath)
					stopped.SyncDriven = true
					stopped.Replica = litestream.NewReplicaWithClient(stopped, remote)
					_, err := store.RegisterDB(stopped)
					require.NoError(t, err)
					require.NoError(t, store.DisableDB(ctx, restoredPath))
				}
				server := litestream.NewServer(store)
				server.SocketPath = testSocketPath(t)
				require.NoError(t, server.Start())
				t.Cleanup(func() { _ = server.Close() })
				client := newSocketClient(t, server.SocketPath)
				body := fmt.Sprintf(`{"path":%q,"replica_url":%q,"handover_txid":%d,"auto_recover":true}`, restoredPath, "file://"+remote.Path(), claim.TXID)
				response, err := client.Post("http://localhost"+route, "application/json", strings.NewReader(body))
				require.NoError(t, err)
				defer response.Body.Close()
				require.Equal(t, http.StatusConflict, response.StatusCode)
				var refused litestream.ErrorResponse
				require.NoError(t, json.NewDecoder(response.Body).Decode(&refused))
				require.Contains(t, refused.Error, litestream.ErrHandoverBehindReplica.Error())
				db := store.FindDB(restoredPath)
				require.NotNil(t, db)
				levelPath := remote.LTXLevelDir(0)
				unavailable := filepath.Join(dir, "replica-unavailable")
				require.NoError(t, os.Rename(levelPath, unavailable))
				require.NoError(t, os.WriteFile(levelPath, nil, 0o600))
				_, err = db.ProveHandover(ctx)
				require.ErrorContains(t, err, "get replica position")
				require.NoError(t, os.Remove(levelPath))
				require.NoError(t, os.Rename(unavailable, levelPath))
				for range 2 {
					_, err := db.ProveHandover(ctx)
					require.ErrorIs(t, err, litestream.ErrHandoverBehindReplica)
					require.ErrorIs(t, db.SyncAndWait(ctx), litestream.ErrHandoverBehindReplica)
				}
				require.NoError(t, store.UnregisterDB(ctx, restoredPath))
				require.Nil(t, store.FindDB(restoredPath))
				require.Equal(t, before, files(), "the refused writer changed replica history")

				options.OutputPath = filepath.Join(dir, "recovered.db")
				require.NoError(t, litestream.NewReplicaWithClient(nil, remote).Restore(ctx, options))
				recovered := openServerSQLDB(t, ctx, options.OutputPath)
				defer recovered.Close()
				var rows int
				require.NoError(t, recovered.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&rows))
				require.Equal(t, 2, rows)
			})
		}
	}
}

var (
	listCountOnce    sync.Once
	listCountClients sync.Map
)

// listCountURL serves a file replica at path through a listRecorder, so a
// database the server builds from the URL reports its listings.
func listCountURL(t *testing.T, path string) (string, *listRecorder) {
	t.Helper()
	listCountOnce.Do(func() {
		litestream.RegisterReplicaClientFactory("listcount", func(_, _, urlPath string, _ url.Values, _ *url.Userinfo) (litestream.ReplicaClient, error) {
			client, ok := listCountClients.Load("/" + strings.TrimPrefix(urlPath, "/"))
			if !ok {
				return nil, fmt.Errorf("no counted replica at %s", urlPath)
			}
			return client.(*listRecorder), nil
		})
	})
	client := &listRecorder{ReplicaClient: file.NewReplicaClient(path)}
	listCountClients.Store(path, client)
	t.Cleanup(func() { listCountClients.Delete(path) })
	return "listcount://" + path, client
}

// landTrustedCopy publishes a chain and restores its end into landed, the
// copy a SandSQL take lands and claims as trusted.
func landTrustedCopy(t *testing.T, ctx context.Context, dir, landed string) (*file.ReplicaClient, ltx.TXID) {
	t.Helper()
	remote := file.NewReplicaClient(filepath.Join(dir, "replica"))
	publisher := openHandoverPublisher(t, filepath.Join(dir, "outgoing.db"), remote)
	app := openServerSQLDB(t, ctx, publisher.Path())
	_, err := app.ExecContext(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, body BLOB)")
	require.NoError(t, err)
	insertHandoverRows(t, ctx, app, 1, 64)
	require.NoError(t, publisher.SyncAndWait(ctx))
	insertHandoverRows(t, ctx, app, 65, 64)
	require.NoError(t, publisher.SyncAndWait(ctx))
	claim, err := publisher.Pos()
	require.NoError(t, err)
	require.NoError(t, publisher.Close(ctx))
	require.NoError(t, app.Close())

	options := litestream.NewRestoreOptions()
	options.OutputPath = landed
	require.NoError(t, litestream.NewReplicaWithClient(nil, remote).Restore(ctx, options))
	return remote, claim.TXID
}

func commitPastTheClaim(t *testing.T, ctx context.Context, app *sql.DB, first int) {
	t.Helper()
	insertHandoverRows(t, ctx, app, first, 3)
	_, err := app.ExecContext(ctx, "UPDATE t SET body = randomblob(4000) WHERE id = 10")
	require.NoError(t, err)
	_, err = app.ExecContext(ctx, "DELETE FROM t WHERE id = 20")
	require.NoError(t, err)
}

func requireRestoredRows(t *testing.T, ctx context.Context, remote *file.ReplicaClient, app *sql.DB) {
	t.Helper()
	options := litestream.NewRestoreOptions()
	options.OutputPath = filepath.Join(t.TempDir(), "restored.db")
	require.NoError(t, litestream.NewReplicaWithClient(nil, remote).Restore(ctx, options))
	restored := openServerSQLDB(t, ctx, options.OutputPath)
	defer restored.Close()
	const digest = `SELECT count(*), group_concat(id || ':' || hex(body), ',') FROM (SELECT id, body FROM t ORDER BY id)`
	var wantN, gotN int
	var want, got string
	require.NoError(t, app.QueryRowContext(ctx, digest).Scan(&wantN, &want))
	require.NoError(t, restored.QueryRowContext(ctx, digest).Scan(&gotN, &got))
	require.Equal(t, wantN, gotN, "restored rows")
	require.True(t, want == got, "the replica restores other row contents than the primary holds")
}

func postJSON(t *testing.T, client *http.Client, route, body string, into any) {
	t.Helper()
	response, err := client.Post("http://localhost"+route, "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		var refused litestream.ErrorResponse
		_ = json.NewDecoder(response.Body).Decode(&refused)
		t.Fatalf("%s answered %d: %s", route, response.StatusCode, refused.Error)
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(into))
}

func TestServer_TrustedHandoverListsNothingAndShipsFromTheClaim(t *testing.T) {
	for _, route := range []string{"/register", "/register-driven", "/start"} {
		t.Run(route, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			landed := filepath.Join(dir, "incoming.db")
			remote, claim := landTrustedCopy(t, ctx, dir, landed)
			replicaURL, counted := listCountURL(t, remote.Path())
			head := filepath.Join(remote.Path(), "head")

			app := openServerSQLDB(t, ctx, landed)
			t.Cleanup(func() { _ = app.Close() })
			commitPastTheClaim(t, ctx, app, 129)

			store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
			require.NoError(t, store.Open(ctx))
			t.Cleanup(func() { _ = store.Close(ctx) })
			if route == "/start" {
				stopped := litestream.NewDB(landed)
				stopped.SyncDriven = true
				stopped.Replica = litestream.NewReplicaWithClient(stopped, counted)
				stopped.Replica.HeadKey = head
				_, err := store.RegisterDB(stopped)
				require.NoError(t, err)
				require.NoError(t, store.DisableDB(ctx, landed))
			}
			server := litestream.NewServer(store)
			server.SocketPath = testSocketPath(t)
			require.NoError(t, server.Start())
			t.Cleanup(func() { _ = server.Close() })

			end := walEndPastTheLanding(t, landed)
			body := fmt.Sprintf(`{"path":%q,"replica_url":%q,"head":%q,"handover_txid":%d,"handover_wal":{"salt":%d,"frames":%d},"handover_trusted":true}`, landed, replicaURL, head, claim, end.Salt, end.Frames)
			var proof *litestream.HandoverProof
			if route == "/start" {
				var started litestream.StartResponse
				postJSON(t, newSocketClient(t, server.SocketPath), route, body, &started)
				require.Equal(t, uint64(claim), started.TXID)
				proof = started.Handover
			} else {
				var registered litestream.RegisterDatabaseResponse
				postJSON(t, newSocketClient(t, server.SocketPath), route, body, &registered)
				require.Equal(t, "registered", registered.Status)
				proof = registered.Handover
			}
			require.Equal(t, &litestream.HandoverProof{Continued: true, TXID: uint64(claim)}, proof)

			db := store.FindDB(landed)
			require.NotNil(t, db)
			require.NoError(t, db.SyncAndWait(ctx))
			insertHandoverRows(t, ctx, app, 132, 1)
			require.NoError(t, db.SyncAndWait(ctx))
			early, uploaded := counted.listsBeforeUpload()
			require.Zero(t, early, "a trusted %s listed the replica before its first upload", route)
			require.GreaterOrEqual(t, len(uploaded), 2)
			require.Equal(t, []ltx.TXID{claim + 1, claim + 1}, uploaded[:2], "a trusted %s must ship from the claim", route)
			requireGaplessReplica(t, ctx, remote)

			require.NoError(t, store.UnregisterDB(ctx, landed))
			text, err := os.ReadFile(head)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%s%016x", litestream.HeadClosedPrefix, uint64(db.Replica.Pos().TXID)), string(text))
			requireRestoredRows(t, ctx, remote, app)
		})
	}
}

func replicaFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	contents := make(map[string]string)
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		contents[path] = string(data)
		return err
	}))
	return contents
}

func TestServer_TrustedHandoverRefusesAWALRestartedSinceTheClaim(t *testing.T) {
	for _, route := range []string{"/register", "/register-driven", "/start"} {
		t.Run(route, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			landed := filepath.Join(dir, "incoming.db")
			remote, claim := landTrustedCopy(t, ctx, dir, landed)
			replicaURL, counted := listCountURL(t, remote.Path())
			head := filepath.Join(remote.Path(), "head")

			app := openServerSQLDB(t, ctx, landed)
			t.Cleanup(func() { _ = app.Close() })
			commitPastTheClaim(t, ctx, app, 129)
			end := walEndPastTheLanding(t, landed)
			require.NotZero(t, end.Salt)
			var busy, frames, folded int
			require.NoError(t, app.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &folded))
			require.Equal(t, frames, folded, "the checkpoint must fold every frame so the next commit restarts the wal")
			insertHandoverRows(t, ctx, app, 140, 1)
			restarted := walEndPastTheLanding(t, landed)
			require.NotEqual(t, end.Salt, restarted.Salt, "the commit after the checkpoint must restart the wal")
			before := replicaFiles(t, remote.Path())

			store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
			store.CompactionMonitorEnabled = false
			require.NoError(t, store.Open(ctx))
			t.Cleanup(func() { _ = store.Close(ctx) })
			if route == "/start" {
				stopped := litestream.NewDB(landed)
				stopped.SyncDriven = true
				stopped.Replica = litestream.NewReplicaWithClient(stopped, counted)
				stopped.Replica.HeadKey = head
				_, err := store.RegisterDB(stopped)
				require.NoError(t, err)
				require.NoError(t, store.DisableDB(ctx, landed))
			}
			server := litestream.NewServer(store)
			server.SocketPath = testSocketPath(t)
			require.NoError(t, server.Start())
			t.Cleanup(func() { _ = server.Close() })

			body := fmt.Sprintf(`{"path":%q,"replica_url":%q,"head":%q,"handover_txid":%d,"handover_wal":{"salt":%d,"frames":%d},"handover_trusted":true}`, landed, replicaURL, head, claim, end.Salt, end.Frames)
			response, err := newSocketClient(t, server.SocketPath).Post("http://localhost"+route, "application/json", strings.NewReader(body))
			require.NoError(t, err)
			defer response.Body.Close()
			require.Equal(t, http.StatusConflict, response.StatusCode)
			var refused litestream.ErrorResponse
			require.NoError(t, json.NewDecoder(response.Body).Decode(&refused))
			require.Contains(t, refused.Error, litestream.ErrHandoverWALRestarted.Error())
			require.Contains(t, refused.Error, fmt.Sprintf("claimed salt=%016x wal salt=%016x", end.Salt, restarted.Salt))

			db := store.FindDB(landed)
			require.NotNil(t, db)
			for range 2 {
				_, err := db.ProveHandover(ctx)
				require.ErrorIs(t, err, litestream.ErrHandoverWALRestarted)
				require.ErrorIs(t, db.SyncAndWait(ctx), litestream.ErrHandoverWALRestarted)
			}
			require.NoError(t, store.UnregisterDB(ctx, landed))
			require.Equal(t, before, replicaFiles(t, remote.Path()), "the refused claim changed the replica")
			early, uploaded := counted.listsBeforeUpload()
			require.Zero(t, early, "the refused claim listed the replica")
			require.Empty(t, uploaded, "the refused claim uploaded")
		})
	}
}

func TestServer_TrustedHandoverListsNothingAtAnyDatabaseCount(t *testing.T) {
	counts := make(map[int][]int)
	for _, n := range []int{1, 64} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			remote, claim := landTrustedCopy(t, ctx, dir, filepath.Join(dir, "landed.db"))

			store := litestream.NewStore(nil, litestream.CompactionLevels{{Level: 0}})
			require.NoError(t, store.Open(ctx))
			t.Cleanup(func() { _ = store.Close(ctx) })
			server := litestream.NewServer(store)
			server.SocketPath = testSocketPath(t)
			require.NoError(t, server.Start())
			t.Cleanup(func() { _ = server.Close() })
			client := newSocketClient(t, server.SocketPath)

			paths := make([]string, n)
			apps := make([]*sql.DB, n)
			counted := make([]*listRecorder, n)
			replicas := make([]*file.ReplicaClient, n)
			for i := range n {
				bucket := filepath.Join(dir, fmt.Sprintf("replica-%d", i))
				require.NoError(t, os.CopyFS(bucket, os.DirFS(remote.Path())))
				replicas[i] = file.NewReplicaClient(bucket)
				paths[i] = filepath.Join(dir, fmt.Sprintf("db-%d.db", i))
				landed, err := os.ReadFile(filepath.Join(dir, "landed.db"))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(paths[i], landed, 0o600))
				apps[i] = openServerSQLDB(t, ctx, paths[i])
				t.Cleanup(func() { _ = apps[i].Close() })
				commitPastTheClaim(t, ctx, apps[i], 129)

				var replicaURL string
				replicaURL, counted[i] = listCountURL(t, bucket)
				var registered litestream.RegisterDatabaseResponse
				end := walEndPastTheLanding(t, paths[i])
				postJSON(t, client, "/register-driven", fmt.Sprintf(`{"path":%q,"replica_url":%q,"handover_txid":%d,"handover_wal":{"salt":%d,"frames":%d},"handover_trusted":true}`, paths[i], replicaURL, claim, end.Salt, end.Frames), &registered)
				require.Equal(t, &litestream.HandoverProof{Continued: true, TXID: uint64(claim)}, registered.Handover)
			}
			for i := range n {
				require.NoError(t, store.FindDB(paths[i]).SyncAndWait(ctx))
				early, uploaded := counted[i].listsBeforeUpload()
				counts[n] = append(counts[n], early)
				require.Equal(t, []ltx.TXID{claim + 1, claim + 1}, uploaded[:2], "database %d of %d", i, n)
			}
			for i := range n {
				requireRestoredRows(t, ctx, replicas[i], apps[i])
			}
		})
	}
	require.Equal(t, []int{0}, counts[1], "listings before the first upload at N=1")
	require.Equal(t, slices.Repeat([]int{0}, 64), counts[64], "listings before the first upload at N=64")
}
