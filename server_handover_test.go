package litestream_test

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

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
