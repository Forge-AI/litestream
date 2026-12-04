package litestream

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSnapshot_LaneRefusesUnderAQuarterFreeThenRetries(t *testing.T) {
	ctx := t.Context()
	rec := &recordedFaults{}
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, true, rec.handler)
	fix.db.FullSnapshotKeepsAQuarterFree = true

	const disk = uint64(1) << 40
	need := uint64(len(fix.copyBytes))
	original := diskSpace
	t.Cleanup(func() { diskSpace = original })
	var checked []string
	diskSpace = func(path string) (uint64, uint64, error) {
		checked = append(checked, path)
		return disk/4 + need - 1, disk, nil
	}

	require.NoError(t, fix.db.ResetLocalState(ctx))
	err := fix.db.Sync(ctx)
	require.ErrorIs(t, err, ErrDiskFull)
	require.ErrorContains(t, err, "under a quarter of the disk")
	require.Equal(t, []string{filepath.Dir(fix.path)}, checked)

	var staged []string
	require.NoError(t, filepath.WalkDir(fix.db.LTXDir(), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && (strings.HasSuffix(path, ".tmp") || strings.HasSuffix(path, ".ltx")) {
			staged = append(staged, path)
		}
		return nil
	}))
	require.Empty(t, staged)
	rec.assertPagesOnly(t, nil)

	localAfter, err := os.ReadFile(fix.path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.localBefore, localAfter))
	sidecarAfter, err := os.ReadFile(fix.path + "-segments")
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.sidecarBefore, sidecarAfter))

	diskSpace = func(string) (uint64, uint64, error) {
		return disk/4 + need, disk, nil
	}
	require.NoError(t, fix.db.Sync(ctx))

	minTXID, maxTXID, err := fix.db.MaxLTX()
	require.NoError(t, err)
	ltxFile, err := os.Open(fix.db.LTXPath(0, minTXID, maxTXID))
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, ltxFile, fix.copyBytes, fix.pageSize)
	require.NoError(t, ltxFile.Close())
	rec.assertPagesOnly(t, []uint32{1, 2})
}
