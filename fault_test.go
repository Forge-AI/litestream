package litestream

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"
)

func TestSegmentFaults_AnAbsentSegmentIsFaultedOnceBeforeItsPagesAreRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "db")
	states := make([]byte, 8)
	binary.LittleEndian.PutUint32(states[0:], segmentPresent)
	require.NoError(t, os.WriteFile(path+"-segments", states, 0o600))

	socket := faultSocketPath(t)
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	var faulted []uint32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Lane    string `json:"lane"`
			Segment uint32 `json:"segment"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		require.Equal(t, path, req.Lane)
		faulted = append(faulted, req.Segment)
		f, err := os.OpenFile(path+"-segments", os.O_WRONLY, 0)
		require.NoError(t, err)
		var state [4]byte
		binary.LittleEndian.PutUint32(state[:], segmentPresent)
		_, err = f.WriteAt(state[:], int64(req.Segment)*4)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	db := &DB{path: path, FaultSocket: socket}
	faults, err := db.segmentFaults()
	require.NoError(t, err)
	defer faults.close()
	for _, pgno := range []uint32{1, segmentPages, segmentPages + 1, 2 * segmentPages, 3*segmentPages + 1} {
		require.NoError(t, faults.ensure(context.Background(), pgno))
	}
	require.Equal(t, []uint32{1}, faulted, "only the absent segment is faulted, and pages past the map are present")
}

func TestSegmentFaults_AWholeCopyHasNoFaults(t *testing.T) {
	db := &DB{path: filepath.Join(t.TempDir(), "db"), FaultSocket: "unused.sock"}
	faults, err := db.segmentFaults()
	require.NoError(t, err)
	require.Nil(t, faults)
	require.NoError(t, faults.ensure(context.Background(), 1))
}

func TestSegmentFaults_AFailedFaultFailsTheRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "db")
	require.NoError(t, os.WriteFile(path+"-segments", make([]byte, 4), 0o600))
	socket := faultSocketPath(t)
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no lane here follows it", http.StatusServiceUnavailable)
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	faults, err := (&DB{path: path, FaultSocket: socket}).segmentFaults()
	require.NoError(t, err)
	defer faults.close()
	require.ErrorContains(t, faults.ensure(context.Background(), 1), "no lane here follows it")
}

func TestSegmentFaults_PageStreamsEachAbsentSegmentOnce(t *testing.T) {
	const pageSize = 4096
	dir := t.TempDir()
	path := filepath.Join(dir, "db")
	states := make([]byte, 12)
	binary.LittleEndian.PutUint32(states[0:], segmentPresent)
	require.NoError(t, os.WriteFile(path+"-segments", states, 0o600))

	segmentBytes := func(segment uint32) []byte {
		b := make([]byte, segmentPages*pageSize)
		for i := range segmentPages {
			binary.LittleEndian.PutUint32(b[i*pageSize:], segment*segmentPages+uint32(i)+1)
		}
		return b
	}

	socket := faultSocketPath(t)
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	var (
		mu       sync.Mutex
		requests []uint32
		badPath  string
		badLane  string
	)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req faultReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		if r.URL.Path != "/pages" {
			badPath = r.URL.Path
		}
		if req.Lane != path {
			badLane = req.Lane
		}
		requests = append(requests, req.Segment)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(segmentBytes(req.Segment))
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	faults, err := (&DB{path: path, pageSize: pageSize, FaultSocket: socket}).segmentFaults()
	require.NoError(t, err)
	defer faults.close()
	faults.prefetch(5 * segmentPages)

	for pgno := uint32(1); pgno <= 5*segmentPages; pgno++ {
		p, err := faults.page(context.Background(), pgno)
		require.NoError(t, err)
		segment := (pgno - 1) / segmentPages
		if segment == 1 || segment == 2 {
			require.Equal(t, pgno, binary.LittleEndian.Uint32(p), "page %d", pgno)
			continue
		}
		require.Nil(t, p, "page %d", pgno)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, badPath)
	require.Empty(t, badLane)
	slices.Sort(requests)
	require.Equal(t, []uint32{1, 2}, requests)
}

func TestSnapshot_LevelStreamsAbsentSegments(t *testing.T) {
	ctx := t.Context()
	rec := &recordedFaults{}
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, true, rec.handler)

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, r, fix.copyBytes, fix.pageSize)
	require.NoError(t, r.Close())

	rec.assertPagesOnly(t, []uint32{1, 2})

	localAfter, err := os.ReadFile(fix.path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.localBefore, localAfter))

	sidecarAfter, err := os.ReadFile(fix.path + "-segments")
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.sidecarBefore, sidecarAfter))
}

func TestSnapshot_LaneStreamsAbsentSegments(t *testing.T) {
	ctx := t.Context()
	rec := &recordedFaults{}
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, true, rec.handler)

	var logs bytes.Buffer
	fix.db.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	require.NoError(t, fix.db.ResetLocalState(ctx))
	require.NoError(t, fix.db.Sync(ctx))
	fix.db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	var snapshotted bool
	scanner := bufio.NewScanner(&logs)
	for scanner.Scan() {
		var line struct {
			Msg    string `json:"msg"`
			Reason string `json:"reason"`
		}
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &line))
		if line.Msg == "lane snapshot" && strings.Contains(line.Reason, "snapshotting") {
			snapshotted = true
		}
	}
	require.NoError(t, scanner.Err())
	require.True(t, snapshotted)

	minTXID, maxTXID, err := fix.db.MaxLTX()
	require.NoError(t, err)
	require.NotZero(t, minTXID)
	ltxFile, err := os.Open(fix.db.LTXPath(0, minTXID, maxTXID))
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, ltxFile, fix.copyBytes, fix.pageSize)
	require.NoError(t, ltxFile.Close())

	rec.assertPagesOnly(t, []uint32{1, 2})

	localAfter, err := os.ReadFile(fix.path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.localBefore, localAfter))

	sidecarAfter, err := os.ReadFile(fix.path + "-segments")
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.sidecarBefore, sidecarAfter))
}

func TestSnapshot_ConcurrentWriteDoesNotLeakIntoSnapshot(t *testing.T) {
	ctx := t.Context()
	var (
		mu       sync.Mutex
		raced    bool
		writeErr error
		pages    []uint32
		faults   []uint32
	)
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, false, func(fix *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req faultReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if r.URL.Path == "/fault" {
				mu.Lock()
				faults = append(faults, req.Segment)
				mu.Unlock()
				http.Error(w, "unexpected /fault", http.StatusInternalServerError)
				return
			}
			mu.Lock()
			pages = append(pages, req.Segment)
			doRace := !raced
			raced = true
			mu.Unlock()
			if doRace {
				_, err := fix.sqldb.ExecContext(ctx, `UPDATE marker SET v = 2 WHERE id = 1`)
				mu.Lock()
				writeErr = err
				mu.Unlock()
			}
			start := int(req.Segment) * segmentPages * fix.pageSize
			end := min(start+segmentPages*fix.pageSize, len(fix.copyBytes))
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(fix.copyBytes[start:end])
		})
	})
	require.Greater(t, fix.markerSegment, uint32(1))

	snapPos, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	applyLTXToFile(t, r, restoredPath)
	require.NoError(t, r.Close())

	mu.Lock()
	require.True(t, raced)
	require.NoError(t, writeErr)
	require.ElementsMatch(t, []uint32{1, 2}, pages)
	require.Empty(t, faults)
	mu.Unlock()

	require.Equal(t, 1, queryMarker(t, ctx, restoredPath))

	require.NoError(t, fix.db.Sync(ctx))
	afterPos, err := fix.db.Pos()
	require.NoError(t, err)
	require.Greater(t, afterPos.TXID, snapPos.TXID)

	for txid := snapPos.TXID + 1; txid <= afterPos.TXID; txid++ {
		f, err := os.Open(fix.db.LTXPath(0, txid, txid))
		require.NoError(t, err)
		applyLTXToFile(t, f, restoredPath)
		require.NoError(t, f.Close())
	}

	require.Equal(t, 2, queryMarker(t, ctx, restoredPath))
}

func TestSnapshot_Pages204ReadsSegmentFromFile(t *testing.T) {
	ctx := t.Context()
	var (
		mu         sync.Mutex
		pages      []uint32
		faults     []uint32
		handlerErr error
	)
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, true, func(fix *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req faultReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if r.URL.Path == "/fault" {
				mu.Lock()
				faults = append(faults, req.Segment)
				mu.Unlock()
				http.Error(w, "unexpected /fault", http.StatusInternalServerError)
				return
			}
			mu.Lock()
			pages = append(pages, req.Segment)
			mu.Unlock()

			start := int(req.Segment) * segmentPages * fix.pageSize
			end := min(start+segmentPages*fix.pageSize, len(fix.copyBytes))
			if req.Segment == 1 {
				if err := landSegment(fix.path, req.Segment, fix.copyBytes[start:end], int64(start)); err != nil {
					mu.Lock()
					handlerErr = err
					mu.Unlock()
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(fix.copyBytes[start:end])
		})
	})

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, r, fix.copyBytes, fix.pageSize)
	require.NoError(t, r.Close())

	mu.Lock()
	require.NoError(t, handlerErr)
	require.ElementsMatch(t, []uint32{1, 2}, pages)
	require.Empty(t, faults)
	mu.Unlock()

	seg1Start := segmentPages * fix.pageSize
	seg2Start := 2 * segmentPages * fix.pageSize
	seg2End := min(3*segmentPages*fix.pageSize, len(fix.copyBytes))
	localAfter, err := os.ReadFile(fix.path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(fix.copyBytes[seg1Start:seg2Start], localAfter[seg1Start:seg2Start]))
	require.True(t, bytes.Equal(fix.localBefore[seg2Start:seg2End], localAfter[seg2Start:seg2End]))
}

func TestSnapshot_ShortPagesBodyFailsSnapshot(t *testing.T) {
	ctx := t.Context()
	const shortLen = 3*4096 + 100
	const needLen = 4 * 4096
	fix := newLazySnapshotFixture(t, []uint32{1, 2}, true, func(fix *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req faultReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			start := int(req.Segment) * segmentPages * fix.pageSize
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(fix.copyBytes[start : start+shortLen])
		})
	})

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()

	dec := ltx.NewDecoder(r)
	require.NoError(t, dec.DecodeHeader())
	pageData := make([]byte, fix.pageSize)
	var decodeErr error
	for {
		var phdr ltx.PageHeader
		if err := dec.DecodePage(&phdr, pageData); err != nil {
			decodeErr = err
			break
		}
	}
	require.Error(t, decodeErr)
	require.NotErrorIs(t, decodeErr, io.EOF)
	require.ErrorContains(t, decodeErr, "segment 1")
	require.ErrorContains(t, decodeErr, fmt.Sprint(shortLen))
	require.ErrorContains(t, decodeErr, fmt.Sprint(needLen))
}

func TestSnapshot_WholeDatabaseNeverDialsFaultSocket(t *testing.T) {
	ctx := t.Context()
	var dialed atomic.Int32
	fix := newLazySnapshotFixture(t, nil, true, func(_ *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			dialed.Add(1)
			http.Error(w, "fault socket must not be dialed", http.StatusInternalServerError)
		})
	})

	_, err := os.Stat(fix.path + "-segments")
	require.ErrorIs(t, err, os.ErrNotExist)

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, r, fix.copyBytes, fix.pageSize)
	require.NoError(t, r.Close())

	require.NoError(t, fix.db.ResetLocalState(ctx))
	require.NoError(t, fix.db.Sync(ctx))
	minTXID, maxTXID, err := fix.db.MaxLTX()
	require.NoError(t, err)
	ltxFile, err := os.Open(fix.db.LTXPath(0, minTXID, maxTXID))
	require.NoError(t, err)
	verifyLTXMatchesCopy(t, ltxFile, fix.copyBytes, fix.pageSize)
	require.NoError(t, ltxFile.Close())

	require.Zero(t, dialed.Load())
}

func TestSnapshot_PagesKeepsFourInFlight(t *testing.T) {
	ctx := t.Context()
	absent := []uint32{1, 2, 4, 5, 6, 7, 8, 9}
	release := make(map[uint32]chan struct{}, len(absent))
	for _, seg := range absent {
		release[seg] = make(chan struct{})
	}
	released := make(map[uint32]bool, len(absent))
	var (
		mu         sync.Mutex
		held       int
		maxHeld    int
		requested  []uint32
		badPath    []string
		handlerErr error
	)
	unlock := func(seg uint32) {
		mu.Lock()
		already := released[seg]
		released[seg] = true
		mu.Unlock()
		if !already {
			close(release[seg])
		}
	}

	arrived := make(chan uint32, len(absent)+8)
	fix := newLazySnapshotFixtureWithExtraRows(t, absent, true, 2200, func(fix *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				mu.Lock()
				handlerErr = err
				mu.Unlock()
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var req faultReq
			if err := json.Unmarshal(body, &req); err != nil {
				mu.Lock()
				handlerErr = err
				mu.Unlock()
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if r.URL.Path != "/pages" {
				mu.Lock()
				badPath = append(badPath, r.URL.Path)
				mu.Unlock()
				http.Error(w, "unexpected path", http.StatusNotFound)
				return
			}
			ch, ok := release[req.Segment]
			if !ok {
				mu.Lock()
				handlerErr = fmt.Errorf("unexpected segment %d", req.Segment)
				mu.Unlock()
				http.Error(w, "unexpected segment", http.StatusInternalServerError)
				return
			}

			mu.Lock()
			held++
			if held > maxHeld {
				maxHeld = held
			}
			requested = append(requested, req.Segment)
			mu.Unlock()

			arrived <- req.Segment

			select {
			case <-ch:
			case <-r.Context().Done():
				mu.Lock()
				held--
				mu.Unlock()
				return
			}

			mu.Lock()
			held--
			mu.Unlock()

			start := int(req.Segment) * segmentPages * fix.pageSize
			end := min(start+segmentPages*fix.pageSize, len(fix.copyBytes))
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(fix.copyBytes[start:end])
		})
	})
	t.Cleanup(func() {
		for _, seg := range absent {
			unlock(seg)
		}
	})

	sidecar := append(append([]byte(nil), fix.sidecarBefore...), make([]byte, 8)...)
	require.NoError(t, os.WriteFile(fix.path+"-segments", sidecar, 0o600))

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()

	var ltxBuf bytes.Buffer
	copyDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(&ltxBuf, r)
		copyDone <- err
	}()

	waitArrived := func(n int) []uint32 {
		t.Helper()
		got := make([]uint32, 0, n)
		for range n {
			select {
			case seg := <-arrived:
				got = append(got, seg)
			case err := <-copyDone:
				t.Fatalf("snapshot ended early: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for /pages request")
			}
		}
		return got
	}

	require.ElementsMatch(t, []uint32{1, 2, 4, 5}, waitArrived(segmentPagesInFlight))
	select {
	case seg := <-arrived:
		t.Fatalf("unexpected fifth in-flight segment %d", seg)
	case <-time.After(20 * time.Millisecond):
	}

	unlock(4)
	select {
	case seg := <-arrived:
		t.Fatalf("unexpected segment %d while earlier segment 1 is still blocked", seg)
	case <-time.After(20 * time.Millisecond):
	}

	unlock(1)
	require.Equal(t, []uint32{6}, waitArrived(1))

	unlock(2)
	require.ElementsMatch(t, []uint32{7, 8}, waitArrived(2))

	unlock(5)
	require.Equal(t, []uint32{9}, waitArrived(1))

	unlock(6)
	unlock(7)
	unlock(8)
	unlock(9)

	require.NoError(t, <-copyDone)
	require.NoError(t, r.Close())
	verifyLTXMatchesCopy(t, &ltxBuf, fix.copyBytes, fix.pageSize)

	mu.Lock()
	require.NoError(t, handlerErr)
	require.Empty(t, badPath)
	require.Equal(t, segmentPagesInFlight, maxHeld)
	require.Zero(t, held)
	require.ElementsMatch(t, absent, requested)
	mu.Unlock()
}

func TestSnapshot_PagesFailureStopsAndDrainsInFlight(t *testing.T) {
	ctx := t.Context()
	absent := []uint32{1, 2, 4, 5, 6, 7, 8, 9}
	triggerFail := make(chan struct{})
	releaseBlocked := make(chan struct{})
	var triggerOnce sync.Once
	fireFailure := func() {
		triggerOnce.Do(func() {
			close(triggerFail)
		})
	}
	var releaseOnce sync.Once
	unblockAll := func() {
		releaseOnce.Do(func() {
			close(releaseBlocked)
		})
	}

	var (
		mu           sync.Mutex
		requested    []uint32
		handlerErr   error
		failed       atomic.Bool
		afterFailure atomic.Int32
	)
	blockedArrived := make(chan uint32, len(absent)+8)
	exited := make(chan uint32, len(absent)+8)

	fix := newLazySnapshotFixtureWithExtraRows(t, absent, true, 2200, func(fix *lazySnapshotFixture) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				mu.Lock()
				handlerErr = err
				mu.Unlock()
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var req faultReq
			if err := json.Unmarshal(body, &req); err != nil {
				mu.Lock()
				handlerErr = err
				mu.Unlock()
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if failed.Load() {
				afterFailure.Add(1)
			}
			mu.Lock()
			requested = append(requested, req.Segment)
			mu.Unlock()

			if req.Segment < 4 {
				start := int(req.Segment) * segmentPages * fix.pageSize
				end := min(start+segmentPages*fix.pageSize, len(fix.copyBytes))
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(fix.copyBytes[start:end])
				return
			}

			blockedArrived <- req.Segment

			if req.Segment == 4 {
				select {
				case <-triggerFail:
					failed.Store(true)
					http.Error(w, "segment 4 unavailable", http.StatusServiceUnavailable)
				case <-r.Context().Done():
				}
				return
			}

			select {
			case <-r.Context().Done():
				exited <- req.Segment
			case <-releaseBlocked:
			}
		})
	})
	t.Cleanup(func() {
		fireFailure()
		unblockAll()
	})

	_, r, err := fix.db.SnapshotReader(ctx)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()

	copyDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, r)
		copyDone <- err
	}()

	gotBlocked := make([]uint32, 0, segmentPagesInFlight)
	for range segmentPagesInFlight {
		select {
		case seg := <-blockedArrived:
			gotBlocked = append(gotBlocked, seg)
		case err := <-copyDone:
			t.Fatalf("snapshot ended early: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for in-flight /pages requests")
		}
	}
	require.ElementsMatch(t, []uint32{4, 5, 6, 7}, gotBlocked)

	fireFailure()

	var copyErr error
	select {
	case copyErr = <-copyDone:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for snapshot to fail")
	}
	require.Error(t, copyErr)
	require.ErrorContains(t, copyErr, "segment 4")
	require.ErrorContains(t, copyErr, "segment 4 unavailable")
	require.NoError(t, r.Close())

	gotCanceled := make([]uint32, 0, segmentPagesInFlight-1)
	for range segmentPagesInFlight - 1 {
		select {
		case seg := <-exited:
			gotCanceled = append(gotCanceled, seg)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for in-flight /pages requests to drain")
		}
	}
	require.ElementsMatch(t, []uint32{5, 6, 7}, gotCanceled)

	select {
	case seg := <-blockedArrived:
		t.Fatalf("unexpected /pages request for segment %d after failure", seg)
	case <-time.After(20 * time.Millisecond):
	}

	mu.Lock()
	require.NoError(t, handlerErr)
	require.ElementsMatch(t, []uint32{1, 2, 4, 5, 6, 7}, requested)
	mu.Unlock()
	require.Zero(t, afterFailure.Load())
}

type faultReq struct {
	Lane    string `json:"lane"`
	Segment uint32 `json:"segment"`
}

type recordedFaults struct {
	mu      sync.Mutex
	pages   []uint32
	faults  []uint32
	badPath []string
	badLane []string
	err     error
}

func (rec *recordedFaults) handler(fix *lazySnapshotFixture) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req faultReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			rec.mu.Lock()
			rec.err = err
			rec.mu.Unlock()
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rec.mu.Lock()
		if req.Lane != fix.path {
			rec.badLane = append(rec.badLane, req.Lane)
		}
		switch r.URL.Path {
		case "/pages":
			rec.pages = append(rec.pages, req.Segment)
			rec.mu.Unlock()
			start := int(req.Segment) * segmentPages * fix.pageSize
			end := min(start+segmentPages*fix.pageSize, len(fix.copyBytes))
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(fix.copyBytes[start:end])
		case "/fault":
			rec.faults = append(rec.faults, req.Segment)
			rec.mu.Unlock()
			http.Error(w, "unexpected /fault", http.StatusInternalServerError)
		default:
			rec.badPath = append(rec.badPath, r.URL.Path)
			rec.mu.Unlock()
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	})
}

func (rec *recordedFaults) assertPagesOnly(t *testing.T, want []uint32) {
	t.Helper()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.NoError(t, rec.err)
	require.Empty(t, rec.badPath)
	require.Empty(t, rec.badLane)
	require.Empty(t, rec.faults)
	require.ElementsMatch(t, want, rec.pages)
}

type lazySnapshotFixture struct {
	path          string
	db            *DB
	sqldb         *sql.DB
	copyBytes     []byte
	localBefore   []byte
	sidecarBefore []byte
	pageSize      int
	markerSegment uint32
}

func newLazySnapshotFixture(t *testing.T, absent []uint32, passiveCheckpoint bool, buildHandler func(*lazySnapshotFixture) http.Handler) *lazySnapshotFixture {
	t.Helper()
	return newLazySnapshotFixtureWithExtraRows(t, absent, passiveCheckpoint, 300, buildHandler)
}

func newLazySnapshotFixtureWithExtraRows(t *testing.T, absent []uint32, passiveCheckpoint bool, extraRows int, buildHandler func(*lazySnapshotFixture) http.Handler) *lazySnapshotFixture {
	t.Helper()
	const pageSize = 4096
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "db")

	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=wal_autocheckpoint(0)", path)
	sqldb, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	sqldb.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqldb.Close() })

	_, err = sqldb.ExecContext(ctx, `PRAGMA page_size = 4096`)
	require.NoError(t, err)
	_, err = sqldb.ExecContext(ctx, `PRAGMA journal_mode = wal`)
	require.NoError(t, err)
	_, err = sqldb.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, body BLOB)`)
	require.NoError(t, err)

	insertRows := func(start, count int) {
		tx, err := sqldb.BeginTx(ctx, nil)
		require.NoError(t, err)
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO items (id, body) VALUES (?, ?)`)
		require.NoError(t, err)
		buf := make([]byte, 3800)
		for i := start; i < start+count; i++ {
			binary.LittleEndian.PutUint32(buf[0:4], uint32(i))
			for j := 4; j < len(buf); j++ {
				buf[j] = byte((i*31 + j) | 1)
			}
			_, err = stmt.ExecContext(ctx, i, buf)
			require.NoError(t, err)
		}
		require.NoError(t, stmt.Close())
		require.NoError(t, tx.Commit())
	}
	insertRows(1, 800)

	_, err = sqldb.ExecContext(ctx, `CREATE TABLE marker (id INTEGER PRIMARY KEY, v INTEGER)`)
	require.NoError(t, err)
	_, err = sqldb.ExecContext(ctx, `INSERT INTO marker (id, v) VALUES (1, 1)`)
	require.NoError(t, err)

	insertRows(801, extraRows)

	newDB := func(faultSocket string) *DB {
		db := NewDB(path)
		db.FaultSocket = faultSocket
		db.MonitorInterval = 0
		db.CheckpointInterval = 0
		db.MinCheckpointPageN = 1000000
		db.Replica = NewReplica(db)
		db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
		db.Replica.MonitorEnabled = false
		db.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		require.NoError(t, db.Open())
		return db
	}

	db := newDB("")
	require.NoError(t, db.Sync(ctx))
	require.NoError(t, db.Checkpoint(ctx, CheckpointModeTruncate))

	var markerRoot, seqRoot uint32
	require.NoError(t, sqldb.QueryRowContext(ctx, `SELECT rootpage FROM sqlite_master WHERE name = 'marker'`).Scan(&markerRoot))
	require.NoError(t, sqldb.QueryRowContext(ctx, `SELECT rootpage FROM sqlite_master WHERE name = '_litestream_seq'`).Scan(&seqRoot))

	if passiveCheckpoint {
		require.NoError(t, db.Close(context.Background()))
		var busy, logN, checkpointed int
		require.NoError(t, sqldb.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &logN, &checkpointed))
		require.Zero(t, busy)
		require.Equal(t, logN, checkpointed)
	}

	copyBytes, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Zero(t, len(copyBytes)%pageSize)
	pageCount := uint32(len(copyBytes) / pageSize)
	segmentCount := (pageCount + segmentPages - 1) / segmentPages
	require.GreaterOrEqual(t, segmentCount, uint32(4))

	absentSet := make(map[uint32]bool, len(absent))
	for _, seg := range absent {
		absentSet[seg] = true
	}
	markerSegment := (markerRoot - 1) / segmentPages
	require.False(t, absentSet[markerSegment])
	require.False(t, absentSet[(seqRoot-1)/segmentPages])

	if len(absent) > 0 {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		require.NoError(t, err)
		for _, seg := range absent {
			off := int64(seg) * segmentPages * pageSize
			n := min(int64(segmentPages*pageSize), int64(len(copyBytes))-off)
			zeros := make([]byte, n)
			require.False(t, bytes.Equal(zeros, copyBytes[off:off+n]))
			_, err = f.WriteAt(zeros, off)
			require.NoError(t, err)
			punchHole(f, off, n)
		}
		require.NoError(t, f.Sync())
		require.NoError(t, f.Close())

		sidecar := make([]byte, segmentCount*4)
		for seg := uint32(0); seg < segmentCount; seg++ {
			if !absentSet[seg] {
				binary.LittleEndian.PutUint32(sidecar[seg*4:], segmentPresent)
			}
		}
		require.NoError(t, os.WriteFile(path+"-segments", sidecar, 0o600))
	}

	fix := &lazySnapshotFixture{
		path:          path,
		sqldb:         sqldb,
		copyBytes:     copyBytes,
		pageSize:      pageSize,
		markerSegment: markerSegment,
	}

	socket := faultSocketPath(t)
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	server := &http.Server{Handler: buildHandler(fix)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	if passiveCheckpoint {
		db = newDB(socket)
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		require.NoError(t, db.Sync(ctx))
	} else {
		db.FaultSocket = socket
		t.Cleanup(func() { _ = db.Close(context.Background()) })
	}
	fix.db = db

	fix.localBefore, err = os.ReadFile(path)
	require.NoError(t, err)
	if len(absent) > 0 {
		fix.sidecarBefore, err = os.ReadFile(path + "-segments")
		require.NoError(t, err)
	}
	return fix
}

func landSegment(path string, segment uint32, data []byte, offset int64) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.WriteAt(data, offset); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	sf, err := os.OpenFile(path+"-segments", os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	var state [4]byte
	binary.LittleEndian.PutUint32(state[:], segmentPresent)
	if _, err := sf.WriteAt(state[:], int64(segment)*4); err != nil {
		_ = sf.Close()
		return err
	}
	return sf.Close()
}

func verifyLTXMatchesCopy(t *testing.T, r io.Reader, copyBytes []byte, pageSize int) {
	t.Helper()
	dec := ltx.NewDecoder(r)
	require.NoError(t, dec.DecodeHeader())
	hdr := dec.Header()
	require.Equal(t, uint32(pageSize), hdr.PageSize)
	wantPages := uint32(len(copyBytes) / pageSize)
	require.Equal(t, wantPages, hdr.Commit)

	pageData := make([]byte, pageSize)
	var seen uint32
	for {
		var phdr ltx.PageHeader
		err := dec.DecodePage(&phdr, pageData)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		seen++
		require.Equal(t, seen, phdr.Pgno)
		off := int(phdr.Pgno-1) * pageSize
		if !bytes.Equal(copyBytes[off:off+pageSize], pageData) {
			t.Fatalf("page %d mismatch", phdr.Pgno)
		}
	}
	require.NoError(t, dec.Close())
	require.Equal(t, wantPages, seen)
}

func applyLTXToFile(t *testing.T, r io.Reader, dstPath string) {
	t.Helper()
	dec := ltx.NewDecoder(r)
	require.NoError(t, dec.DecodeHeader())
	hdr := dec.Header()

	rf, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR, 0o600)
	require.NoError(t, err)
	defer func() { _ = rf.Close() }()

	pageData := make([]byte, hdr.PageSize)
	for {
		var phdr ltx.PageHeader
		err := dec.DecodePage(&phdr, pageData)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		_, err = rf.WriteAt(pageData, int64(phdr.Pgno-1)*int64(hdr.PageSize))
		require.NoError(t, err)
	}
	require.NoError(t, dec.Close())
	require.NoError(t, rf.Truncate(int64(hdr.Commit)*int64(hdr.PageSize)))
}

func queryMarker(t *testing.T, ctx context.Context, dbPath string) int {
	t.Helper()
	d, err := sql.Open("sqlite", dbPath)
	require.NoError(t, err)

	var integrity string
	require.NoError(t, d.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity))
	require.Equal(t, "ok", integrity)

	var rowCount int
	require.NoError(t, d.QueryRowContext(ctx, `SELECT COUNT(*) FROM items`).Scan(&rowCount))
	require.Equal(t, 1100, rowCount)

	var v int
	require.NoError(t, d.QueryRowContext(ctx, `SELECT v FROM marker WHERE id = 1`).Scan(&v))
	require.NoError(t, d.Close())
	_ = os.Remove(dbPath + "-wal")
	_ = os.Remove(dbPath + "-shm")
	return v
}

func faultSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fs")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "fault.sock")
}
