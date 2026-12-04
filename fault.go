package litestream

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
)

const (
	segmentPages         = 256
	segmentPresent       = 1
	segmentPagesInFlight = 4
)

type segmentFetch struct {
	segment uint32
	done    chan struct{}
	pages   []byte
	present bool
}

type segmentFaults struct {
	lane        string
	pageSize    int
	segments    *os.File
	client      *http.Client
	present     uint32
	checked     bool
	streamCtx   context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	errMu       sync.Mutex
	streamErr   error
	window      []*segmentFetch
	lastSegment uint32
	nextSegment uint32
}

func (db *DB) segmentFaults() (*segmentFaults, error) {
	if db.FaultSocket == "" {
		return nil, nil
	}
	segments, err := os.Open(db.path + "-segments")
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("open segment map: %w", err)
	}
	socket := db.FaultSocket
	return &segmentFaults{
		lane:     db.path,
		pageSize: db.pageSize,
		segments: segments,
		client: &http.Client{Transport: &http.Transport{
			MaxIdleConnsPerHost: segmentPagesInFlight,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socket)
			},
		}},
	}, nil
}

func (f *segmentFaults) prefetch(commit uint32) {
	if f == nil || commit == 0 {
		return
	}
	f.lastSegment = (commit - 1) / segmentPages
}

func (f *segmentFaults) close() {
	if f == nil {
		return
	}
	if f.cancel != nil {
		f.cancel()
	}
	f.wg.Wait()
	f.client.CloseIdleConnections()
	_ = f.segments.Close()
}

func (f *segmentFaults) ensure(ctx context.Context, pgno uint32) error {
	if f == nil {
		return nil
	}
	if err := f.failed(); err != nil {
		return err
	}
	segment := (pgno - 1) / segmentPages
	if f.checked && f.present == segment {
		return nil
	}
	present, err := f.landed(segment)
	if err != nil {
		return err
	}
	if !present {
		if err := f.fault(ctx, segment); err != nil {
			return err
		}
		if present, err = f.landed(segment); err != nil {
			return err
		} else if !present {
			return fmt.Errorf("segment %d is still absent after its fault", segment)
		}
	}
	f.present, f.checked = segment, true
	return nil
}

func (f *segmentFaults) page(ctx context.Context, pgno uint32) ([]byte, error) {
	if f == nil {
		return nil, nil
	}
	if err := f.failed(); err != nil {
		return nil, err
	}
	segment := (pgno - 1) / segmentPages
	if err := f.dropBefore(ctx, segment); err != nil {
		return nil, err
	}
	if err := f.fill(ctx, segment); err != nil {
		return nil, err
	}
	if f.checked && f.present == segment {
		return nil, nil
	}
	if len(f.window) == 0 || f.window[0].segment != segment {
		f.present, f.checked = segment, true
		return nil, nil
	}
	fetch := f.window[0]
	select {
	case <-fetch.done:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	if err := f.failed(); err != nil {
		return nil, err
	}
	if fetch.present {
		f.present, f.checked = segment, true
		if err := f.dropBefore(ctx, segment+1); err != nil {
			return nil, err
		}
		if err := f.fill(ctx, segment+1); err != nil {
			return nil, err
		}
		return nil, nil
	}
	index := (pgno - 1) % segmentPages
	start := int(index) * f.pageSize
	end := start + f.pageSize
	if end > len(fetch.pages) {
		return nil, fmt.Errorf("pages segment %d: got %d bytes, needed %d", segment, len(fetch.pages), end)
	}
	return fetch.pages[start:end], nil
}

func (f *segmentFaults) dropBefore(ctx context.Context, segment uint32) error {
	n := 0
	for n < len(f.window) && f.window[n].segment < segment {
		n++
	}
	if n == 0 {
		return nil
	}
	for _, fetch := range f.window[:n] {
		select {
		case <-fetch.done:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		if err := f.failed(); err != nil {
			return err
		}
	}
	remaining := copy(f.window, f.window[n:])
	clear(f.window[remaining:])
	f.window = f.window[:remaining]
	return nil
}

func (f *segmentFaults) fill(ctx context.Context, from uint32) error {
	if f.nextSegment < from {
		f.nextSegment = from
	}
	for len(f.window) < segmentPagesInFlight && f.nextSegment <= f.lastSegment {
		if err := f.failed(); err != nil {
			return err
		}
		segment := f.nextSegment
		f.nextSegment++
		present, err := f.landed(segment)
		if err != nil {
			return err
		}
		if !present {
			f.launch(ctx, segment)
		}
	}
	return nil
}

func (f *segmentFaults) launch(ctx context.Context, segment uint32) {
	if f.streamCtx == nil {
		f.streamCtx, f.cancel = context.WithCancel(ctx)
	}
	fetch := &segmentFetch{
		segment: segment,
		done:    make(chan struct{}),
	}
	f.window = append(f.window, fetch)
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		defer close(fetch.done)
		pages, present, err := f.fetchPages(f.streamCtx, segment)
		fetch.pages, fetch.present = pages, present
		if err != nil {
			f.recordErr(err)
		}
	}()
}

func (f *segmentFaults) failed() error {
	f.errMu.Lock()
	err := f.streamErr
	f.errMu.Unlock()
	return err
}

func (f *segmentFaults) recordErr(err error) {
	f.errMu.Lock()
	if f.streamErr == nil {
		f.streamErr = err
	}
	f.errMu.Unlock()
	f.cancel()
}

func (f *segmentFaults) landed(segment uint32) (bool, error) {
	var state [4]byte
	_, err := f.segments.ReadAt(state[:], int64(segment)*int64(len(state)))
	if errors.Is(err, io.EOF) {
		return true, nil
	} else if err != nil {
		return false, fmt.Errorf("read segment %d state: %w", segment, err)
	}
	return binary.LittleEndian.Uint32(state[:])&segmentPresent != 0, nil
}

func (f *segmentFaults) post(ctx context.Context, route string, segment uint32) (*http.Response, error) {
	body, err := json.Marshal(struct {
		Lane    string `json:"lane"`
		Segment uint32 `json:"segment"`
	}{f.lane, segment})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://faults/"+route, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s segment %d: %w", route, segment, err)
	}
	return resp, nil
}

func segmentResponseError(route string, segment uint32, resp *http.Response) error {
	reason, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("%s segment %d: %s: %s", route, segment, resp.Status, bytes.TrimSpace(reason))
}

func (f *segmentFaults) fault(ctx context.Context, segment uint32) error {
	resp, err := f.post(ctx, "fault", segment)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return segmentResponseError("fault", segment, resp)
	}
	return nil
}

func (f *segmentFaults) fetchPages(ctx context.Context, segment uint32) ([]byte, bool, error) {
	resp, err := f.post(ctx, "pages", segment)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		buf := make([]byte, segmentPages*f.pageSize)
		n, err := io.ReadFull(resp.Body, buf)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, false, fmt.Errorf("pages segment %d: %w", segment, err)
		}
		return buf[:n], false, nil
	case http.StatusNoContent:
		return nil, true, nil
	default:
		return nil, false, segmentResponseError("pages", segment, resp)
	}
}
