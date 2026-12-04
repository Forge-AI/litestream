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
)

const (
	segmentPages   = 256
	segmentPresent = 1
)

type segmentFaults struct {
	lane            string
	pageSize        int
	segments        *os.File
	client          *http.Client
	present         uint32
	checked         bool
	buf             []byte
	pages           []byte
	streamedSegment uint32
	streamed        bool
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
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socket)
			},
		}},
	}, nil
}

func (f *segmentFaults) close() {
	if f != nil {
		f.client.CloseIdleConnections()
		_ = f.segments.Close()
	}
}

func (f *segmentFaults) ensure(ctx context.Context, pgno uint32) error {
	if f == nil {
		return nil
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
	segment := (pgno - 1) / segmentPages
	if f.checked && f.present == segment {
		return nil, nil
	}
	if !f.streamed || f.streamedSegment != segment {
		present, err := f.landed(segment)
		if err != nil {
			return nil, err
		}
		if present {
			f.present, f.checked = segment, true
			return nil, nil
		}
		streamed, err := f.fetchPages(ctx, segment)
		if err != nil {
			return nil, err
		}
		if !streamed {
			return nil, nil
		}
	}
	index := (pgno - 1) % segmentPages
	start := int(index) * f.pageSize
	end := start + f.pageSize
	if end > len(f.pages) {
		return nil, fmt.Errorf("pages segment %d: got %d bytes, needed %d", segment, len(f.pages), end)
	}
	return f.pages[start:end], nil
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
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (f *segmentFaults) fetchPages(ctx context.Context, segment uint32) (bool, error) {
	resp, err := f.post(ctx, "pages", segment)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		f.streamed = false
		if f.buf == nil {
			f.buf = make([]byte, segmentPages*f.pageSize)
		}
		n := 0
		for n < len(f.buf) {
			k, err := resp.Body.Read(f.buf[n:])
			n += k
			if errors.Is(err, io.EOF) {
				f.pages, f.streamedSegment, f.streamed = f.buf[:n], segment, true
				return true, nil
			}
			if err != nil {
				return false, fmt.Errorf("pages segment %d: %w", segment, err)
			}
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return false, fmt.Errorf("pages segment %d: %w", segment, err)
		}
		f.pages, f.streamedSegment, f.streamed = f.buf[:n], segment, true
		return true, nil
	case http.StatusNoContent:
		f.present, f.checked = segment, true
		return false, nil
	default:
		return false, segmentResponseError("pages", segment, resp)
	}
}
