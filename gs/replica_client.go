package gs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/superfly/ltx"
	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

func init() {
	litestream.RegisterReplicaClientFactory("gs", NewReplicaClientFromURL)
}

// ReplicaClientType is the client type for this package.
const ReplicaClientType = "gs"

// MetadataKeyTimestamp is the metadata key for storing LTX file timestamps in GCS.
const MetadataKeyTimestamp = "litestream-timestamp"

var _ litestream.ReplicaClient = (*ReplicaClient)(nil)
var _ litestream.PageMapClient = (*ReplicaClient)(nil)

// ReplicaClient is a client for writing LTX files to Google Cloud Storage.
type ReplicaClient struct {
	mu     sync.Mutex
	client *storage.Client       // gs client
	bkt    *storage.BucketHandle // gs bucket handle
	logger *slog.Logger

	// GS bucket information
	Bucket      string
	Path        string
	Credentials litestream.CredentialSource
}

// NewReplicaClient returns a new instance of ReplicaClient.
func NewReplicaClient() *ReplicaClient {
	return &ReplicaClient{
		logger: slog.Default().WithGroup(ReplicaClientType),
	}
}

func (c *ReplicaClient) SetLogger(logger *slog.Logger) {
	c.logger = logger.WithGroup(ReplicaClientType)
}

// NewReplicaClientFromURL creates a new ReplicaClient from URL components.
// This is used by the replica client factory registration.
func NewReplicaClientFromURL(scheme, host, urlPath string, query url.Values, userinfo *url.Userinfo) (litestream.ReplicaClient, error) {
	if host == "" {
		return nil, fmt.Errorf("bucket required for gs replica URL")
	}

	client := NewReplicaClient()
	client.Bucket = host
	client.Path = urlPath
	client.Credentials = litestream.CredentialSourceFromQuery(query)
	return client, nil
}

// Type returns "gs" as the client type.
func (c *ReplicaClient) Type() string {
	return ReplicaClientType
}

// Init initializes the connection to GS. No-op if already initialized.
func (c *ReplicaClient) Init(ctx context.Context) (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.client != nil {
		return nil
	}

	var opts []option.ClientOption
	if c.Credentials.URL != "" {
		opts = append(opts, option.WithHTTPClient(&http.Client{Transport: &oauth2.Transport{
			Source: oauth2.ReuseTokenSource(nil, credentialTokens{c.Credentials}),
			Base:   litestream.Transport,
		}}))
	}
	if c.client, err = storage.NewClient(context.WithoutCancel(ctx), opts...); err != nil {
		return fmt.Errorf("failed to create GCS client (bucket: %s): %w", c.Bucket, err)
	}
	c.bkt = c.client.Bucket(c.Bucket)

	return nil
}

// DeleteAll deletes all LTX files.
func (c *ReplicaClient) DeleteAll(ctx context.Context) error {
	if err := c.Init(ctx); err != nil {
		return err
	}

	// Iterate over every object and delete it.
	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "LIST").Inc()
	for it := c.bkt.Objects(ctx, &storage.Query{Prefix: c.Path + "/"}); ; {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		} else if err != nil {
			return fmt.Errorf("failed to list objects in GCS bucket %s (path: %s): %w", c.Bucket, c.Path, err)
		}

		if err := c.bkt.Object(attrs.Name).Delete(ctx); isNotExists(err) {
			continue
		} else if err != nil {
			return fmt.Errorf("gs: cannot delete object %q: %w", attrs.Name, err)
		}
		internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()
	}

	// log.Printf("%s(%s): retainer: deleting", r.db.Path(), r.Name())

	return nil
}

// LTXFiles returns an iterator over all available LTX files for a level.
// GCS always uses accurate timestamps from metadata since they're included in LIST operations at zero cost.
// The useMetadata parameter is ignored.
func (c *ReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}

	dir := litestream.LTXLevelDir(c.Path, level)
	query := &storage.Query{Prefix: dir + "/"}
	if seek != 0 {
		query.StartOffset = query.Prefix + seek.String()
	}

	return newLTXFileIterator(c.bkt.Objects(ctx, query), c, level), nil
}

// WriteHead writes one small object at a full key.
func (c *ReplicaClient) WriteHead(ctx context.Context, key string, text []byte) error {
	if err := c.Init(ctx); err != nil {
		return err
	}
	w := c.bkt.Object(key).NewWriter(ctx)
	if _, err := w.Write(text); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// WriteHeadIf writes one small object at a full key from r only while the
// object is at version, its generation, or absent when version is empty, and
// returns the new generation. A failed precondition returns
// litestream.ErrHeadMoved.
func (c *ReplicaClient) WriteHeadIf(ctx context.Context, key string, r *io.SectionReader, version string) (string, error) {
	if err := c.Init(ctx); err != nil {
		return "", err
	}
	conditions := storage.Conditions{DoesNotExist: true}
	if version != "" {
		generation, err := strconv.ParseInt(version, 10, 64)
		if err != nil {
			return "", fmt.Errorf("gs: generation %q: %w", version, err)
		}
		conditions = storage.Conditions{GenerationMatch: generation}
	}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := c.bkt.Object(key).If(conditions).NewWriter(writeCtx)
	_, err := io.Copy(w, r)
	if err != nil {
		cancel()
	}
	err = errors.Join(err, w.Close())
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusPreconditionFailed {
		return "", litestream.ErrHeadMoved
	} else if err != nil {
		return "", err
	}
	return strconv.FormatInt(w.Attrs().Generation, 10), nil
}

// ReadHead reads one small object at a full key.
func (c *ReplicaClient) ReadHead(ctx context.Context, key string) ([]byte, error) {
	b, _, err := c.ReadHeadVersion(ctx, key)
	return b, err
}

// ReadHeadVersion reads one small object at a full key and its generation.
func (c *ReplicaClient) ReadHeadVersion(ctx context.Context, key string) ([]byte, string, error) {
	if err := c.Init(ctx); err != nil {
		return nil, "", err
	}
	r, err := c.bkt.Object(key).NewReader(ctx)
	if isNotExists(err) {
		return nil, "", os.ErrNotExist
	} else if err != nil {
		return nil, "", err
	}
	defer func() { _ = r.Close() }()
	b, err := io.ReadAll(r)
	return b, strconv.FormatInt(r.Attrs.Generation, 10), err
}

// ObjectKey returns the full key of a small object of this replica.
func (c *ReplicaClient) ObjectKey(name string) string {
	return path.Join(c.Path, name)
}

// ListHeads lists the full keys of the small objects under dir.
func (c *ReplicaClient) ListHeads(ctx context.Context, dir string) ([]string, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}
	var keys []string
	for it := c.bkt.Objects(ctx, &storage.Query{Prefix: dir + "/"}); ; {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return keys, nil
		} else if err != nil {
			return nil, fmt.Errorf("gs: list heads %s: %w", dir, err)
		}
		keys = append(keys, attrs.Name)
	}
}

// DeleteHead deletes one small object at a full key.
func (c *ReplicaClient) DeleteHead(ctx context.Context, key string) error {
	if err := c.Init(ctx); err != nil {
		return err
	}
	if err := c.bkt.Object(key).Delete(ctx); err != nil && !isNotExists(err) {
		return fmt.Errorf("gs: delete head %s: %w", key, err)
	}
	return nil
}

// CopyLTXFile copies an LTX file to another level inside the bucket.
func (c *ReplicaClient) CopyLTXFile(ctx context.Context, src *ltx.FileInfo, level int) (*ltx.FileInfo, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}
	from := c.bkt.Object(litestream.LTXFilePath(c.Path, src.Level, src.MinTXID, src.MaxTXID))
	copier := c.bkt.Object(litestream.LTXFilePath(c.Path, level, src.MinTXID, src.MaxTXID)).CopierFrom(from)
	copier.Metadata = map[string]string{MetadataKeyTimestamp: src.CreatedAt.Format(time.RFC3339Nano)}
	attrs, err := copier.Run(ctx)
	if err != nil {
		return nil, fmt.Errorf("gs: copy %s/%s to level %d: %w", from.BucketName(), from.ObjectName(), level, err)
	}
	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "COPY").Inc()
	return &ltx.FileInfo{Level: level, MinTXID: src.MinTXID, MaxTXID: src.MaxTXID, Size: attrs.Size, CreatedAt: src.CreatedAt}, nil
}

// WriteLTXFile writes an LTX file from rd to a remote path.
func (c *ReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, rd io.Reader) (info *ltx.FileInfo, err error) {
	if err := c.Init(ctx); err != nil {
		return info, err
	}

	key := litestream.LTXFilePath(c.Path, level, minTXID, maxTXID)

	// Use TeeReader to peek at LTX header while preserving data for upload
	var buf bytes.Buffer
	teeReader := io.TeeReader(rd, &buf)

	// Extract timestamp from LTX header
	hdr, _, err := ltx.PeekHeader(teeReader)
	if err != nil {
		return nil, fmt.Errorf("extract timestamp from LTX header: %w", err)
	}
	timestamp := time.UnixMilli(hdr.Timestamp).UTC()

	// Combine buffered data with rest of reader
	fullReader := io.MultiReader(&buf, rd)

	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := c.bkt.Object(key).NewWriter(writeCtx)

	// Store timestamp in GCS metadata for accurate timestamp retrieval
	w.Metadata = map[string]string{
		MetadataKeyTimestamp: timestamp.Format(time.RFC3339Nano),
	}

	n, err := io.Copy(w, fullReader)
	if err != nil {
		cancel()
		return info, err
	} else if err := w.Close(); err != nil {
		return info, err
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "PUT").Inc()
	internal.OperationBytesCounterVec.WithLabelValues(ReplicaClientType, "PUT").Add(float64(n))

	return &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      n,
		CreatedAt: timestamp,
	}, nil
}

// OpenLTXFile returns a reader for a given LTX file.
// Returns os.ErrNotExist if no matching index/offset is found.
func (c *ReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}

	key := litestream.LTXFilePath(c.Path, level, minTXID, maxTXID)

	// In the GCS client, a length of -1 reads to EOF while 0 returns no data.
	// Callers pass size=0 to indicate "entire object" so translate that here.
	// See: https://pkg.go.dev/cloud.google.com/go/storage#ObjectHandle.NewRangeReader
	length := size
	if length <= 0 {
		length = -1
	}

	r, err := c.bkt.Object(key).NewRangeReader(ctx, offset, length)
	if isNotExists(err) {
		return nil, os.ErrNotExist
	} else if err != nil {
		return nil, err
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "GET").Inc()
	internal.OperationBytesCounterVec.WithLabelValues(ReplicaClientType, "GET").Add(float64(r.Attrs.Size))

	return r, nil
}

// DeleteLTXFiles deletes a set of LTX files.
func (c *ReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if err := c.Init(ctx); err != nil {
		return err
	}

	for _, info := range a {
		key := litestream.LTXFilePath(c.Path, info.Level, info.MinTXID, info.MaxTXID)

		c.logger.Debug("deleting ltx file", "level", info.Level, "minTXID", info.MinTXID, "maxTXID", info.MaxTXID, "key", key)

		if err := c.bkt.Object(key).Delete(ctx); err != nil && !isNotExists(err) {
			return fmt.Errorf("gs: cannot delete ltx file %q: %w", key, err)
		}
		internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()
	}

	return nil
}

type ltxFileIterator struct {
	it     *storage.ObjectIterator
	client *ReplicaClient
	level  int
	info   *ltx.FileInfo
	err    error
}

func newLTXFileIterator(it *storage.ObjectIterator, client *ReplicaClient, level int) *ltxFileIterator {
	return &ltxFileIterator{
		it:     it,
		client: client,
		level:  level,
	}
}

func (itr *ltxFileIterator) Close() (err error) {
	return itr.err
}

func (itr *ltxFileIterator) Next() bool {
	// Exit if an error has already occurred.
	if itr.err != nil {
		return false
	}

	for {
		// Fetch next object.
		attrs, err := itr.it.Next()
		if errors.Is(err, iterator.Done) {
			return false
		} else if err != nil {
			itr.err = err
			return false
		}

		// Parse index & offset, otherwise skip to the next object.
		minTXID, maxTXID, err := ltx.ParseFilename(path.Base(attrs.Name))
		if err != nil {
			continue
		}

		// Always use accurate timestamp from metadata since it's zero-cost
		// GCS includes metadata in LIST operations, so no extra API call needed
		createdAt := attrs.Created.UTC()
		if attrs.Metadata != nil {
			if ts, ok := attrs.Metadata[MetadataKeyTimestamp]; ok {
				if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
					createdAt = parsed
				}
			}
		}

		// Store current snapshot and return.
		itr.info = &ltx.FileInfo{
			Level:     itr.level,
			MinTXID:   minTXID,
			MaxTXID:   maxTXID,
			Size:      attrs.Size,
			CreatedAt: createdAt,
		}

		return true
	}
}

func (itr *ltxFileIterator) Err() error { return itr.err }

func (itr *ltxFileIterator) Item() *ltx.FileInfo {
	return itr.info
}

func isNotExists(err error) bool {
	return errors.Is(err, storage.ErrObjectNotExist)
}

type credentialTokens struct {
	source litestream.CredentialSource
}

func (t credentialTokens) Token() (*oauth2.Token, error) {
	var token struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
		TokenType   string `json:"token_type"`
	}
	if err := t.source.Fetch(context.Background(), &token); err != nil {
		return nil, err
	}
	return &oauth2.Token{
		AccessToken: token.AccessToken,
		TokenType:   token.TokenType,
		Expiry:      time.Now().Add(time.Duration(token.ExpiresIn) * time.Second),
	}, nil
}
