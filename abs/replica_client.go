package abs

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
	"github.com/benbjohnson/litestream/internal/customeredge"
)

func init() {
	litestream.RegisterReplicaClientFactory("abs", NewReplicaClientFromURL)
}

// ReplicaClientType is the client type for this package.
const ReplicaClientType = "abs"

// MetadataKeyTimestamp is the metadata key for storing LTX file timestamps in Azure Blob Storage.
// Azure metadata keys cannot contain hyphens, so we use litestreamtimestamp (C# identifier rules).
const MetadataKeyTimestamp = "litestreamtimestamp"

var _ litestream.ReplicaClient = (*ReplicaClient)(nil)
var _ litestream.PageMapClient = (*ReplicaClient)(nil)

// ReplicaClient is a client for writing LTX files to Azure Blob Storage.
type ReplicaClient struct {
	mu     sync.Mutex
	client *azblob.Client
	sas    func(context.Context) (string, error)
	logger *slog.Logger

	// Azure credentials
	AccountName string
	AccountKey  string
	SASToken    string // SAS token for container-level access
	Credentials litestream.CredentialSource
	Endpoint    string

	// Azure Blob Storage container information
	Bucket string
	Path   string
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
// URL format: abs://[account-name@]container/path
func NewReplicaClientFromURL(scheme, host, urlPath string, query url.Values, userinfo *url.Userinfo) (litestream.ReplicaClient, error) {
	client := NewReplicaClient()

	// Extract account name from userinfo if present (abs://account@container/path)
	if userinfo != nil {
		client.AccountName = userinfo.Username()
	}

	client.Bucket = host
	client.Path = urlPath
	client.Endpoint = query.Get("endpoint")
	client.Credentials = litestream.CredentialSourceFromQuery(query)

	if client.Bucket == "" {
		return nil, fmt.Errorf("bucket required for abs replica URL")
	}

	return client, nil
}

// Type returns "abs" as the client type.
func (c *ReplicaClient) Type() string {
	return ReplicaClientType
}

// Init initializes the connection to Azure. No-op if already initialized.
func (c *ReplicaClient) Init(ctx context.Context) (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.client != nil {
		return nil
	}

	// Validate required configuration
	if c.Bucket == "" {
		return fmt.Errorf("abs: container name is required")
	}

	// Construct & parse endpoint unless already set.
	endpoint := c.Endpoint
	if endpoint == "" {
		if c.AccountName == "" {
			return fmt.Errorf("abs: account name is required when endpoint is not specified")
		}
		endpoint = fmt.Sprintf("https://%s.blob.core.windows.net", c.AccountName)
	}

	// Configure client options with retry policy
	clientOptions := &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Retry: policy.RetryOptions{
				MaxRetries:    10,
				RetryDelay:    time.Second,
				MaxRetryDelay: 30 * time.Second,
				TryTimeout:    15 * time.Minute, // Reasonable timeout for blob operations
				StatusCodes: []int{
					http.StatusRequestTimeout,
					http.StatusTooManyRequests,
					http.StatusInternalServerError,
					http.StatusBadGateway,
					http.StatusServiceUnavailable,
					http.StatusGatewayTimeout,
				},
			},
			Telemetry: policy.TelemetryOptions{
				ApplicationID: "litestream",
			},
		},
	}

	// Check for SAS token first (highest priority for explicit credentials)
	sasToken := c.SASToken
	if sasToken == "" {
		sasToken = os.Getenv("LITESTREAM_AZURE_SAS_TOKEN")
	}

	// Check if we have explicit credentials or should use default credential chain
	accountKey := c.AccountKey
	if accountKey == "" {
		accountKey = os.Getenv("LITESTREAM_AZURE_ACCOUNT_KEY")
	}

	// Create Azure Blob Storage client with appropriate authentication
	// Priority: SAS token > Shared key > Default credential chain
	clientOptions.Transport = customeredge.Client{HTTP: &http.Client{Transport: litestream.Transport}, Name: "litestream_abs"}
	var client *azblob.Client
	if c.Credentials.URL != "" {
		sas := &sasPolicy{source: c.Credentials}
		c.sas = sas.current
		clientOptions.PerCallPolicies = append(clientOptions.PerCallPolicies, sas)
		client, err = azblob.NewClientWithNoCredential(endpoint, clientOptions)
		if err != nil {
			return fmt.Errorf("abs: cannot create azure blob client for the database's SAS: %w", err)
		}
	} else if sasToken != "" {
		// SAS token authentication - append token to endpoint URL
		if accountKey != "" {
			slog.Warn("both SAS token and account key configured, using SAS token")
		} else {
			slog.Debug("using SAS token authentication")
		}
		// Strip leading "?" if present to avoid double "?"
		endpointWithSAS := fmt.Sprintf("%s?%s", endpoint, strings.TrimPrefix(sasToken, "?"))
		c.sas = func(context.Context) (string, error) { return strings.TrimPrefix(sasToken, "?"), nil }
		client, err = azblob.NewClientWithNoCredential(endpointWithSAS, clientOptions)
		if err != nil {
			return fmt.Errorf("abs: cannot create azure blob client with SAS token: %w", err)
		}
	} else if accountKey != "" && c.AccountName != "" {
		// Use shared key authentication (existing behavior)
		slog.Debug("using shared key authentication")
		credential, err := azblob.NewSharedKeyCredential(c.AccountName, accountKey)
		if err != nil {
			return fmt.Errorf("abs: cannot create shared key credential: %w", err)
		}
		client, err = azblob.NewClientWithSharedKeyCredential(endpoint, credential, clientOptions)
		if err != nil {
			return fmt.Errorf("abs: cannot create azure blob client with shared key: %w", err)
		}
	} else {
		// Use default credential chain (similar to AWS SDK default credential chain)
		// This includes:
		// - Environment variables (AZURE_CLIENT_ID, AZURE_CLIENT_SECRET, AZURE_TENANT_ID)
		// - Managed Identity (for Azure VMs, App Service, etc.)
		// - Azure CLI credentials
		// - Visual Studio Code credentials
		slog.Debug("using default credential chain (managed identity, Azure CLI, environment variables, etc.)")
		credential, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return fmt.Errorf("abs: cannot create default azure credential: %w", err)
		}
		client, err = azblob.NewClient(endpoint, credential, clientOptions)
		if err != nil {
			return fmt.Errorf("abs: cannot create azure blob client with default credential: %w", err)
		}
	}

	c.client = client
	return nil
}

// LTXFiles returns an iterator over all available LTX files.
// Azure always uses accurate timestamps from metadata since they're included in LIST operations at zero cost.
// The useMetadata parameter is ignored.
func (c *ReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}
	return newLTXFileIterator(ctx, c, level, seek), nil
}

// WriteHead writes one small object at a full key.
func (c *ReplicaClient) WriteHead(ctx context.Context, key string, text []byte) error {
	if err := c.Init(ctx); err != nil {
		return err
	}
	_, err := c.client.UploadBuffer(ctx, c.Bucket, key, text, nil)
	return err
}

// WriteHeadIf writes one small object at a full key from r in one request
// only while the blob is at version, its ETag, or absent when version is
// empty, and returns the new ETag. A failed condition returns
// litestream.ErrHeadMoved.
func (c *ReplicaClient) WriteHeadIf(ctx context.Context, key string, r *io.SectionReader, version string) (string, error) {
	if err := c.Init(ctx); err != nil {
		return "", err
	}
	conditions := &blob.ModifiedAccessConditions{IfNoneMatch: to.Ptr(azcore.ETagAny)}
	if version != "" {
		conditions = &blob.ModifiedAccessConditions{IfMatch: to.Ptr(azcore.ETag(version))}
	}
	resp, err := c.client.ServiceClient().NewContainerClient(c.Bucket).NewBlockBlobClient(key).Upload(ctx, streaming.NopCloser(r), &blockblob.UploadOptions{
		AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: conditions},
	})
	if bloberror.HasCode(err, bloberror.ConditionNotMet, bloberror.BlobAlreadyExists, bloberror.BlobNotFound) {
		return "", litestream.ErrHeadMoved
	} else if err != nil {
		return "", err
	}
	return string(*resp.ETag), nil
}

// ReadHead reads one small object at a full key.
func (c *ReplicaClient) ReadHead(ctx context.Context, key string) ([]byte, error) {
	b, _, err := c.ReadHeadVersion(ctx, key)
	return b, err
}

// ReadHeadVersion reads one small object at a full key and its ETag.
func (c *ReplicaClient) ReadHeadVersion(ctx context.Context, key string) ([]byte, string, error) {
	if err := c.Init(ctx); err != nil {
		return nil, "", err
	}
	resp, err := c.client.DownloadStream(ctx, c.Bucket, key, nil)
	if isNotExists(err) {
		return nil, "", os.ErrNotExist
	} else if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	return b, string(*resp.ETag), err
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
	prefix := dir + "/"
	var keys []string
	pager := c.client.NewListBlobsFlatPager(c.Bucket, &azblob.ListBlobsFlatOptions{Prefix: &prefix})
	for pager.More() {
		resp, err := pager.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("abs: list heads %s: %w", dir, err)
		}
		for _, item := range resp.Segment.BlobItems {
			keys = append(keys, *item.Name)
		}
	}
	return keys, nil
}

// DeleteHead deletes one small object at a full key.
func (c *ReplicaClient) DeleteHead(ctx context.Context, key string) error {
	if err := c.Init(ctx); err != nil {
		return err
	}
	_, err := c.client.DeleteBlob(ctx, c.Bucket, key, nil)
	var resp *azcore.ResponseError
	if err != nil && !isNotExists(err) && !(errors.As(err, &resp) && resp.StatusCode == http.StatusNotFound) {
		return fmt.Errorf("abs: delete head %s: %w", key, err)
	}
	return nil
}

// WriteLTXFile writes an LTX file to remote storage.
func (c *ReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, rd io.Reader) (info *ltx.FileInfo, err error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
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
	rc := internal.NewReadCounter(io.MultiReader(&buf, rd))

	// Upload blob with proper content type, access tier, and metadata
	// Azure metadata keys cannot contain hyphens, so use litestreamtimestamp
	_, err = c.client.UploadStream(ctx, c.Bucket, key, rc, &azblob.UploadStreamOptions{
		HTTPHeaders: &blob.HTTPHeaders{
			BlobContentType: to.Ptr("application/octet-stream"),
		},
		AccessTier: to.Ptr(blob.AccessTierHot), // Use Hot tier as default
		Metadata: map[string]*string{
			MetadataKeyTimestamp: to.Ptr(timestamp.Format(time.RFC3339Nano)),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("abs: cannot upload ltx file %q: %w", key, err)
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "PUT").Inc()
	internal.OperationBytesCounterVec.WithLabelValues(ReplicaClientType, "PUT").Add(float64(rc.N()))

	return &ltx.FileInfo{
		Level:     level,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Size:      rc.N(),
		CreatedAt: timestamp,
	}, nil
}

// CopyLTXFile copies an LTX file to another level inside the container. Only a
// client that authenticates with a SAS can authorize the copy's source, so any
// other client answers litestream.ErrLTXCopyUnavailable.
func (c *ReplicaClient) CopyLTXFile(ctx context.Context, src *ltx.FileInfo, level int) (*ltx.FileInfo, error) {
	const putBlobFromURLMaxSize = 5000 << 20
	const stageBlockFromURLSize = 4000 << 20
	if err := c.Init(ctx); err != nil {
		return nil, err
	}
	if c.sas == nil {
		return nil, litestream.ErrLTXCopyUnavailable
	}
	token, err := c.sas(ctx)
	if err != nil {
		return nil, fmt.Errorf("abs: sas for the copy source in %s: %w", c.Bucket, err)
	}

	container := c.client.ServiceClient().NewContainerClient(c.Bucket)
	source, err := url.Parse(container.NewBlobClient(litestream.LTXFilePath(c.Path, src.Level, src.MinTXID, src.MaxTXID)).URL())
	if err != nil {
		return nil, fmt.Errorf("abs: copy source url: %w", err)
	}
	source.RawQuery = token
	key := litestream.LTXFilePath(c.Path, level, src.MinTXID, src.MaxTXID)
	dst := container.NewBlockBlobClient(key)
	headers := &blob.HTTPHeaders{BlobContentType: to.Ptr("application/octet-stream")}
	metadata := map[string]*string{MetadataKeyTimestamp: to.Ptr(src.CreatedAt.Format(time.RFC3339Nano))}

	if src.Size <= putBlobFromURLMaxSize {
		_, err = dst.UploadBlobFromURL(ctx, source.String(), &blockblob.UploadBlobFromURLOptions{HTTPHeaders: headers, Metadata: metadata, Tier: to.Ptr(blob.AccessTierHot)})
	} else {
		var blocks []string
		for offset := int64(0); offset < src.Size && err == nil; offset += stageBlockFromURLSize {
			id := base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "%08d", len(blocks)))
			blocks = append(blocks, id)
			_, err = dst.StageBlockFromURL(ctx, id, source.String(), &blockblob.StageBlockFromURLOptions{Range: blob.HTTPRange{Offset: offset, Count: min(stageBlockFromURLSize, src.Size-offset)}})
		}
		if err == nil {
			_, err = dst.CommitBlockList(ctx, blocks, &blockblob.CommitBlockListOptions{HTTPHeaders: headers, Metadata: metadata, Tier: to.Ptr(blob.AccessTierHot)})
		}
	}
	if err != nil {
		return nil, fmt.Errorf("abs: copy ltx file to %s/%s: %w", c.Bucket, key, err)
	}
	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "COPY").Inc()
	return &ltx.FileInfo{Level: level, MinTXID: src.MinTXID, MaxTXID: src.MaxTXID, Size: src.Size, CreatedAt: src.CreatedAt}, nil
}

// OpenLTXFile returns a reader for an LTX file.
// Returns os.ErrNotExist if no matching min/max TXID is not found.
func (c *ReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	if err := c.Init(ctx); err != nil {
		return nil, err
	}

	key := litestream.LTXFilePath(c.Path, level, minTXID, maxTXID)
	resp, err := c.client.DownloadStream(ctx, c.Bucket, key, &azblob.DownloadStreamOptions{
		Range: blob.HTTPRange{
			Offset: offset,
			Count:  size,
		},
	})

	if isNotExists(err) {
		return nil, os.ErrNotExist
	} else if err != nil {
		return nil, fmt.Errorf("abs: cannot start new reader for %q: %w", key, err)
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "GET").Inc()
	if resp.ContentLength != nil {
		internal.OperationBytesCounterVec.WithLabelValues(ReplicaClientType, "GET").Add(float64(*resp.ContentLength))
	}

	return resp.Body, nil
}

// DeleteLTXFiles deletes LTX files.
func (c *ReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	if err := c.Init(ctx); err != nil {
		return err
	}

	for _, info := range a {
		key := litestream.LTXFilePath(c.Path, info.Level, info.MinTXID, info.MaxTXID)

		c.logger.Debug("deleting ltx file", "level", info.Level, "minTXID", info.MinTXID, "maxTXID", info.MaxTXID, "key", key)

		_, err := c.client.DeleteBlob(ctx, c.Bucket, key, nil)
		if isNotExists(err) {
			continue
		} else if err != nil {
			return fmt.Errorf("abs: cannot delete ltx file %q: %w", key, err)
		}

		internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()
	}

	return nil
}

// DeleteAll deletes all LTX files.
func (c *ReplicaClient) DeleteAll(ctx context.Context) error {
	if err := c.Init(ctx); err != nil {
		return err
	}

	// List all blobs with the configured path prefix
	prefix := "/"
	if c.Path != "" {
		prefix = strings.TrimSuffix(c.Path, "/") + "/"
	}

	pager := c.client.NewListBlobsFlatPager(c.Bucket, &azblob.ListBlobsFlatOptions{
		Prefix:  &prefix,
		Include: azblob.ListBlobsInclude{Metadata: true},
	})

	for pager.More() {
		internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "LIST").Inc()

		resp, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("abs: cannot list blobs: %w", err)
		}

		for _, item := range resp.Segment.BlobItems {
			internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "DELETE").Inc()

			_, err := c.client.DeleteBlob(ctx, c.Bucket, *item.Name, nil)
			if isNotExists(err) {
				continue
			} else if err != nil {
				return fmt.Errorf("abs: cannot delete blob %q: %w", *item.Name, err)
			}
		}
	}

	return nil
}

type ltxFileIterator struct {
	ctx    context.Context
	cancel context.CancelFunc
	client *ReplicaClient
	level  int
	seek   ltx.TXID

	pager     *runtime.Pager[azblob.ListBlobsFlatResponse]
	pageItems []*ltx.FileInfo
	pageIndex int

	closed bool
	err    error
	info   *ltx.FileInfo
}

func newLTXFileIterator(ctx context.Context, client *ReplicaClient, level int, seek ltx.TXID) *ltxFileIterator {
	ctx, cancel := context.WithCancel(ctx)

	itr := &ltxFileIterator{
		ctx:    ctx,
		cancel: cancel,
		client: client,
		level:  level,
		seek:   seek,
	}

	// Create paginator for listing blobs with level prefix
	dir := litestream.LTXLevelDir(client.Path, level)
	prefix := dir + "/"

	itr.pager = client.client.NewListBlobsFlatPager(client.Bucket, &azblob.ListBlobsFlatOptions{
		Prefix:  &prefix,
		Include: azblob.ListBlobsInclude{Metadata: true},
	})

	return itr
}

func (itr *ltxFileIterator) Close() (err error) {
	itr.closed = true
	itr.cancel()
	return itr.err
}

func (itr *ltxFileIterator) Next() bool {
	if itr.closed || itr.err != nil {
		return false
	}

	// Process blobs until we find a valid LTX file
	for {
		// Load next page if needed
		if itr.pageItems == nil || itr.pageIndex >= len(itr.pageItems) {
			if !itr.loadNextPage() {
				return false
			}
		}

		// Process current item from page
		if itr.pageIndex < len(itr.pageItems) {
			itr.info = itr.pageItems[itr.pageIndex]
			itr.pageIndex++
			return true
		}
	}
}

// loadNextPage loads the next page of blobs and extracts valid LTX files
func (itr *ltxFileIterator) loadNextPage() bool {
	if !itr.pager.More() {
		return false
	}

	internal.OperationTotalCounterVec.WithLabelValues(ReplicaClientType, "LIST").Inc()

	resp, err := itr.pager.NextPage(itr.ctx)
	if err != nil {
		itr.err = fmt.Errorf("abs: cannot list blobs: %w", err)
		return false
	}

	// Extract blob items directly from the response
	itr.pageItems = nil
	itr.pageIndex = 0

	for _, item := range resp.Segment.BlobItems {
		key := path.Base(*item.Name)
		minTXID, maxTXID, err := ltx.ParseFilename(key)
		if err != nil {
			continue // Skip non-LTX files
		}

		// Build file info
		info := &ltx.FileInfo{
			Level:   itr.level,
			MinTXID: minTXID,
			MaxTXID: maxTXID,
			Size:    *item.Properties.ContentLength,
		}

		// Skip if below seek TXID
		if info.MinTXID < itr.seek {
			continue
		}

		// Skip if wrong level
		if info.Level != itr.level {
			continue
		}

		// Always use accurate timestamp from metadata since it's zero-cost
		// Azure includes metadata in LIST operations, so no extra API call needed
		info.CreatedAt = item.Properties.CreationTime.UTC()
		if item.Metadata != nil {
			if ts, ok := item.Metadata[MetadataKeyTimestamp]; ok && ts != nil {
				if parsed, err := time.Parse(time.RFC3339Nano, *ts); err == nil {
					info.CreatedAt = parsed
				}
			}
		}

		itr.pageItems = append(itr.pageItems, info)
	}

	return len(itr.pageItems) > 0 || itr.pager.More()
}

func (itr *ltxFileIterator) Err() error { return itr.err }

func (itr *ltxFileIterator) Item() *ltx.FileInfo {
	return itr.info
}

func isNotExists(err error) bool {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.ErrorCode == string(bloberror.BlobNotFound) || respErr.ErrorCode == string(bloberror.ContainerNotFound)
	}
	return false
}

type sasPolicy struct {
	source litestream.CredentialSource
	mu     sync.Mutex
	token  string
	until  time.Time
}

func (p *sasPolicy) Do(req *policy.Request) (*http.Response, error) {
	token, err := p.current(req.Raw().Context())
	if err != nil {
		return nil, err
	}
	raw := req.Raw()
	if raw.URL.RawQuery == "" {
		raw.URL.RawQuery = token
	} else {
		raw.URL.RawQuery += "&" + token
	}
	return req.Next()
}

func (p *sasPolicy) current(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Now().Before(p.until) {
		return p.token, nil
	}
	var sas struct {
		SASToken  string `json:"sas_token"`
		ExpiresIn int64  `json:"expires_in"`
	}
	if err := p.source.Fetch(ctx, &sas); err != nil {
		return "", err
	}
	p.token = strings.TrimPrefix(sas.SASToken, "?")
	p.until = time.Now().Add(time.Duration(sas.ExpiresIn) * time.Second)
	return p.token, nil
}
