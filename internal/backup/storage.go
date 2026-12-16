package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	ErrObjectNotFound   = errors.New("backup: object not found")
	ErrInvalidObjectKey = errors.New("backup: invalid or unsafe object key")
	ErrStorageIO        = errors.New("backup: storage backend failure")
)

// ObjectMeta describes a stored backup object in any ObjectStore backend.
type ObjectMeta struct {
	Key          string            `json:"key"`
	Size         int64             `json:"size"`
	SHA256       string            `json:"sha256,omitempty"`
	ETag         string            `json:"etag,omitempty"`
	LastModified time.Time         `json:"last_modified"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// ObjectStore abstracts durable backup artifact persistence (local filesystem,
// S3-compatible object storage, etc.).
type ObjectStore interface {
	Kind() string
	Put(ctx context.Context, key string, data []byte, metadata map[string]string) (ObjectMeta, error)
	Get(ctx context.Context, key string) ([]byte, ObjectMeta, error)
	Head(ctx context.Context, key string) (ObjectMeta, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]ObjectMeta, error)
}

// ValidateObjectKey guards against directory traversal, Windows/POSIX path
// separator escapes, NUL bytes, and malformed relative object paths.
func ValidateObjectKey(key string) error {
	if key == "" || len(key) > 512 {
		return fmt.Errorf("%w: empty or oversized key", ErrInvalidObjectKey)
	}
	if strings.HasPrefix(key, "/") || strings.Contains(key, "\\") || strings.ContainsRune(key, 0) {
		return fmt.Errorf("%w: unsafe separator or null byte in %q", ErrInvalidObjectKey, key)
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: unsafe path segment in %q", ErrInvalidObjectKey, key)
		}
		for i := 0; i < len(seg); i++ {
			if seg[i] < 0x20 || seg[i] > 0x7e {
				return fmt.Errorf("%w: control/non-ASCII byte in %q", ErrInvalidObjectKey, key)
			}
		}
	}
	cleaned := path.Clean(key)
	if cleaned != key {
		return fmt.Errorf("%w: uncleaned object key %q", ErrInvalidObjectKey, key)
	}
	return nil
}

// LocalObjectStore stores backup artifacts atomically under a fixed root directory.
type LocalObjectStore struct {
	root string
}

// NewLocalObjectStore initializes a path-traversal-hardened local filesystem ObjectStore.
func NewLocalObjectStore(rootDir string) (*LocalObjectStore, error) {
	abs, err := filepath.Abs(strings.TrimSpace(rootDir))
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0o750); err != nil {
		return nil, err
	}
	return &LocalObjectStore{root: abs}, nil
}

func (s *LocalObjectStore) Kind() string { return "local" }

func (s *LocalObjectStore) resolvePath(key string) (string, error) {
	if err := ValidateObjectKey(key); err != nil {
		return "", err
	}
	rel := filepath.FromSlash(key)
	full := filepath.Join(s.root, rel)
	check, err := filepath.Rel(s.root, full)
	if err != nil || check == ".." || strings.HasPrefix(check, ".."+string(filepath.Separator)) || filepath.IsAbs(check) {
		return "", fmt.Errorf("%w: resolved path escapes root", ErrInvalidObjectKey)
	}
	return full, nil
}

func (s *LocalObjectStore) Put(ctx context.Context, key string, data []byte, metadata map[string]string) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	target, err := s.resolvePath(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return ObjectMeta{}, fmt.Errorf("%w: mkdir: %v", ErrStorageIO, err)
	}
	tmp := target + fmt.Sprintf(".tmp.%d", time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return ObjectMeta{}, fmt.Errorf("%w: create temp: %v", ErrStorageIO, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return ObjectMeta{}, fmt.Errorf("%w: write: %v", ErrStorageIO, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return ObjectMeta{}, fmt.Errorf("%w: sync: %v", ErrStorageIO, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return ObjectMeta{}, fmt.Errorf("%w: close: %v", ErrStorageIO, err)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return ObjectMeta{}, fmt.Errorf("%w: rename: %v", ErrStorageIO, err)
	}
	sum := sha256Hex(data)
	metaCopy := make(map[string]string, len(metadata))
	for k, v := range metadata {
		metaCopy[k] = v
	}
	meta := ObjectMeta{
		Key:          key,
		Size:         int64(len(data)),
		SHA256:       sum,
		ETag:         sum,
		LastModified: time.Now().UTC(),
		Metadata:     metaCopy,
	}
	sidecarBytes, _ := json.Marshal(meta)
	_ = os.WriteFile(target+".meta.json", sidecarBytes, 0o600)
	return meta, nil
}

func (s *LocalObjectStore) Get(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	target, err := s.resolvePath(key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ObjectMeta{}, ErrObjectNotFound
		}
		return nil, ObjectMeta{}, fmt.Errorf("%w: read: %v", ErrStorageIO, err)
	}
	meta, _ := s.Head(ctx, key)
	meta.Size = int64(len(raw))
	if meta.SHA256 == "" {
		meta.SHA256 = sha256Hex(raw)
	}
	return raw, meta, nil
}

func (s *LocalObjectStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	target, err := s.resolvePath(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	fi, err := os.Stat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return ObjectMeta{}, ErrObjectNotFound
		}
		return ObjectMeta{}, fmt.Errorf("%w: stat: %v", ErrStorageIO, err)
	}
	var meta ObjectMeta
	if sidecar, sErr := os.ReadFile(target + ".meta.json"); sErr == nil {
		_ = json.Unmarshal(sidecar, &meta)
	}
	meta.Key = key
	meta.Size = fi.Size()
	if meta.LastModified.IsZero() {
		meta.LastModified = fi.ModTime().UTC()
	}
	return meta, nil
}

func (s *LocalObjectStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := s.resolvePath(key)
	if err != nil {
		return err
	}
	_ = os.Remove(target + ".meta.json")
	if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("%w: delete: %v", ErrStorageIO, err)
	}
	return nil
}

func (s *LocalObjectStore) List(ctx context.Context, prefix string) ([]ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if prefix != "" {
		if err := ValidateObjectKey(strings.TrimSuffix(prefix, "/")); err != nil {
			return nil, err
		}
	}
	var out []ObjectMeta
	err := filepath.WalkDir(s.root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || strings.HasSuffix(d.Name(), ".meta.json") || strings.Contains(d.Name(), ".tmp.") {
			return nil
		}
		rel, err := filepath.Rel(s.root, p)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			return nil
		}
		meta, hErr := s.Head(ctx, key)
		if hErr == nil {
			out = append(out, meta)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// S3Config configures an S3-compatible HTTP object store adapter.
type S3Config struct {
	Endpoint           string
	Bucket             string
	BearerToken        string
	MultipartThreshold int64
	PartSize           int64
	MaxRetries         int
	HTTPClient         *http.Client
}

// S3CompatibleStore implements ObjectStore against an S3-style REST endpoint,
// supporting multipart upload, object integrity headers, retries, and redirect blocking.
type S3CompatibleStore struct {
	cfg        S3Config
	baseURL    *url.URL
	httpClient *http.Client
}

// NewS3CompatibleStore builds an S3-compatible ObjectStore client.
func NewS3CompatibleStore(cfg S3Config) (*S3CompatibleStore, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid S3 endpoint %q", ErrStorageIO, cfg.Endpoint)
	}
	if strings.TrimSpace(cfg.Bucket) == "" || strings.ContainsAny(cfg.Bucket, "/\\") {
		return nil, fmt.Errorf("%w: invalid S3 bucket %q", ErrStorageIO, cfg.Bucket)
	}
	if cfg.MultipartThreshold <= 0 {
		cfg.MultipartThreshold = 8 << 20 // 8 MiB
	}
	if cfg.PartSize <= 0 {
		cfg.PartSize = 5 << 20 // 5 MiB
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &S3CompatibleStore{cfg: cfg, baseURL: u, httpClient: hc}, nil
}

func (s *S3CompatibleStore) Kind() string { return "s3_compatible" }

func (s *S3CompatibleStore) objectURL(key, rawQuery string) (string, error) {
	if err := ValidateObjectKey(key); err != nil {
		return "", err
	}
	u := *s.baseURL
	u.Path = strings.TrimRight(s.baseURL.Path, "/") + "/" + s.cfg.Bucket + "/" + key
	u.RawQuery = rawQuery
	return u.String(), nil
}

func (s *S3CompatibleStore) doRetry(ctx context.Context, buildReq func() (*http.Request, error)) (*http.Response, []byte, error) {
	backoff := 40 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < s.cfg.MaxRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		req, err := buildReq()
		if err != nil {
			return nil, nil, err
		}
		if s.cfg.BearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+s.cfg.BearerToken)
		}
		resp, err := s.httpClient.Do(req)
		if err == nil {
			body, rErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if rErr == nil && resp.StatusCode < 500 {
				return resp, body, nil
			}
			if rErr != nil {
				lastErr = rErr
			} else {
				lastErr = fmt.Errorf("s3 status %d", resp.StatusCode)
			}
		} else {
			lastErr = err
		}
		if attempt == s.cfg.MaxRetries-1 {
			break
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(backoff):
			backoff *= 2
		}
	}
	return nil, nil, fmt.Errorf("%w: %v", ErrStorageIO, lastErr)
}

func (s *S3CompatibleStore) Put(ctx context.Context, key string, data []byte, metadata map[string]string) (ObjectMeta, error) {
	if int64(len(data)) > s.cfg.MultipartThreshold {
		return s.putMultipart(ctx, key, data, metadata)
	}
	target, err := s.objectURL(key, "")
	if err != nil {
		return ObjectMeta{}, err
	}
	sum := sha256Hex(data)
	resp, _, err := s.doRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Amz-Meta-Sha256", sum)
		for k, v := range metadata {
			req.Header.Set("X-Amz-Meta-"+k, v)
		}
		return req, nil
	})
	if err != nil {
		return ObjectMeta{}, err
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return ObjectMeta{}, fmt.Errorf("%w: s3 PUT returned %d", ErrStorageIO, resp.StatusCode)
	}
	return ObjectMeta{
		Key:          key,
		Size:         int64(len(data)),
		SHA256:       sum,
		ETag:         strings.Trim(resp.Header.Get("ETag"), `"`),
		LastModified: time.Now().UTC(),
		Metadata:     metadata,
	}, nil
}

func (s *S3CompatibleStore) putMultipart(ctx context.Context, key string, data []byte, metadata map[string]string) (ObjectMeta, error) {
	initURL, err := s.objectURL(key, "uploads=")
	if err != nil {
		return ObjectMeta{}, err
	}
	sum := sha256Hex(data)
	initResp, initBody, err := s.doRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, initURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-Amz-Meta-Sha256", sum)
		for k, v := range metadata {
			req.Header.Set("X-Amz-Meta-"+k, v)
		}
		return req, nil
	})
	if err != nil {
		return ObjectMeta{}, err
	}
	if initResp.StatusCode != http.StatusOK {
		return ObjectMeta{}, fmt.Errorf("%w: multipart init returned %d", ErrStorageIO, initResp.StatusCode)
	}
	var initOut struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(initBody, &initOut); err != nil || initOut.UploadID == "" {
		return ObjectMeta{}, fmt.Errorf("%w: invalid multipart init response", ErrStorageIO)
	}

	var parts []struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	}
	partSize := s.cfg.PartSize
	for off, num := 0, 1; off < len(data); off, num = off+int(partSize), num+1 {
		end := off + int(partSize)
		if end > len(data) {
			end = len(data)
		}
		chunk := data[off:end]
		partURL, _ := s.objectURL(key, fmt.Sprintf("partNumber=%d&uploadId=%s", num, url.QueryEscape(initOut.UploadID)))
		pResp, _, pErr := s.doRetry(ctx, func() (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodPut, partURL, bytes.NewReader(chunk))
		})
		if pErr != nil || (pResp.StatusCode != http.StatusOK && pResp.StatusCode != http.StatusCreated) {
			return ObjectMeta{}, fmt.Errorf("%w: upload part %d failed", ErrStorageIO, num)
		}
		parts = append(parts, struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		}{PartNumber: num, ETag: strings.Trim(pResp.Header.Get("ETag"), `"`)})
	}

	compURL, _ := s.objectURL(key, fmt.Sprintf("uploadId=%s", url.QueryEscape(initOut.UploadID)))
	type compReq struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Part    []struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	compBytes, _ := xml.Marshal(compReq{Part: parts})
	cResp, _, cErr := s.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodPost, compURL, bytes.NewReader(compBytes))
	})
	if cErr != nil || cResp.StatusCode != http.StatusOK {
		return ObjectMeta{}, fmt.Errorf("%w: multipart complete failed", ErrStorageIO)
	}
	return ObjectMeta{
		Key:          key,
		Size:         int64(len(data)),
		SHA256:       sum,
		ETag:         sum,
		LastModified: time.Now().UTC(),
		Metadata:     metadata,
	}, nil
}

func (s *S3CompatibleStore) Get(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	target, err := s.objectURL(key, "")
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	resp, body, err := s.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	})
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, ObjectMeta{}, ErrObjectNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, ObjectMeta{}, fmt.Errorf("%w: s3 GET returned %d", ErrStorageIO, resp.StatusCode)
	}
	gotSum := sha256Hex(body)
	if hdrSum := strings.TrimSpace(resp.Header.Get("X-Amz-Meta-Sha256")); hdrSum != "" && hdrSum != gotSum {
		return nil, ObjectMeta{}, fmt.Errorf("%w: s3 object digest mismatch", ErrChecksumMismatch)
	}
	return body, ObjectMeta{
		Key:          key,
		Size:         int64(len(body)),
		SHA256:       gotSum,
		ETag:         strings.Trim(resp.Header.Get("ETag"), `"`),
		LastModified: time.Now().UTC(),
	}, nil
}

func (s *S3CompatibleStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	target, err := s.objectURL(key, "")
	if err != nil {
		return ObjectMeta{}, err
	}
	resp, _, err := s.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodHead, target, nil)
	})
	if err != nil {
		return ObjectMeta{}, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMeta{}, ErrObjectNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return ObjectMeta{}, fmt.Errorf("%w: s3 HEAD returned %d", ErrStorageIO, resp.StatusCode)
	}
	size, _ := strconv.ParseInt(resp.Header.Get("Content-Length"), 10, 64)
	return ObjectMeta{
		Key:    key,
		Size:   size,
		SHA256: strings.TrimSpace(resp.Header.Get("X-Amz-Meta-Sha256")),
		ETag:   strings.Trim(resp.Header.Get("ETag"), `"`),
	}, nil
}

func (s *S3CompatibleStore) Delete(ctx context.Context, key string) error {
	target, err := s.objectURL(key, "")
	if err != nil {
		return err
	}
	resp, _, err := s.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	})
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("%w: s3 DELETE returned %d", ErrStorageIO, resp.StatusCode)
	}
	return nil
}

func (s *S3CompatibleStore) List(ctx context.Context, prefix string) ([]ObjectMeta, error) {
	u := *s.baseURL
	u.Path = strings.TrimRight(s.baseURL.Path, "/") + "/" + s.cfg.Bucket
	q := url.Values{}
	q.Set("list-type", "2")
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	u.RawQuery = q.Encode()
	resp, body, err := s.doRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: s3 LIST returned %d", ErrStorageIO, resp.StatusCode)
	}
	var out struct {
		Contents []struct {
			Key  string `xml:"Key"`
			Size int64  `xml:"Size"`
			ETag string `xml:"ETag"`
		} `xml:"Contents"`
	}
	if err := xml.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: parse s3 list: %v", ErrStorageIO, err)
	}
	items := make([]ObjectMeta, 0, len(out.Contents))
	for _, c := range out.Contents {
		items = append(items, ObjectMeta{Key: c.Key, Size: c.Size, ETag: strings.Trim(c.ETag, `"`)})
	}
	return items, nil
}
