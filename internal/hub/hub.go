/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package hub downloads model repositories from HuggingFace or ModelScope
// straight into a local staging directory.
package hub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

// Provider is an external model hub.
type Provider string

const (
	// ProviderHuggingFace is huggingface.co or a mirror set through Endpoint / HF_ENDPOINT.
	ProviderHuggingFace Provider = "HuggingFace"
	// ProviderModelScope is modelscope.cn or a mirror.
	ProviderModelScope Provider = "ModelScope"
	// ProviderS3 downloads from S3, MinIO, Alibaba OSS or any S3-compatible object store.
	ProviderS3 Provider = "S3"
	// ProviderOCI downloads model artifacts from an OCI registry (ORAS / ModelPack / Harbor / GHCR).
	ProviderOCI Provider = "OCI"

	schemeHTTPS = "https"
)

// Options configures a download.
type Options struct {
	Provider Provider
	RepoID   string
	// Revision is a branch, tag or commit. Defaults to main (HF) or master (ModelScope).
	Revision string
	// Endpoint overrides the hub base URL (or S3 endpoint URL).
	Endpoint string
	// Token is sent as a bearer token for gated repositories.
	Token string
	// S3 options (used when Provider == ProviderS3).
	Bucket          string
	Prefix          string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// OCI basic auth credentials (used when Provider == ProviderOCI).
	Username string
	Password string
	// OutDir receives the files. It is created if missing.
	OutDir string
	// Concurrency bounds parallel file downloads. Defaults to 4.
	Concurrency int
	// Include keeps only files matching one of these globs (path or base name).
	Include []string
	// Exclude drops files matching one of these globs.
	Exclude []string
	// IncludeTrainingStates keeps optimizer / scheduler / rng state files.
	IncludeTrainingStates bool
	HTTPClient            *http.Client
	// ProgressWriter receives human-readable download progress logs when non-nil.
	ProgressWriter io.Writer
	// ProgressInterval controls how often periodic progress summaries are emitted
	// during long downloads. Defaults to 15s when zero or negative.
	ProgressInterval time.Duration
	// MaxRetries sets the maximum number of attempts per file on transient errors.
	// Defaults to 8 when zero or negative.
	MaxRetries int
	// RetryBaseDelay sets the initial backoff delay before the first retry.
	// Defaults to 2s when zero or negative and backs off exponentially up to 30s.
	RetryBaseDelay time.Duration
}

// File is one entry of a hub repository.
type File struct {
	Path   string
	Size   int64
	SHA256 string // LFS OID when the hub reports one
	URL    string
}

// Result summarizes a download.
type Result struct {
	// Revision is the resolved commit when the hub reports one.
	Revision   string
	Files      int
	Bytes      int64
	Skipped    int
	Downloaded int
}

var hashBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 1024*1024)
		return &b
	},
}

func defaultHTTPClient() *http.Client {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			orig := via[0].URL
			if orig.Scheme == schemeHTTPS && req.URL.Scheme != schemeHTTPS {
				return fmt.Errorf("%w from https to %s", errRedirectDowngrade, req.URL.Scheme)
			}
			// Never leak hub bearer tokens or AWS signature headers to third-party hosts.
			if !strings.EqualFold(req.URL.Host, orig.Host) {
				req.Header.Del("Authorization")
				req.Header.Del("X-Amz-Security-Token")
				req.Header.Del("X-Amz-Date")
				req.Header.Del("X-Amz-Content-Sha256")
			}
			return nil
		},
	}
}

func validateRepoID(repoID string) error {
	if repoID == "" {
		return errors.New("repoID is required")
	}
	if strings.HasPrefix(repoID, "/") || strings.HasSuffix(repoID, "/") ||
		strings.ContainsAny(repoID, "?#\\\x00") {
		return fmt.Errorf("invalid repoID %q", repoID)
	}
	for seg := range strings.SplitSeq(repoID, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid repoID %q", repoID)
		}
	}
	return nil
}

func validateBaseURL(raw string) (string, error) {
	trimmed := strings.TrimRight(raw, "/")
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid hub endpoint %q: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != schemeHTTPS) || u.Host == "" {
		return "", fmt.Errorf("invalid hub endpoint %q: must be http or https with host", raw)
	}
	return trimmed, nil
}

func escapePathSegments(p string) string {
	segs := strings.Split(p, "/")
	for i := range segs {
		segs[i] = url.PathEscape(segs[i])
	}
	return strings.Join(segs, "/")
}

// Download lists the repository and fetches every selected file into
// OutDir. Files that already exist with the expected size (and LFS sha256,
// when known) are skipped, and partial downloads resume from *.part files.
func Download(ctx context.Context, opts Options) (*Result, error) {
	if opts.OutDir == "" {
		return nil, errors.New("output directory is required")
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = defaultHTTPClient()
	}
	switch opts.Provider {
	case ProviderS3:
		return downloadS3(ctx, hc, opts)
	case ProviderOCI:
		return downloadOCI(ctx, hc, opts)
	}
	if err := validateRepoID(opts.RepoID); err != nil {
		return nil, err
	}
	rev, files, err := List(ctx, hc, opts)
	if err != nil {
		return nil, err
	}
	files = Select(files, opts)
	if len(files) == 0 {
		return nil, fmt.Errorf("repository %s has no files to download", opts.RepoID)
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return nil, err
	}
	realOut, err := filepath.EvalSymlinks(opts.OutDir)
	if err != nil {
		return nil, err
	}

	prog := newProgressTracker(opts.ProgressWriter, opts.ProgressInterval, "files", len(files), sumFileSizes(files))
	prog.Start(opts.RepoID, rev, opts.Concurrency)

	var bytes, skipped, downloaded atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(opts.Concurrency)
	prog.StartTicker(gctx)
	defer prog.Stop()
	for _, f := range files {
		g.Go(func() error {
			dst, err := safeJoin(realOut, f.Path)
			if err != nil {
				return err
			}
			if err := ensureNoSymlinks(realOut, dst); err != nil {
				return err
			}
			done, err := alreadyDownloaded(dst, f)
			if err != nil {
				return err
			}
			if done {
				skipped.Add(1)
				bytes.Add(f.Size)
				prog.FileSkipped(f.Path, f.Size)
				return nil
			}
			n, err := fetch(gctx, hc, f, dst, opts.Token, opts.MaxRetries, opts.RetryBaseDelay, prog)
			if err != nil {
				return fmt.Errorf("download %s: %w", f.Path, err)
			}
			downloaded.Add(1)
			bytes.Add(n)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return &Result{
		Revision:   rev,
		Files:      len(files),
		Bytes:      bytes.Load(),
		Skipped:    int(skipped.Load()),
		Downloaded: int(downloaded.Load()),
	}, nil
}

// Select applies the default exclusions and the include / exclude globs.
func Select(files []File, opts Options) []File {
	out := make([]File, 0, len(files))
	for _, f := range files {
		if excludedByDefault(f.Path, opts.IncludeTrainingStates) {
			continue
		}
		if len(opts.Include) > 0 && !matchAny(f.Path, opts.Include) {
			continue
		}
		if matchAny(f.Path, opts.Exclude) {
			continue
		}
		out = append(out, f)
	}
	return out
}

// List returns the resolved revision and the files of the repository.
func List(ctx context.Context, hc *http.Client, opts Options) (string, []File, error) {
	if err := validateRepoID(opts.RepoID); err != nil {
		return "", nil, err
	}
	switch opts.Provider {
	case ProviderModelScope:
		return listModelScope(ctx, hc, opts)
	case ProviderHuggingFace, "":
		return listHuggingFace(ctx, hc, opts)
	default:
		return "", nil, fmt.Errorf("unknown provider %q", opts.Provider)
	}
}

func listModelScope(ctx context.Context, hc *http.Client, opts Options) (string, []File, error) {
	rev := opts.Revision
	if rev == "" {
		rev = "master"
	}
	rawBase := opts.Endpoint
	if rawBase == "" {
		rawBase = "https://modelscope.cn"
	}
	base, err := validateBaseURL(rawBase)
	if err != nil {
		return "", nil, err
	}
	apiURL := fmt.Sprintf("%s/api/v1/models/%s/repo/files?Revision=%s&Recursive=True",
		base, escapePathSegments(opts.RepoID), url.QueryEscape(rev))
	body, err := getJSON(ctx, hc, apiURL, opts.Token)
	if err != nil {
		return "", nil, fmt.Errorf("list ModelScope files: %w", err)
	}
	var resp struct {
		Data struct {
			Files []struct {
				Name     string `json:"Name"`
				Path     string `json:"Path"`
				Type     string `json:"Type"`
				Size     int64  `json:"Size"`
				Sha256   string `json:"Sha256"`
				Revision string `json:"Revision"`
			} `json:"Files"`
		} `json:"Data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", nil, err
	}
	resolved := rev
	var out []File
	for _, f := range resp.Data.Files {
		if f.Type == "tree" {
			continue
		}
		p := f.Path
		if p == "" {
			p = f.Name
		}
		if f.Revision != "" {
			resolved = f.Revision
		}
		out = append(out, File{
			Path:   p,
			Size:   f.Size,
			SHA256: f.Sha256,
			URL: fmt.Sprintf("%s/api/v1/models/%s/repo?Revision=%s&FilePath=%s",
				base, escapePathSegments(opts.RepoID), url.QueryEscape(rev), url.QueryEscape(p)),
		})
	}
	return resolved, out, nil
}

func listHuggingFace(ctx context.Context, hc *http.Client, opts Options) (string, []File, error) {
	rev := opts.Revision
	if rev == "" {
		rev = "main"
	}
	rawBase := opts.Endpoint
	if rawBase == "" {
		rawBase = os.Getenv("HF_ENDPOINT")
	}
	if rawBase == "" {
		rawBase = "https://huggingface.co"
	}
	base, err := validateBaseURL(rawBase)
	if err != nil {
		return "", nil, err
	}
	repoEsc := escapePathSegments(opts.RepoID)
	resolved := resolveHuggingFaceRevision(ctx, hc, base, repoEsc, rev, opts.Token)
	treeURL := fmt.Sprintf("%s/api/models/%s/tree/%s?recursive=true", base, repoEsc, url.PathEscape(resolved))
	body, err := getJSON(ctx, hc, treeURL, opts.Token)
	if err != nil {
		return "", nil, fmt.Errorf("list HuggingFace files: %w", err)
	}
	var items []struct {
		Type string `json:"type"`
		Path string `json:"path"`
		Size int64  `json:"size"`
		LFS  *struct {
			OID  string `json:"oid"`
			Size int64  `json:"size"`
		} `json:"lfs"`
	}
	if err := json.Unmarshal(body, &items); err != nil {
		return "", nil, err
	}
	var out []File
	for _, it := range items {
		if it.Type != "file" {
			continue
		}
		f := File{
			Path: it.Path,
			Size: it.Size,
			URL:  fmt.Sprintf("%s/%s/resolve/%s/%s", base, repoEsc, url.PathEscape(resolved), escapePathSegments(it.Path)),
		}
		if it.LFS != nil {
			if it.LFS.Size > 0 {
				f.Size = it.LFS.Size
			}
			f.SHA256 = it.LFS.OID
		}
		out = append(out, f)
	}
	return resolved, out, nil
}

func resolveHuggingFaceRevision(ctx context.Context, hc *http.Client, base, repoID, rev, token string) string {
	body, err := getJSON(ctx, hc, fmt.Sprintf("%s/api/models/%s/revision/%s", base, repoID, url.PathEscape(rev)), token)
	if err != nil {
		return rev
	}
	var meta struct {
		SHA string `json:"sha"`
	}
	if json.Unmarshal(body, &meta) == nil && meta.SHA != "" {
		return meta.SHA
	}
	return rev
}

func getJSON(ctx context.Context, hc *http.Client, rawURL, token string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if len(msg) > 512 {
			msg = msg[:512] + "..."
		}
		return nil, fmt.Errorf("GET %s returned %d: %s", rawURL, resp.StatusCode, msg)
	}
	return body, nil
}

// fetch downloads f into dst through dst.part, retrying transient failures
// and resuming partial files with Range requests before verifying size/sha256.
func fetch(
	ctx context.Context,
	hc *http.Client,
	f File,
	dst, token string,
	maxAttempts int,
	retryBase time.Duration,
	prog *progressTracker,
) (int64, error) {
	return runWithRetry(ctx, f, dst, maxAttempts, retryBase, prog,
		func(ctx context.Context, part string, prevOffset int64, state *fetchState) (attemptResult, error) {
			return fetchOnce(ctx, hc, f, dst, part, token, prevOffset, state, prog)
		})
}

func fetchOnce(
	ctx context.Context,
	hc *http.Client,
	f File,
	dst, part, token string,
	offset int64,
	state *fetchState,
	prog *progressTracker,
) (attemptResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.URL, nil)
	if err != nil {
		return attemptResult{disp: dispositionFail}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	resp, err := hc.Do(req)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, errRedirectDowngrade) {
			return attemptResult{disp: dispositionFail}, err
		}
		return attemptResult{disp: dispositionResume}, err
	}
	defer func() { _ = resp.Body.Close() }()

	flags := os.O_CREATE | os.O_WRONLY
	remaining := f.Size
	var startOffset int64
	switch resp.StatusCode {
	case http.StatusPartialContent:
		if offset == 0 {
			flags |= os.O_TRUNC
		} else {
			flags |= os.O_APPEND
			startOffset = offset
		}
		if f.Size > 0 {
			remaining = f.Size - startOffset
		}
	case http.StatusOK:
		// The server ignored the Range header; start over.
		flags |= os.O_TRUNC
		startOffset = 0
	case http.StatusRequestedRangeNotSatisfiable:
		// The part file may already be complete (or stale/corrupt; verified below).
		startOffset = offset
	default:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		err := fmt.Errorf("GET %s returned %d", f.URL, resp.StatusCode)
		if isRetryableHTTPStatus(resp.StatusCode) {
			return attemptResult{
				disp:       dispositionResume,
				retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
			}, err
		}
		return attemptResult{disp: dispositionFail}, err
	}

	state.syncOffset(prog, startOffset)

	if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		if err := copyResponseToPart(ctx, resp.Body, part, flags, remaining, state, prog); err != nil {
			if ctx.Err() != nil || isLocalFSError(err) {
				return attemptResult{disp: dispositionFail, bodyAttempted: true}, err
			}
			return attemptResult{disp: dispositionResume, bodyAttempted: true}, err
		}
	}

	if err := verify(part, f); err != nil {
		if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable && errors.Is(err, errTruncated) {
			return attemptResult{disp: dispositionResume, bodyAttempted: true}, err
		}
		return attemptResult{disp: dispositionRestart, bodyAttempted: true}, err
	}
	if err := os.Rename(part, dst); err != nil {
		return attemptResult{disp: dispositionFail}, err
	}
	st, err := os.Stat(dst)
	if err != nil {
		return attemptResult{disp: dispositionFail}, err
	}
	return attemptResult{size: st.Size()}, nil
}

func copyResponseToPart(
	ctx context.Context,
	body io.Reader,
	part string,
	flags int,
	remaining int64,
	state *fetchState,
	prog *progressTracker,
) error {
	out, err := os.OpenFile(part, flags, 0o644)
	if err != nil {
		return err
	}
	reader := body
	if remaining > 0 {
		reader = io.LimitReader(body, remaining+1)
	}
	var attemptTransferred int64
	reader = prog.wrapReader(reader, &attemptTransferred)
	bufPtr := hashBufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(out, reader, *bufPtr)
	hashBufPool.Put(bufPtr)
	state.recordAttemptBytes(attemptTransferred)
	closeErr := out.Close()
	if copyErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return copyErr
	}
	return closeErr
}

func alreadyDownloaded(dst string, f File) (bool, error) {
	st, err := os.Stat(dst)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if f.Size > 0 && st.Size() != f.Size {
		return false, nil
	}
	return verify(dst, f) == nil, nil
}

func verify(p string, f File) error {
	st, err := os.Stat(p)
	if err != nil {
		return err
	}
	if f.Size > 0 && st.Size() < f.Size {
		return fmt.Errorf("%w: size mismatch for %s: got %d, want %d", errTruncated, f.Path, st.Size(), f.Size)
	}
	if f.Size > 0 && st.Size() > f.Size {
		return fmt.Errorf("%w: size mismatch for %s: got %d, want %d", errCorrupt, f.Path, st.Size(), f.Size)
	}
	if !isSHA256(f.SHA256) {
		return nil
	}
	sum, err := FileSHA256(p)
	if err != nil {
		return err
	}
	if !strings.EqualFold(sum, f.SHA256) {
		return fmt.Errorf("%w: sha256 mismatch for %s", errCorrupt, f.Path)
	}
	return nil
}

// FileSHA256 returns the lowercase hex sha256 of a file.
func FileSHA256(p string) (string, error) {
	fh, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer func() { _ = fh.Close() }()
	h := sha256.New()
	bufPtr := hashBufPool.Get().(*[]byte)
	_, err = io.CopyBuffer(h, fh, *bufPtr)
	hashBufPool.Put(bufPtr)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func ensureNoSymlinks(root, target string) error {
	rel, err := filepath.Rel(root, target)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return fmt.Errorf("refusing unsafe repository path %q", target)
	}
	cur := root
	for seg := range strings.SplitSeq(filepath.ToSlash(rel), "/") {
		cur = filepath.Join(cur, seg)
		fi, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to write through symlink %q", cur)
		}
	}
	return nil
}

func isSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// safeJoin joins a repository path under root and rejects traversal.
func safeJoin(root, rel string) (string, error) {
	clean := path.Clean("/" + rel)
	if rel == "" || strings.Contains(rel, "\\") || clean != "/"+rel {
		return "", fmt.Errorf("refusing unsafe repository path %q", rel)
	}
	return filepath.Join(root, filepath.FromSlash(rel)), nil
}

func excludedByDefault(p string, includeTrainingStates bool) bool {
	low := strings.ToLower(p)
	base := path.Base(low)
	if strings.HasPrefix(low, ".git/") || base == ".gitattributes" || base == ".gitignore" {
		return true
	}
	if includeTrainingStates {
		return false
	}
	return strings.HasPrefix(base, "optimizer") ||
		strings.HasPrefix(base, "scheduler.pt") ||
		strings.HasPrefix(base, "rng_state") ||
		strings.HasPrefix(base, "zero_pp_rank") ||
		strings.HasPrefix(low, "wandb/")
}

func matchAny(p string, patterns []string) bool {
	base := path.Base(p)
	for _, pat := range patterns {
		if ok, _ := path.Match(pat, p); ok {
			return true
		}
		if ok, _ := path.Match(pat, base); ok {
			return true
		}
	}
	return false
}
