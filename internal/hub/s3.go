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

package hub

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

type listBucketResultV2 struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
		ETag string `xml:"ETag"`
	} `xml:"Contents"`
}

func downloadS3(ctx context.Context, hc *http.Client, opts Options) (*Result, error) {
	if opts.Bucket == "" {
		return nil, errors.New("S3 bucket is required")
	}
	region := opts.Region
	if region == "" {
		region = "us-east-1"
	}
	rawEndpoint := opts.Endpoint
	if rawEndpoint == "" {
		rawEndpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", region)
	}
	base, err := validateBaseURL(rawEndpoint)
	if err != nil {
		return nil, err
	}
	prefix := strings.TrimLeft(opts.Prefix, "/")
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	files, err := listS3(ctx, hc, base, opts.Bucket, prefix, region, opts)
	if err != nil {
		return nil, err
	}
	files = Select(files, opts)
	if len(files) == 0 {
		return nil, fmt.Errorf("s3://%s/%s has no files to download", opts.Bucket, prefix)
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return nil, err
	}
	realOut, err := filepath.EvalSymlinks(opts.OutDir)
	if err != nil {
		return nil, err
	}

	rev := fmt.Sprintf("s3://%s/%s", opts.Bucket, strings.TrimSuffix(prefix, "/"))
	prog := newProgressTracker(opts.ProgressWriter, opts.ProgressInterval, "files", len(files), sumFileSizes(files))
	prog.Start(rev, "", opts.Concurrency)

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
			n, err := fetchS3Object(gctx, hc, f, dst, region, opts, prog)
			if err != nil {
				return fmt.Errorf("download s3 %s: %w", f.Path, err)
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

func listS3(ctx context.Context, hc *http.Client, base, bucket, prefix, region string, opts Options) ([]File, error) {
	const maxPages = 10000
	var files []File
	var token string
	for range maxPages {
		q := url.Values{}
		q.Set("list-type", "2")
		if prefix != "" {
			q.Set("prefix", prefix)
		}
		if token != "" {
			q.Set("continuation-token", token)
		}
		u := fmt.Sprintf("%s/%s?%s", base, url.PathEscape(bucket), q.Encode())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		if opts.AccessKeyID != "" {
			signS3V4(req, region, opts.AccessKeyID, opts.SecretAccessKey, opts.SessionToken, time.Now().UTC())
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, fmt.Errorf("list s3 bucket %s: %w", bucket, err)
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("list s3 bucket %s: HTTP %d: %s", bucket, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		if rerr != nil {
			return nil, rerr
		}
		var res listBucketResultV2
		if err := xml.Unmarshal(body, &res); err != nil {
			return nil, fmt.Errorf("decode s3 list response: %w", err)
		}
		for _, item := range res.Contents {
			if strings.HasSuffix(item.Key, "/") {
				continue
			}
			rel := strings.TrimPrefix(item.Key, prefix)
			if rel == "" {
				continue
			}
			objURL := fmt.Sprintf("%s/%s/%s", base, url.PathEscape(bucket), escapePathSegments(item.Key))
			files = append(files, File{
				Path: rel,
				Size: item.Size,
				URL:  objURL,
			})
		}
		if !res.IsTruncated || res.NextContinuationToken == "" {
			break
		}
		token = res.NextContinuationToken
	}
	return files, nil
}

func fetchS3Object(ctx context.Context, hc *http.Client, f File, dst, region string, opts Options, prog *progressTracker) (int64, error) {
	return runWithRetry(ctx, f, dst, opts.MaxRetries, opts.RetryBaseDelay, prog,
		func(ctx context.Context, part string, prevOffset int64, state *fetchState) (attemptResult, error) {
			return fetchS3ObjectOnce(ctx, hc, f, dst, part, region, opts, prevOffset, state, prog)
		})
}

func fetchS3ObjectOnce(
	ctx context.Context,
	hc *http.Client,
	f File,
	dst, part, region string,
	opts Options,
	offset int64,
	state *fetchState,
	prog *progressTracker,
) (attemptResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.URL, nil)
	if err != nil {
		return attemptResult{disp: dispositionFail}, err
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	if opts.AccessKeyID != "" {
		signS3V4(req, region, opts.AccessKeyID, opts.SecretAccessKey, opts.SessionToken, time.Now().UTC())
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
		flags |= os.O_TRUNC
		startOffset = 0
	case http.StatusRequestedRangeNotSatisfiable:
		startOffset = offset
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		err := fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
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

// signS3V4 signs an empty-payload GET request with AWS Signature Version 4.
func signS3V4(req *http.Request, region, accessKey, secretKey, sessionToken string, now time.Time) {
	const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", emptyPayloadHash)
	if sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", sessionToken)
	}

	host := req.URL.Host
	headers := map[string]string{
		"host":                 host,
		"x-amz-content-sha256": emptyPayloadHash,
		"x-amz-date":           amzDate,
	}
	if sessionToken != "" {
		headers["x-amz-security-token"] = sessionToken
	}
	if r := req.Header.Get("Range"); r != "" {
		headers["range"] = r
	}

	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var canonHeaders strings.Builder
	for _, k := range keys {
		canonHeaders.WriteString(k)
		canonHeaders.WriteByte(':')
		canonHeaders.WriteString(strings.TrimSpace(headers[k]))
		canonHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(keys, ";")

	canonPath := req.URL.EscapedPath()
	if canonPath == "" {
		canonPath = "/"
	}
	canonQuery := canonicalQueryString(req.URL.Query())
	canonicalReq := strings.Join([]string{
		req.Method,
		canonPath,
		canonQuery,
		canonHeaders.String(),
		signedHeaders,
		emptyPayloadHash,
	}, "\n")

	reqHash := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	stringToSign := fmt.Sprintf("AWS4-HMAC-SHA256\n%s\n%s\n%s", amzDate, scope, hex.EncodeToString(reqHash[:]))

	kDate := hmacSHA256([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signedHeaders, sig))
}

func canonicalQueryString(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var parts []string
	for _, k := range keys {
		vals := append([]string(nil), q[k]...)
		slices.Sort(vals)
		ek := awsEscape(k)
		for _, v := range vals {
			parts = append(parts, ek+"="+awsEscape(v))
		}
	}
	return strings.Join(parts, "&")
}

func awsEscape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(data))
	return h.Sum(nil)
}
