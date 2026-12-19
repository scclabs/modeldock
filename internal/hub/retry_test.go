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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newSingleFileHFServer(t *testing.T, payload string, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	const filename = "model.safetensors"
	mux := http.NewServeMux()
	mux.HandleFunc("/api/models/org/repo/revision/main", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"sha":"rev1"}`)
	})
	mux.HandleFunc("/api/models/org/repo/tree/rev1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{
				"type": "file",
				"path": filename,
				"size": len(payload),
				"lfs":  map[string]any{"oid": sha(payload), "size": len(payload)},
			},
		})
	})
	mux.HandleFunc("/org/repo/resolve/rev1/"+filename, handler)
	return httptest.NewServer(mux)
}

func TestFetchResumesPrematureEOFAndTruncatedBody(t *testing.T) {
	payload := strings.Repeat("A", 2000) + strings.Repeat("B", 2000) + strings.Repeat("C", 2000)
	var mu sync.Mutex
	var seenRanges []string
	var attempt atomic.Int32

	srv := newSingleFileHFServer(t, payload, func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		mu.Lock()
		seenRanges = append(seenRanges, r.Header.Get("Range"))
		mu.Unlock()

		switch n {
		case 1:
			// Clean truncated HTTP response (no TCP error; verify detects size < f.Size).
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload[:2000]))
		case 2:
			// Unexpected EOF mid-stream (Content-Length promises 4000, sends only 2000).
			w.Header().Set("Content-Length", "4000")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(payload[2000:4000]))
		default:
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(payload[4000:]))
		}
	})
	defer srv.Close()

	var logBuf bytes.Buffer
	out := t.TempDir()
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		MaxRetries:     5,
		RetryBaseDelay: time.Millisecond,
		ProgressWriter: &logBuf,
	})
	if err != nil {
		t.Fatalf("Download failed: %v\nlogs:\n%s", err, logBuf.String())
	}
	if res.Bytes != int64(len(payload)) || res.Downloaded != 1 {
		t.Fatalf("unexpected result: %+v", res)
	}
	got, err := os.ReadFile(filepath.Join(out, "model.safetensors"))
	if err != nil || string(got) != payload {
		t.Fatalf("downloaded payload mismatch: err=%v len=%d", err, len(got))
	}
	wantRanges := []string{"", "bytes=2000-", "bytes=4000-"}
	if len(seenRanges) != len(wantRanges) {
		t.Fatalf("seenRanges = %v, want %v", seenRanges, wantRanges)
	}
	for i := range wantRanges {
		if seenRanges[i] != wantRanges[i] {
			t.Errorf("attempt %d Range = %q, want %q", i+1, seenRanges[i], wantRanges[i])
		}
	}
	if strings.Count(logBuf.String(), "retrying model.safetensors") != 2 {
		t.Errorf("expected 2 retry log lines, got:\n%s", logBuf.String())
	}
}

func TestFetchRetriesTransient503And429(t *testing.T) {
	payload := strings.Repeat("Z", 1024)
	var attempt atomic.Int32
	srv := newSingleFileHFServer(t, payload, func(w http.ResponseWriter, _ *http.Request) {
		switch attempt.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload))
		}
	})
	defer srv.Close()

	var logBuf bytes.Buffer
	out := t.TempDir()
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		MaxRetries:     4,
		RetryBaseDelay: time.Millisecond,
		ProgressWriter: &logBuf,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 1 || attempt.Load() != 3 {
		t.Fatalf("unexpected result=%+v attempts=%d", res, attempt.Load())
	}
	if !strings.Contains(logBuf.String(), "returned 503") || !strings.Contains(logBuf.String(), "returned 429") {
		t.Errorf("expected 503 and 429 retry logs, got:\n%s", logBuf.String())
	}
}

func TestFetchCorruptSHA256DeletesPartAndSucceedsOnFreshRetry(t *testing.T) {
	payload := strings.Repeat("G", 2048)
	corrupt := strings.Repeat("E", 2048)
	var attempt atomic.Int32
	var secondRange atomic.Value
	secondRange.Store("unset")

	srv := newSingleFileHFServer(t, payload, func(w http.ResponseWriter, r *http.Request) {
		if attempt.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(corrupt))
			return
		}
		secondRange.Store(r.Header.Get("Range"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	})
	defer srv.Close()

	out := t.TempDir()
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 1 || attempt.Load() != 2 {
		t.Fatalf("unexpected result=%+v attempts=%d", res, attempt.Load())
	}
	if got := secondRange.Load().(string); got != "" {
		t.Fatalf("expected second attempt after sha256 mismatch to start at offset 0 (no Range), got %q", got)
	}
	got, err := os.ReadFile(filepath.Join(out, "model.safetensors"))
	if err != nil || string(got) != payload {
		t.Fatalf("final file content mismatch: err=%v", err)
	}
}

func TestFetchCorrupt416PartDeletesAndRetriesFromZero(t *testing.T) {
	payload := strings.Repeat("K", 1024)
	corruptPart := strings.Repeat("X", 1024)
	var attempt atomic.Int32
	var secondRange atomic.Value
	secondRange.Store("unset")

	srv := newSingleFileHFServer(t, payload, func(w http.ResponseWriter, r *http.Request) {
		if attempt.Add(1) == 1 {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		secondRange.Store(r.Header.Get("Range"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	})
	defer srv.Close()

	out := t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "model.safetensors.part"), []byte(corruptPart), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		MaxRetries:     3,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 1 || attempt.Load() != 2 {
		t.Fatalf("unexpected result=%+v attempts=%d", res, attempt.Load())
	}
	if got := secondRange.Load().(string); got != "" {
		t.Fatalf("expected restart from offset 0 after corrupt 416, got Range=%q", got)
	}
}

func TestFetchNonRetryable4xxFailsFast(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var attempt atomic.Int32
			srv := newSingleFileHFServer(t, "payload", func(w http.ResponseWriter, _ *http.Request) {
				attempt.Add(1)
				w.WriteHeader(code)
			})
			defer srv.Close()

			start := time.Now()
			_, err := Download(context.Background(), Options{
				RepoID:         "org/repo",
				Endpoint:       srv.URL,
				OutDir:         t.TempDir(),
				MaxRetries:     5,
				RetryBaseDelay: 10 * time.Second,
			})
			if err == nil {
				t.Fatalf("expected error for HTTP %d", code)
			}
			if attempt.Load() != 1 {
				t.Fatalf("HTTP %d should not be retried, got %d attempts", code, attempt.Load())
			}
			if time.Since(start) > 2*time.Second {
				t.Fatalf("HTTP %d did not fail fast (took %s)", code, time.Since(start))
			}
		})
	}
}

func TestFetchContextCancellationAbortsImmediately(t *testing.T) {
	var attempt atomic.Int32
	srv := newSingleFileHFServer(t, "payload", func(w http.ResponseWriter, _ *http.Request) {
		attempt.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := Download(ctx, Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         t.TempDir(),
		MaxRetries:     8,
		RetryBaseDelay: 30 * time.Second,
	})
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation error, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancellation waited too long: %s", time.Since(start))
	}
	if attempt.Load() != 1 {
		t.Fatalf("expected 1 attempt before cancel during backoff, got %d", attempt.Load())
	}
}

func TestFetchProgressByteAccountingAcrossRetries(t *testing.T) {
	payload := strings.Repeat("P", 4000)

	t.Run("pre-existing part resumed across multiple truncated attempts", func(t *testing.T) {
		var attempt atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			switch attempt.Add(1) {
			case 1:
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(payload[1000:2000]))
			default:
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte(payload[2000:]))
			}
		}))
		defer srv.Close()

		dir := t.TempDir()
		dst := filepath.Join(dir, "model.safetensors")
		if err := os.WriteFile(dst+".part", []byte(payload[:1000]), 0o644); err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
		f := File{Path: "model.safetensors", Size: int64(len(payload)), SHA256: sha(payload), URL: srv.URL}
		n, err := fetch(context.Background(), srv.Client(), f, dst, "", 4, time.Millisecond, prog)
		if err != nil {
			t.Fatalf("fetch failed: %v", err)
		}
		if n != 4000 {
			t.Fatalf("n = %d, want 4000", n)
		}
		if got := prog.doneBytes.Load(); got != 4000 {
			t.Fatalf("doneBytes = %d, want 4000 (no double-counting resumed bytes)", got)
		}
		if got := prog.transferredBytes.Load(); got != 3000 {
			t.Fatalf("transferredBytes = %d, want 3000", got)
		}
	})

	t.Run("corrupt sha256 reset subtracts discarded bytes", func(t *testing.T) {
		corrupt := strings.Repeat("Q", 4000)
		var attempt atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			if attempt.Add(1) == 1 {
				_, _ = w.Write([]byte(corrupt))
				return
			}
			_, _ = w.Write([]byte(payload))
		}))
		defer srv.Close()

		dst := filepath.Join(t.TempDir(), "model.safetensors")
		var buf bytes.Buffer
		prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
		f := File{Path: "model.safetensors", Size: int64(len(payload)), SHA256: sha(payload), URL: srv.URL}
		if _, err := fetch(context.Background(), srv.Client(), f, dst, "", 3, time.Millisecond, prog); err != nil {
			t.Fatalf("fetch failed: %v", err)
		}
		if got := prog.doneBytes.Load(); got != 4000 {
			t.Fatalf("doneBytes = %d, want 4000 after corrupt reset", got)
		}
	})

	t.Run("server ignores Range and restarts with 200 OK", func(t *testing.T) {
		var attempt atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			if attempt.Add(1) == 1 {
				_, _ = w.Write([]byte(payload[:1500]))
				return
			}
			_, _ = w.Write([]byte(payload))
		}))
		defer srv.Close()

		dst := filepath.Join(t.TempDir(), "model.safetensors")
		var buf bytes.Buffer
		prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
		f := File{Path: "model.safetensors", Size: int64(len(payload)), SHA256: sha(payload), URL: srv.URL}
		if _, err := fetch(context.Background(), srv.Client(), f, dst, "", 3, time.Millisecond, prog); err != nil {
			t.Fatalf("fetch failed: %v", err)
		}
		if got := prog.doneBytes.Load(); got != 4000 {
			t.Fatalf("doneBytes = %d, want 4000 when 200 OK replaces partial file", got)
		}
	})
}

func TestFetchStalledResumeResetsAfterThreshold(t *testing.T) {
	payload := strings.Repeat("S", 2048)
	var attempt atomic.Int32
	var resetRange atomic.Value
	resetRange.Store("unset")

	srv := newSingleFileHFServer(t, payload, func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		if n <= maxStalledResumeRetries {
			// Acknowledge Range but return 0 bytes (stalled resume).
			w.WriteHeader(http.StatusPartialContent)
			return
		}
		resetRange.Store(r.Header.Get("Range"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	})
	defer srv.Close()

	out := t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "model.safetensors.part"), []byte(payload[:512]), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		MaxRetries:     maxStalledResumeRetries + 2,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 1 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if got := resetRange.Load().(string); got != "" {
		t.Fatalf("expected stalled .part to be discarded and retried from 0, got Range=%q", got)
	}
}

func TestRetryBackoffProgressionAndS3Retry(t *testing.T) {
	want := []time.Duration{
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, w := range want {
		if got := retryBackoff(i+1, 0); got != w {
			t.Errorf("retryBackoff(%d, 0) = %s, want %s", i+1, got, w)
		}
	}

	// Verify S3 retries transient 503 and resumes truncated body via Range.
	data := strings.Repeat("M", 2000)
	var s3Attempt atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/my-bucket" && r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>model/weights.safetensors</Key><Size>%d</Size></Contents>
</ListBucketResult>`, len(data))
			return
		}
		switch s3Attempt.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(data[:800]))
		default:
			if r.Header.Get("Range") != "bytes=800-" {
				t.Errorf("S3 resume Range = %q, want bytes=800-", r.Header.Get("Range"))
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(data[800:]))
		}
	}))
	defer srv.Close()

	out := t.TempDir()
	res, err := Download(context.Background(), Options{
		Provider:       ProviderS3,
		Endpoint:       srv.URL,
		Bucket:         "my-bucket",
		Prefix:         "model",
		OutDir:         out,
		HTTPClient:     srv.Client(),
		MaxRetries:     5,
		RetryBaseDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download S3 failed: %v", err)
	}
	if res.Downloaded != 1 || res.Bytes != int64(len(data)) {
		t.Fatalf("unexpected S3 result: %+v", res)
	}
}

func makePatternPayload(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + (i*31+7)%26)
	}
	return string(b)
}

func TestFetchModelScope200OKWithContentRangeResumesCleanly(t *testing.T) {
	// Exact live reproduction of PLAT-012: f.Size=11670, attempt 1 drops at 3311,
	// attempt 2 sends Range: bytes=3311- and receives HTTP 200 OK with Content-Range.
	payload := makePatternPayload(11670)

	for _, tc := range []struct {
		name         string
		contentRange string
	}{
		{name: "exact total", contentRange: "bytes 3311-11669/11670"},
		{name: "wildcard total", contentRange: "bytes 3311-11669/*"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempt atomic.Int32
			var mu sync.Mutex
			var seenRanges []string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := attempt.Add(1)
				mu.Lock()
				seenRanges = append(seenRanges, r.Header.Get("Range"))
				mu.Unlock()

				if n == 1 {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(payload[:3311]))
					return
				}
				w.Header().Set("Accept-Ranges", "bytes")
				w.Header().Set("Content-Range", tc.contentRange)
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)-3311))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(payload[3311:]))
			}))
			defer srv.Close()

			dst := filepath.Join(t.TempDir(), "chat_template.jinja")
			var buf bytes.Buffer
			prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
			f := File{
				Path:   "tokenizer-compat/chat_template.jinja",
				Size:   int64(len(payload)),
				SHA256: sha(payload),
				URL:    srv.URL,
			}

			gotSize, err := fetch(context.Background(), srv.Client(), f, dst, "", 4, time.Millisecond, prog)
			if err != nil {
				t.Fatalf("fetch failed: %v\nlogs:\n%s", err, buf.String())
			}
			if gotSize != int64(len(payload)) {
				t.Fatalf("gotSize = %d, want %d", gotSize, len(payload))
			}
			got, err := os.ReadFile(dst)
			if err != nil || string(got) != payload {
				t.Fatalf("final content mismatch: err=%v len=%d", err, len(got))
			}
			wantRanges := []string{"", "bytes=3311-"}
			if len(seenRanges) != len(wantRanges) || seenRanges[0] != wantRanges[0] || seenRanges[1] != wantRanges[1] {
				t.Fatalf("seenRanges = %v, want %v", seenRanges, wantRanges)
			}
			if gotDone := prog.doneBytes.Load(); gotDone != int64(len(payload)) {
				t.Fatalf("doneBytes = %d, want %d", gotDone, len(payload))
			}
			if gotXfer := prog.transferredBytes.Load(); gotXfer != int64(len(payload)) {
				t.Fatalf("transferredBytes = %d, want %d", gotXfer, len(payload))
			}
		})
	}
}

func TestFetch200OKMismatchedOrMalformedContentRangeRestartsFromZero(t *testing.T) {
	payload := makePatternPayload(11670)

	for _, tc := range []struct {
		name         string
		contentRange string
	}{
		{name: "mismatched start", contentRange: "bytes 100-11669/11670"},
		{name: "mismatched total", contentRange: "bytes 3311-11669/99999"},
		{name: "malformed header", contentRange: "bytes */11670"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempt atomic.Int32
			var mu sync.Mutex
			var seenRanges []string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := attempt.Add(1)
				mu.Lock()
				seenRanges = append(seenRanges, r.Header.Get("Range"))
				mu.Unlock()

				if n == 1 {
					w.Header().Set("Content-Range", tc.contentRange)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(payload[3311:]))
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(payload))
			}))
			defer srv.Close()

			dst := filepath.Join(t.TempDir(), "chat_template.jinja")
			if err := os.WriteFile(dst+".part", []byte(payload[:3311]), 0o644); err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
			f := File{
				Path:   "tokenizer-compat/chat_template.jinja",
				Size:   int64(len(payload)),
				SHA256: sha(payload),
				URL:    srv.URL,
			}

			gotSize, err := fetch(context.Background(), srv.Client(), f, dst, "", 4, time.Millisecond, prog)
			if err != nil {
				t.Fatalf("fetch failed: %v\nlogs:\n%s", err, buf.String())
			}
			if gotSize != int64(len(payload)) {
				t.Fatalf("gotSize = %d, want %d", gotSize, len(payload))
			}
			wantRanges := []string{"bytes=3311-", ""}
			if len(seenRanges) != len(wantRanges) || seenRanges[0] != wantRanges[0] || seenRanges[1] != wantRanges[1] {
				t.Fatalf("seenRanges = %v, want %v (must restart without Range)", seenRanges, wantRanges)
			}
			got, err := os.ReadFile(dst)
			if err != nil || string(got) != payload {
				t.Fatalf("final content mismatch: err=%v len=%d", err, len(got))
			}
			if gotDone := prog.doneBytes.Load(); gotDone != int64(len(payload)) {
				t.Fatalf("doneBytes = %d, want %d", gotDone, len(payload))
			}
		})
	}
}

func TestFetch200OKWithoutContentRangeStopsOscillationAndRecovers(t *testing.T) {
	// Simulates a server that returns 200 OK *without* Content-Range and only the
	// remaining suffix whenever Range is sent (the 3311 <-> 8359 ping-pong pattern),
	// while returning the complete file when no Range header is present.
	payload := makePatternPayload(11670)
	var attempt atomic.Int32
	var mu sync.Mutex
	var seenRanges []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		rg := r.Header.Get("Range")
		mu.Lock()
		seenRanges = append(seenRanges, rg)
		mu.Unlock()

		if n == 1 {
			// Initial attempt drops after 3311 bytes.
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload[:3311]))
			return
		}
		if rg != "" {
			var off int
			_, _ = fmt.Sscanf(rg, "bytes=%d-", &off)
			// Broken 200 OK without Content-Range sending only suffix.
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(payload[off:]))
			return
		}
		// Clean request without Range returns full payload.
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	dst := filepath.Join(t.TempDir(), "chat_template.jinja")
	var buf bytes.Buffer
	prog := newProgressTracker(&buf, time.Hour, "files", 1, int64(len(payload)))
	f := File{
		Path:   "tokenizer-compat/chat_template.jinja",
		Size:   int64(len(payload)),
		SHA256: sha(payload),
		URL:    srv.URL,
	}

	gotSize, err := fetch(context.Background(), srv.Client(), f, dst, "", 6, time.Millisecond, prog)
	if err != nil {
		t.Fatalf("fetch failed instead of breaking oscillation: %v\nranges=%v\nlogs:\n%s", err, seenRanges, buf.String())
	}
	if gotSize != int64(len(payload)) {
		t.Fatalf("gotSize = %d, want %d", gotSize, len(payload))
	}
	// Expect: "" (3311) -> "bytes=3311-" (8359) -> "bytes=8359-" (3311, resets .part) -> "" (full 11670).
	wantRanges := []string{"", "bytes=3311-", "bytes=8359-", ""}
	if len(seenRanges) != len(wantRanges) {
		t.Fatalf("seenRanges = %v, want %v", seenRanges, wantRanges)
	}
	for i := range wantRanges {
		if seenRanges[i] != wantRanges[i] {
			t.Errorf("attempt %d Range = %q, want %q", i+1, seenRanges[i], wantRanges[i])
		}
	}
	got, err := os.ReadFile(dst)
	if err != nil || string(got) != payload {
		t.Fatalf("final content mismatch: err=%v len=%d", err, len(got))
	}
	if gotDone := prog.doneBytes.Load(); gotDone != int64(len(payload)) {
		t.Fatalf("doneBytes = %d, want %d", gotDone, len(payload))
	}
}

func TestParseContentRange(t *testing.T) {
	tests := []struct {
		raw          string
		wantStart    int64
		wantEnd      int64
		wantTotal    int64
		wantHasTotal bool
		wantOK       bool
	}{
		{raw: "bytes 3311-11669/11670", wantStart: 3311, wantEnd: 11669, wantTotal: 11670, wantHasTotal: true, wantOK: true},
		{raw: "bytes 3311-11669/*", wantStart: 3311, wantEnd: 11669, wantHasTotal: false, wantOK: true},
		{raw: "Bytes 0-0/1", wantStart: 0, wantEnd: 0, wantTotal: 1, wantHasTotal: true, wantOK: true},
		{raw: "bytes */11670", wantOK: false},
		{raw: "bytes 10-5/100", wantOK: false},
		{raw: "bytes 0-100/100", wantOK: false},
		{raw: "bytes -1-10/100", wantOK: false},
		{raw: "items 0-5/10", wantOK: false},
		{raw: "", wantOK: false},
	}
	for _, tc := range tests {
		s, e, tot, ht, ok := parseContentRange(tc.raw)
		if ok != tc.wantOK || s != tc.wantStart || e != tc.wantEnd || tot != tc.wantTotal || ht != tc.wantHasTotal {
			t.Errorf("parseContentRange(%q) = (%d,%d,%d,%v,%v), want (%d,%d,%d,%v,%v)",
				tc.raw, s, e, tot, ht, ok, tc.wantStart, tc.wantEnd, tc.wantTotal, tc.wantHasTotal, tc.wantOK)
		}
	}
}
