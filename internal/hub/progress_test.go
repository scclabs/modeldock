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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type notifyWriter struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	onLine   func(string)
	notified bool
}

func (w *notifyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	if w.onLine != nil && !w.notified && strings.Contains(w.buf.String(), "progress:") {
		w.notified = true
		w.onLine(w.buf.String())
	}
	return n, err
}

func (w *notifyWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestDownloadEmitsBannerPerFileAndSkippedLogs(t *testing.T) {
	files := map[string]string{
		"config.json":                      `{"architectures":["Qwen4MoeForConditionalGeneration"]}`,
		"model-00001-of-00002.safetensors": strings.Repeat("a", 4096),
		"model-00002-of-00002.safetensors": strings.Repeat("b", 4096),
	}
	var gets atomic.Int32
	srv := fakeHF(t, files, nil, &gets)
	defer srv.Close()

	out := t.TempDir()
	// Leave a partial file to exercise resume progress reporting too.
	if err := os.WriteFile(filepath.Join(out, "model-00001-of-00002.safetensors.part"), []byte(strings.Repeat("a", 1024)), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	res, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		Concurrency:    2,
		ProgressWriter: &buf,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
	// Reading buf directly after Download returns must be race-free (ticker stopped).
	logOut := buf.String()
	for _, want := range []string{
		"downloading org/repo@abc123: 3 files,",
		"(concurrency=2)",
		"completed [",
		"config.json",
		"model-00001-of-00002.safetensors",
		"resumed 1.0KiB",
		"model-00002-of-00002.safetensors",
	} {
		if !strings.Contains(logOut, want) {
			t.Errorf("progress log missing %q:\n%s", want, logOut)
		}
	}

	// Second run should emit skipped lines for all files.
	buf.Reset()
	res2, err := Download(context.Background(), Options{
		RepoID:         "org/repo",
		Endpoint:       srv.URL,
		OutDir:         out,
		Concurrency:    2,
		ProgressWriter: &buf,
	})
	if err != nil {
		t.Fatalf("second Download failed: %v", err)
	}
	if res2.Skipped != 3 {
		t.Fatalf("expected 3 skipped, got %+v", res2)
	}
	logOut2 := buf.String()
	if strings.Count(logOut2, "skipped [") != 3 {
		t.Errorf("expected 3 skipped lines, got:\n%s", logOut2)
	}
}

func TestDownloadEmitsPeriodicProgressDuringLongTransfer(t *testing.T) {
	chunk1 := strings.Repeat("X", 2048)
	chunk2 := strings.Repeat("Y", 2048)
	full := chunk1 + chunk2

	progressSeen := make(chan struct{})
	nw := &notifyWriter{
		onLine: func(_ string) {
			close(progressSeen)
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/models/org/repo/revision/main", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"sha":"deadbeef"}`)
	})
	mux.HandleFunc("/api/models/org/repo/tree/deadbeef", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{
				"type": "file",
				"path": "model.safetensors",
				"size": len(full),
				"lfs":  map[string]any{"oid": sha(full), "size": len(full)},
			},
		})
	})
	mux.HandleFunc("/org/repo/resolve/deadbeef/model.safetensors", func(w http.ResponseWriter, _ *http.Request) {
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, chunk1)
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-progressSeen:
		case <-time.After(2 * time.Second):
		}
		_, _ = fmt.Fprint(w, chunk2)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	res, err := Download(context.Background(), Options{
		RepoID:           "org/repo",
		Endpoint:         srv.URL,
		OutDir:           t.TempDir(),
		Concurrency:      1,
		ProgressWriter:   nw,
		ProgressInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Bytes != int64(len(full)) {
		t.Fatalf("downloaded %d bytes, want %d", res.Bytes, len(full))
	}

	out := nw.String()
	for _, want := range []string{
		"downloading org/repo@deadbeef: 1 files, 4.0KiB (concurrency=1)",
		"progress:",
		"/4.0KiB (",
		"files done,",
		"/s",
		"completed [1/1] model.safetensors",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("periodic progress log missing %q:\n%s", want, out)
		}
	}
}

func TestDownloadProgressConcurrentThreadSafety(t *testing.T) {
	files := make(map[string]string, 12)
	for i := range 12 {
		name := fmt.Sprintf("shard-%02d.safetensors", i)
		files[name] = strings.Repeat(fmt.Sprintf("%02d", i), 2048)
	}
	var gets atomic.Int32
	srv := fakeHF(t, files, nil, &gets)
	defer srv.Close()

	var buf bytes.Buffer
	res, err := Download(context.Background(), Options{
		RepoID:           "org/repo",
		Endpoint:         srv.URL,
		OutDir:           t.TempDir(),
		Concurrency:      6,
		ProgressWriter:   &buf,
		ProgressInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if res.Downloaded != 12 {
		t.Fatalf("expected 12 downloaded files, got %+v", res)
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) < 13 {
		t.Fatalf("expected at least 13 log lines (1 banner + 12 completions), got %d:\n%s", len(lines), buf.String())
	}
	completedLines := 0
	for _, line := range lines {
		// Each line must start with an RFC3339 UTC timestamp, proving no torn/interleaved writes.
		fields := strings.SplitN(line, " ", 2)
		if len(fields) != 2 {
			t.Fatalf("malformed progress line %q", line)
		}
		if _, err := time.Parse(time.RFC3339, fields[0]); err != nil {
			t.Fatalf("line %q does not start with RFC3339 timestamp: %v", line, err)
		}
		if strings.HasPrefix(fields[1], "completed [") {
			completedLines++
		}
	}
	if completedLines != 12 {
		t.Fatalf("expected 12 completed lines, got %d:\n%s", completedLines, buf.String())
	}
}

func TestProgressTrackerUnknownTotalSizeAndFormatting(t *testing.T) {
	var buf bytes.Buffer
	p := newProgressTracker(&buf, time.Hour, "files", 2, 0)
	p.Start("org/repo", "", 4)
	p.addTransferred(2048)
	p.logProgress(1024 * 1024)
	p.FileCompleted("weights.bin", 2048, 0, 2048, 2*time.Second)

	out := buf.String()
	for _, want := range []string{
		"downloading org/repo: 2 files (concurrency=4)",
		"progress: 2.0KiB downloaded, 0/2 files done, 1.0MiB/s",
		"completed [1/2] weights.bin (2.0KiB in 2s, 1.0KiB/s)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log missing %q:\n%s", want, out)
		}
	}

	if got := formatBytes(-5); got != "0B" {
		t.Errorf("formatBytes(-5) = %q, want 0B", got)
	}
	if got := formatRate(0); got != "0B/s" {
		t.Errorf("formatRate(0) = %q, want 0B/s", got)
	}
}
