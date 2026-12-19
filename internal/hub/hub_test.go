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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// fakeHF serves a minimal HuggingFace API with Range support.
// served overrides the bytes returned for a path, to simulate corruption.
func fakeHF(t *testing.T, files, served map[string]string, gets *atomic.Int32) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/models/org/repo/revision/main", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"sha":"abc123"}`)
	})
	mux.HandleFunc("/api/models/org/repo/tree/abc123", func(w http.ResponseWriter, _ *http.Request) {
		items := make([]map[string]any, 0, len(files)+1)
		for p, c := range files {
			it := map[string]any{"type": "file", "path": p, "size": len(c)}
			if strings.HasSuffix(p, ".safetensors") {
				it["lfs"] = map[string]any{"oid": sha(c), "size": len(c)}
			}
			items = append(items, it)
		}
		items = append(items, map[string]any{"type": "directory", "path": "sub"})
		_ = json.NewEncoder(w).Encode(items)
	})
	mux.HandleFunc("/org/repo/resolve/abc123/", func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		p := strings.TrimPrefix(r.URL.Path, "/org/repo/resolve/abc123/")
		c, ok := files[p]
		if o, overridden := served[p]; overridden {
			c = o
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		var off int
		if rg := r.Header.Get("Range"); rg != "" {
			_, _ = fmt.Sscanf(rg, "bytes=%d-", &off)
			w.WriteHeader(http.StatusPartialContent)
		}
		_, _ = fmt.Fprint(w, c[off:])
	})
	return httptest.NewServer(mux)
}

func TestDownloadResumesAndSkips(t *testing.T) {
	files := map[string]string{
		"config.json":                          `{"architectures":["X"]}`,
		"model-00001-of-00002.safetensors":     "first-shard-bytes",
		"sub/model-00002-of-00002.safetensors": "second-shard",
		"optimizer.pt":                         "state",
		".gitattributes":                       "*",
	}
	var gets atomic.Int32
	srv := fakeHF(t, files, nil, &gets)
	defer srv.Close()

	out := t.TempDir()
	// A partial download left behind by an interrupted run.
	if err := os.WriteFile(filepath.Join(out, "model-00001-of-00002.safetensors.part"), []byte("first-"), 0o644); err != nil {
		t.Fatal(err)
	}
	opts := Options{RepoID: "org/repo", Endpoint: srv.URL, OutDir: out}
	res, err := Download(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if res.Revision != "abc123" || res.Files != 3 || res.Downloaded != 3 {
		t.Fatalf("unexpected result %+v", res)
	}
	for p, want := range files {
		got, err := os.ReadFile(filepath.Join(out, p))
		switch p {
		case "optimizer.pt", ".gitattributes":
			if err == nil {
				t.Errorf("%s should be skipped by default", p)
			}
		default:
			if err != nil || string(got) != want {
				t.Errorf("%s = %q, %v", p, got, err)
			}
		}
	}

	gets.Store(0)
	res, err = Download(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped != 3 || gets.Load() != 0 {
		t.Fatalf("second run should skip everything: %+v, %d gets", res, gets.Load())
	}
}

func TestDownloadRejectsCorruptShard(t *testing.T) {
	files := map[string]string{"model.safetensors": "good"}
	var gets atomic.Int32
	// Serve different bytes than the advertised LFS oid.
	srv := fakeHF(t, files, map[string]string{"model.safetensors": "evil"}, &gets)
	defer srv.Close()

	out := t.TempDir()
	if _, err := Download(context.Background(), Options{
		RepoID: "org/repo", Endpoint: srv.URL, OutDir: out, MaxRetries: 2, RetryBaseDelay: time.Millisecond,
	}); err == nil {
		t.Fatal("expected a checksum error")
	}
	if _, err := os.Stat(filepath.Join(out, "model.safetensors")); !os.IsNotExist(err) {
		t.Fatal("corrupt file must not be kept")
	}
	if _, err := os.Stat(filepath.Join(out, "model.safetensors.part")); !os.IsNotExist(err) {
		t.Fatal("corrupt .part file must be removed")
	}
}

func TestSafeJoin(t *testing.T) {
	for _, bad := range []string{"../x", "a/../../x", "/etc/passwd", "a\\b", "", "./a"} {
		if _, err := safeJoin("/root", bad); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
	if p, err := safeJoin("/root", "a/b.json"); err != nil || p != filepath.Join("/root", "a", "b.json") {
		t.Fatalf("got %q %v", p, err)
	}
}

func TestSelect(t *testing.T) {
	files := []File{{Path: "a.safetensors"}, {Path: "b.bin"}, {Path: "wandb/run.log"}, {Path: "README.md"}}
	got := Select(files, Options{Include: []string{"*.safetensors", "*.md"}, Exclude: []string{"README.md"}})
	if len(got) != 1 || got[0].Path != "a.safetensors" {
		t.Fatalf("got %+v", got)
	}
}

func TestDownloadStripsTokenOnCrossHostRedirect(t *testing.T) {
	var cdnAuth atomic.Value
	cdnAuth.Store("")
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cdnAuth.Store(r.Header.Get("Authorization"))
		_, _ = fmt.Fprint(w, `{"ok":true}`)
	}))
	defer cdn.Close()

	var hubAuth atomic.Value
	hubAuth.Store("")
	mux := http.NewServeMux()
	mux.HandleFunc("/api/models/org/repo/revision/main", func(w http.ResponseWriter, r *http.Request) {
		hubAuth.Store(r.Header.Get("Authorization"))
		_, _ = fmt.Fprint(w, `{"sha":"abc123"}`)
	})
	mux.HandleFunc("/api/models/org/repo/tree/abc123", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"type": "file", "path": "config.json", "size": 11},
		})
	})
	mux.HandleFunc("/org/repo/resolve/abc123/config.json", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, cdn.URL+"/presigned/config.json", http.StatusFound)
	})
	hubSrv := httptest.NewServer(mux)
	defer hubSrv.Close()

	out := t.TempDir()
	_, err := Download(context.Background(), Options{
		RepoID: "org/repo", Endpoint: hubSrv.URL, Token: "hf_secret_token", OutDir: out,
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if hubAuth.Load() != "Bearer hf_secret_token" {
		t.Fatalf("expected hub to receive bearer token, got %q", hubAuth.Load())
	}
	if got := cdnAuth.Load().(string); got != "" {
		t.Fatalf("bearer token leaked on cross-host redirect: %q", got)
	}
}

func TestDownloadSecurityValidations(t *testing.T) {
	for _, badRepo := range []string{"", "../evil", "org/../repo", "org/repo?admin=1", "/org/repo", "org/repo#frag"} {
		if _, err := Download(context.Background(), Options{RepoID: badRepo, OutDir: t.TempDir()}); err == nil {
			t.Errorf("RepoID %q should be rejected", badRepo)
		}
	}
	if _, err := Download(context.Background(), Options{
		RepoID: "org/repo", Endpoint: "file:///etc/passwd", OutDir: t.TempDir(),
	}); err == nil {
		t.Fatal("non-http endpoint scheme should be rejected")
	}

	// Symlink inside OutDir must be refused.
	files := map[string]string{"config.json": `{"a":1}`}
	var gets atomic.Int32
	srv := fakeHF(t, files, nil, &gets)
	defer srv.Close()

	out := t.TempDir()
	outside := filepath.Join(t.TempDir(), "pwned")
	if err := os.Symlink(outside, filepath.Join(out, "config.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := Download(context.Background(), Options{RepoID: "org/repo", Endpoint: srv.URL, OutDir: out}); err == nil {
		t.Fatal("symlink target inside OutDir must be refused")
	}

	// Oversized response past advertised f.Size must fail.
	srvOver := fakeHF(t, map[string]string{"config.json": "1234"}, map[string]string{"config.json": strings.Repeat("A", 1024)}, &gets)
	defer srvOver.Close()
	if _, err := Download(context.Background(), Options{
		RepoID: "org/repo", Endpoint: srvOver.URL, OutDir: t.TempDir(), MaxRetries: 2, RetryBaseDelay: time.Millisecond,
	}); err == nil {
		t.Fatal("oversized server response must fail size check")
	}
}
