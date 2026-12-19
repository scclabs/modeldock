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
	"archive/tar"
	"bytes"
	"compress/gzip"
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
	"testing"
)

func TestDownloadS3(t *testing.T) {
	files := map[string]string{
		"models/qwen/config.json": `{"model_type":"qwen2"}`,
		"models/qwen/weights.bin": "weight-data-123456",
	}
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if r.URL.Path == "/my-bucket" && r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>models/qwen/config.json</Key><Size>%d</Size></Contents>
  <Contents><Key>models/qwen/weights.bin</Key><Size>%d</Size></Contents>
</ListBucketResult>`, len(files["models/qwen/config.json"]), len(files["models/qwen/weights.bin"]))
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/my-bucket/")
		if data, ok := files[key]; ok {
			_, _ = w.Write([]byte(data))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	var progressBuf bytes.Buffer
	outDir := t.TempDir()
	res, err := Download(context.Background(), Options{
		Provider:        ProviderS3,
		Endpoint:        srv.URL,
		Bucket:          "my-bucket",
		Prefix:          "models/qwen",
		Region:          "us-east-1",
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
		OutDir:          outDir,
		HTTPClient:      srv.Client(),
		ProgressWriter:  &progressBuf,
	})
	if err != nil {
		t.Fatalf("Download S3 failed: %v", err)
	}
	if res.Downloaded != 2 || res.Files != 2 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if !strings.Contains(progressBuf.String(), "downloading s3://my-bucket/models/qwen: 2 files") ||
		strings.Count(progressBuf.String(), "completed [") != 2 {
		t.Fatalf("unexpected S3 progress log:\n%s", progressBuf.String())
	}
	if !strings.HasPrefix(gotAuth, "AWS4-HMAC-SHA256 ") {
		t.Fatalf("expected SigV4 Authorization header, got %q", gotAuth)
	}
	got, err := os.ReadFile(filepath.Join(outDir, "config.json"))
	if err != nil || string(got) != `{"model_type":"qwen2"}` {
		t.Fatalf("unexpected config.json: %q err=%v", string(got), err)
	}
	// Second run should skip already downloaded files.
	res2, err := Download(context.Background(), Options{
		Provider:   ProviderS3,
		Endpoint:   srv.URL,
		Bucket:     "my-bucket",
		Prefix:     "models/qwen",
		OutDir:     outDir,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("second Download S3 failed: %v", err)
	}
	if res2.Skipped != 2 || res2.Downloaded != 0 {
		t.Fatalf("expected 2 skipped, got %+v", res2)
	}
}

func TestDownloadOCI(t *testing.T) {
	// Build a tar.gz layer containing config.json and a raw layer containing readme.txt.
	var tarBuf bytes.Buffer
	gz := gzip.NewWriter(&tarBuf)
	tw := tar.NewWriter(gz)
	cfgData := []byte(`{"architectures":["Qwen3ForCausalLM"]}`)
	_ = tw.WriteHeader(&tar.Header{Name: "config.json", Mode: 0o644, Size: int64(len(cfgData))})
	_, _ = tw.Write(cfgData)
	_ = tw.Close()
	_ = gz.Close()

	tarBytes := tarBuf.Bytes()
	tarSum := sha256.Sum256(tarBytes)
	tarDigest := "sha256:" + hex.EncodeToString(tarSum[:])

	rawBytes := []byte("hello-model")
	rawSum := sha256.Sum256(rawBytes)
	rawDigest := "sha256:" + hex.EncodeToString(rawSum[:])

	manifest := ociManifest{
		SchemaVersion: 2,
		MediaType:     "application/vnd.oci.image.manifest.v1+json",
		Layers: []ociLayer{
			{
				MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
				Digest:    tarDigest,
				Size:      int64(len(tarBytes)),
			},
			{
				MediaType:   "application/octet-stream",
				Digest:      rawDigest,
				Size:        int64(len(rawBytes)),
				Annotations: map[string]string{"org.opencontainers.image.title": "notes.txt"},
			},
		},
	}
	manifestBytes, _ := json.Marshal(manifest)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/org/qwen/manifests/v1":
			w.Header().Set("Docker-Content-Digest", "sha256:manifest123")
			_, _ = w.Write(manifestBytes)
		case "/v2/org/qwen/blobs/" + tarDigest:
			_, _ = w.Write(tarBytes)
		case "/v2/org/qwen/blobs/" + rawDigest:
			_, _ = w.Write(rawBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var ociProgress bytes.Buffer
	outDir := t.TempDir()
	res, err := Download(context.Background(), Options{
		Provider:       ProviderOCI,
		Endpoint:       srv.URL,
		RepoID:         "registry.local/org/qwen:v1",
		OutDir:         outDir,
		HTTPClient:     srv.Client(),
		ProgressWriter: &ociProgress,
	})
	if err != nil {
		t.Fatalf("Download OCI failed: %v", err)
	}
	if res.Files != 2 || res.Revision != "sha256:manifest123" {
		t.Fatalf("unexpected OCI result: %+v", res)
	}
	if !strings.Contains(ociProgress.String(), "downloading registry.local/org/qwen:v1@sha256:manifest123: 2 layers") ||
		strings.Count(ociProgress.String(), "completed [") != 2 {
		t.Fatalf("unexpected OCI progress log:\n%s", ociProgress.String())
	}
	gotCfg, err := os.ReadFile(filepath.Join(outDir, "config.json"))
	if err != nil || string(gotCfg) != string(cfgData) {
		t.Fatalf("unexpected config.json: %q err=%v", string(gotCfg), err)
	}
	gotRaw, err := os.ReadFile(filepath.Join(outDir, "notes.txt"))
	if err != nil || string(gotRaw) != "hello-model" {
		t.Fatalf("unexpected notes.txt: %q err=%v", string(gotRaw), err)
	}
}
