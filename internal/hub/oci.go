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
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	// maxOCIExtractBytes bounds total decompressed bytes per tar layer to prevent gzip bombs.
	maxOCIExtractBytes int64 = 2 << 40 // 2 TiB
)

type ociManifest struct {
	SchemaVersion int        `json:"schemaVersion"`
	MediaType     string     `json:"mediaType"`
	Layers        []ociLayer `json:"layers"`
}

type ociLayer struct {
	MediaType   string            `json:"mediaType"`
	Digest      string            `json:"digest"`
	Size        int64             `json:"size"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

func downloadOCI(ctx context.Context, hc *http.Client, opts Options) (*Result, error) {
	if opts.RepoID == "" {
		return nil, errors.New("OCI reference (repoID) is required, e.g. registry.example.com/org/model:v1")
	}
	registry, repo, ref, err := parseOCIRef(opts.RepoID, opts.Revision)
	if err != nil {
		return nil, err
	}
	scheme := schemeHTTPS
	if opts.Endpoint != "" {
		u, err := validateBaseURL(opts.Endpoint)
		if err != nil {
			return nil, err
		}
		parsed, _ := url.Parse(u)
		scheme = parsed.Scheme
		registry = parsed.Host
	}
	baseURL := fmt.Sprintf("%s://%s", scheme, registry)

	manifestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", baseURL, repo, ref)
	manifest, authHeader, digest, err := fetchOCIManifest(ctx, hc, manifestURL, opts)
	if err != nil {
		return nil, err
	}
	if len(manifest.Layers) == 0 {
		return nil, fmt.Errorf("OCI artifact %s has no layers", opts.RepoID)
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return nil, err
	}
	realOut, err := filepath.EvalSymlinks(opts.OutDir)
	if err != nil {
		return nil, err
	}

	rev := digest
	if rev == "" {
		rev = ref
	}
	prog := newProgressTracker(opts.ProgressWriter, opts.ProgressInterval, "layers", len(manifest.Layers), sumLayerSizes(manifest.Layers))
	prog.Start(opts.RepoID, rev, opts.Concurrency)

	var totalBytes, fileCount atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(opts.Concurrency)
	prog.StartTicker(gctx)
	defer prog.Stop()
	for _, layer := range manifest.Layers {
		g.Go(func() error {
			blobURL := fmt.Sprintf("%s/v2/%s/blobs/%s", baseURL, repo, layer.Digest)
			n, files, err := fetchOCILayer(gctx, hc, blobURL, authHeader, layer, realOut, opts, prog)
			if err != nil {
				return fmt.Errorf("layer %s: %w", layer.Digest, err)
			}
			totalBytes.Add(n)
			fileCount.Add(int64(files))
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return &Result{
		Revision:   rev,
		Files:      int(fileCount.Load()),
		Bytes:      totalBytes.Load(),
		Downloaded: int(fileCount.Load()),
	}, nil
}

func parseOCIRef(raw, overrideRef string) (registry, repo, ref string, err error) {
	raw = strings.TrimPrefix(raw, "oci://")
	slash := strings.IndexByte(raw, '/')
	if slash <= 0 || slash == len(raw)-1 {
		return "", "", "", fmt.Errorf("invalid OCI reference %q: expected <registry>/<repo>[:<tag>]", raw)
	}
	registry = raw[:slash]
	rest := raw[slash+1:]
	if at := strings.IndexByte(rest, '@'); at > 0 {
		repo = rest[:at]
		ref = rest[at+1:]
	} else if colon := strings.LastIndexByte(rest, ':'); colon > 0 {
		repo = rest[:colon]
		ref = rest[colon+1:]
	} else {
		repo = rest
		ref = "latest"
	}
	if overrideRef != "" {
		ref = overrideRef
	}
	if repo == "" || ref == "" {
		return "", "", "", fmt.Errorf("invalid OCI reference %q", raw)
	}
	return registry, repo, ref, nil
}

func fetchOCIManifest(ctx context.Context, hc *http.Client, manifestURL string, opts Options) (*ociManifest, string, string, error) {
	accept := strings.Join([]string{
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.oci.artifact.manifest.v1+json",
	}, ", ")

	doReq := func(auth string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", accept)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		} else if opts.Token != "" {
			req.Header.Set("Authorization", "Bearer "+opts.Token)
		} else if opts.Username != "" {
			req.SetBasicAuth(opts.Username, opts.Password)
		}
		return hc.Do(req)
	}

	resp, err := doReq("")
	if err != nil {
		return nil, "", "", err
	}
	authHeader := ""
	if resp.StatusCode == http.StatusUnauthorized {
		challenge := resp.Header.Get("Www-Authenticate")
		_ = resp.Body.Close()
		token, err := exchangeOCIBearerToken(ctx, hc, manifestURL, challenge, opts)
		if err != nil {
			return nil, "", "", fmt.Errorf("OCI auth failed: %w", err)
		}
		authHeader = "Bearer " + token
		resp, err = doReq(authHeader)
		if err != nil {
			return nil, "", "", err
		}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, "", "", err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", "", fmt.Errorf("fetch OCI manifest: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var m ociManifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, "", "", fmt.Errorf("decode OCI manifest: %w", err)
	}
	return &m, authHeader, resp.Header.Get("Docker-Content-Digest"), nil
}

func exchangeOCIBearerToken(ctx context.Context, hc *http.Client, origURL, challenge string, opts Options) (string, error) {
	if !strings.HasPrefix(strings.ToLower(challenge), "bearer ") {
		return "", fmt.Errorf("unsupported Www-Authenticate challenge %q", challenge)
	}
	params := parseAuthParams(challenge[len("bearer "):])
	realm := params["realm"]
	if realm == "" {
		return "", errors.New("missing realm in bearer challenge")
	}
	u, err := url.Parse(realm)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != schemeHTTPS) {
		return "", fmt.Errorf("invalid bearer realm %q", realm)
	}
	// S4: Prevent credential downgrade from HTTPS registry to HTTP token endpoint.
	if orig, oerr := url.Parse(origURL); oerr == nil && orig.Scheme == schemeHTTPS && u.Scheme != schemeHTTPS {
		return "", fmt.Errorf("refusing bearer token downgrade from https to %s", u.Scheme)
	}
	q := u.Query()
	if s := params["service"]; s != "" {
		q.Set("service", s)
	}
	if sc := params["scope"]; sc != "" {
		q.Set("scope", sc)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	if opts.Username != "" {
		req.SetBasicAuth(opts.Username, opts.Password)
	} else if opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+opts.Token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("token endpoint HTTP %d", resp.StatusCode)
	}
	var tok struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", err
	}
	if tok.Token != "" {
		return tok.Token, nil
	}
	if tok.AccessToken != "" {
		return tok.AccessToken, nil
	}
	return "", errors.New("empty token in OCI auth response")
}

func parseAuthParams(s string) map[string]string {
	out := map[string]string{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		out[strings.ToLower(strings.TrimSpace(k))] = strings.Trim(strings.TrimSpace(v), `"`)
	}
	return out
}

func fetchOCILayer(ctx context.Context, hc *http.Client, blobURL, authHeader string, layer ociLayer, realOut string, opts Options, prog *progressTracker) (int64, int, error) {
	layerStart := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, blobURL, nil)
	if err != nil {
		return 0, 0, err
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	} else if opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+opts.Token)
	} else if opts.Username != "" {
		req.SetBasicAuth(opts.Username, opts.Password)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	var transferred int64
	h := sha256.New()
	reader := io.TeeReader(prog.wrapReader(resp.Body, &transferred), h)

	var totalBytes int64
	var files int
	var written []string
	cleanupWritten := func() {
		for _, p := range written {
			_ = os.Remove(p)
		}
	}
	title := layer.Annotations["org.opencontainers.image.title"]
	isTar := strings.Contains(layer.MediaType, "tar")

	switch {
	case isTar:
		var tr *tar.Reader
		if strings.HasSuffix(layer.MediaType, "+gzip") || strings.HasSuffix(layer.MediaType, ".gzip") {
			gz, err := gzip.NewReader(reader)
			if err != nil {
				return 0, 0, fmt.Errorf("gzip reader: %w", err)
			}
			defer func() { _ = gz.Close() }()
			tr = tar.NewReader(io.LimitReader(gz, maxOCIExtractBytes))
		} else {
			tr = tar.NewReader(io.LimitReader(reader, maxOCIExtractBytes))
		}
		n, c, paths, err := extractTar(tr, realOut)
		written = paths
		if err != nil {
			cleanupWritten()
			return 0, 0, err
		}
		// Drain remaining padding bytes for accurate digest.
		_, _ = io.Copy(io.Discard, reader)
		totalBytes, files = n, c
	default:
		if title == "" {
			title = strings.TrimPrefix(layer.Digest, "sha256:")
		}
		dst, err := safeJoin(realOut, title)
		if err != nil {
			return 0, 0, err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return 0, 0, err
		}
		if err := ensureNoSymlinks(realOut, dst); err != nil {
			return 0, 0, err
		}
		f, err := os.Create(dst)
		if err != nil {
			return 0, 0, err
		}
		written = append(written, dst)
		n, cerr := io.Copy(f, reader)
		if err := f.Close(); err != nil && cerr == nil {
			cerr = err
		}
		if cerr != nil {
			cleanupWritten()
			return 0, 0, cerr
		}
		totalBytes, files = n, 1
	}

	if strings.HasPrefix(layer.Digest, "sha256:") {
		got := "sha256:" + hex.EncodeToString(h.Sum(nil))
		if got != layer.Digest {
			cleanupWritten()
			return 0, 0, fmt.Errorf("layer digest mismatch: got %s, want %s", got, layer.Digest)
		}
	}
	label := title
	if label == "" {
		label = layer.Digest
		if len(label) > 19 {
			label = label[:19]
		}
	}
	prog.FileCompleted(label, transferred, 0, transferred, time.Since(layerStart))
	return totalBytes, files, nil
}

func extractTar(tr *tar.Reader, realOut string) (int64, int, []string, error) {
	var totalBytes int64
	var files int
	var written []string
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, 0, written, err
		}
		clean := strings.TrimPrefix(filepath.ToSlash(hdr.Name), "./")
		if clean == "" || clean == "." {
			continue
		}
		dst, err := safeJoin(realOut, clean)
		if err != nil {
			return 0, 0, written, err
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return 0, 0, written, err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return 0, 0, written, err
			}
			if err := ensureNoSymlinks(realOut, dst); err != nil {
				return 0, 0, written, err
			}
			f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return 0, 0, written, err
			}
			written = append(written, dst)
			remaining := maxOCIExtractBytes - totalBytes
			if remaining <= 0 {
				_ = f.Close()
				return 0, 0, written, fmt.Errorf("OCI tar layer exceeds max extract size of %d bytes", maxOCIExtractBytes)
			}
			n, cerr := io.Copy(f, io.LimitReader(tr, remaining))
			if err := f.Close(); err != nil && cerr == nil {
				cerr = err
			}
			if cerr != nil {
				return 0, 0, written, cerr
			}
			totalBytes += n
			files++
		case tar.TypeSymlink, tar.TypeLink:
			return 0, 0, written, fmt.Errorf("tar entry %q: symlinks and hardlinks are forbidden in OCI model layers", hdr.Name)
		}
	}
	return totalBytes, files, written, nil
}
