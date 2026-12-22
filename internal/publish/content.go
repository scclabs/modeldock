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

package publish

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"

	"golang.org/x/sync/errgroup"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

var hashBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 1024*1024)
		return &b
	},
}

// FileDigest is the content hash of one regular file in a version directory.
type FileDigest struct {
	Path   string // slash separated, relative to the version directory
	Size   int64
	SHA256 string // lowercase hex
}

// Manifest describes the content of a version directory.
type Manifest struct {
	Files []FileDigest
	// Digest is sha256 over "<sha256>  <size>  <path>\n" lines sorted by path,
	// so it only depends on file content and layout.
	Digest string
	Bytes  int64
}

// Hash computes the manifest of dir, hashing up to concurrency files at once.
func Hash(dir string, concurrency int) (*Manifest, error) {
	if concurrency <= 0 {
		concurrency = 4
	}
	var files []FileDigest
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			// Symlinks inside the version are vetted by modelmeta; they are
			// not part of the content digest.
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		files = append(files, FileDigest{Path: filepath.ToSlash(rel), Size: info.Size()})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(files, func(a, b FileDigest) int {
		switch {
		case a.Path < b.Path:
			return -1
		case a.Path > b.Path:
			return 1
		}
		return 0
	})

	var g errgroup.Group
	g.SetLimit(concurrency)
	for i := range files {
		g.Go(func() error {
			sum, err := fileSHA256(filepath.Join(dir, filepath.FromSlash(files[i].Path)))
			files[i].SHA256 = sum
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	m := &Manifest{Files: files}
	h := sha256.New()
	for _, f := range files {
		_, _ = fmt.Fprintf(h, "%s  %d  %s\n", f.SHA256, f.Size, f.Path)
		m.Bytes += f.Size
	}
	m.Digest = "sha256:" + hex.EncodeToString(h.Sum(nil))
	return m, nil
}

func fileSHA256(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	bufPtr := hashBufPool.Get().(*[]byte)
	_, err = io.CopyBuffer(h, f, *bufPtr)
	hashBufPool.Put(bufPtr)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// DedupResult reports what Dedup did.
type DedupResult struct {
	Linked      int   // files now sharing an existing blob
	New         int   // files that became the first copy of a blob
	SavedBytes  int64 // bytes no longer stored twice
	Unsupported bool  // the backend refused hard links; remaining files were left as plain copies
}

// Dedup hard links every weight file of dir into blobs/sha256/<hex>. A file
// whose blob already exists is replaced by a link to the blob; otherwise
// the file itself becomes the blob. Blobs are chmod 0444. When a link fails
// with EXDEV/EPERM/ENOTSUP, Dedup stops, sets Unsupported and leaves the
// remaining files as plain copies, so the directory stays publishable.
func (l Layout) Dedup(dir string, m *Manifest) (*DedupResult, error) {
	res := &DedupResult{}
	blobDir := filepath.Join(l.Root, "blobs", "sha256")
	if err := os.MkdirAll(blobDir, 0o755); err != nil {
		return nil, err
	}
	for _, f := range m.Files {
		if !modelmeta.IsWeightFile(f.Path) {
			continue
		}
		src := filepath.Join(dir, filepath.FromSlash(f.Path))
		blob := filepath.Join(blobDir, f.SHA256)
		bi, err := os.Stat(blob)
		if errors.Is(err, os.ErrNotExist) {
			if linkErr := os.Link(src, blob); linkErr == nil {
				if err := os.Chmod(blob, 0o444); err != nil {
					return nil, err
				}
				res.New++
				continue
			} else if linkUnsupported(linkErr) {
				res.Unsupported = true
				return res, nil
			} else if !errors.Is(linkErr, os.ErrExist) {
				return nil, linkErr
			}
			// Another concurrent publisher created the blob first; re-stat and share it.
			bi, err = os.Stat(blob)
		}
		if err != nil {
			return nil, err
		}
		if bi.Size() != f.Size {
			return nil, fmt.Errorf("blob %s has size %d but %s has %d", blob, bi.Size(), f.Path, f.Size)
		}
		si, err := os.Stat(src)
		if err != nil {
			return nil, err
		}
		if os.SameFile(si, bi) {
			continue
		}
		tmp := src + ".modeldock-link"
		_ = os.Remove(tmp)
		if err := os.Link(blob, tmp); err != nil {
			if linkUnsupported(err) {
				res.Unsupported = true
				return res, nil
			}
			return nil, err
		}
		if err := os.Rename(tmp, src); err != nil {
			_ = os.Remove(tmp)
			return nil, err
		}
		res.Linked++
		res.SavedBytes += f.Size
	}
	return res, nil
}

func linkUnsupported(err error) bool {
	return errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EMLINK)
}

// VersionMetadata is what modeldock-publish records on a ClusterModel version.
type VersionMetadata struct {
	Digest              string
	Bytes               int64
	FileCount           int64
	ShardCount          int32
	UnsafeSerialization bool
	ServingProfile      *modeldockv1alpha1.ServingProfile
	LoRASpec            *modeldockv1alpha1.LoRASpec
}

// NewVersionMetadata combines an inspection and a manifest.
func NewVersionMetadata(insp *modelmeta.InspectionResult, m *Manifest) VersionMetadata {
	md := VersionMetadata{
		UnsafeSerialization: insp.UnsafeSerialization,
		ServingProfile:      insp.ServingProfile,
		LoRASpec:            insp.LoRASpec,
		ShardCount:          int32(len(insp.WeightFiles)),
	}
	if m != nil {
		md.Digest = m.Digest
		md.Bytes = m.Bytes
		md.FileCount = int64(len(m.Files))
	}
	return md
}

// Apply writes the metadata into v. Hand-edited serving profile fields that
// are already set win over detected ones.
func (md VersionMetadata) Apply(v *modeldockv1alpha1.ModelVersion) {
	if md.Digest != "" {
		v.Digest = md.Digest
	}
	if md.Bytes > 0 {
		v.Size = HumanSize(md.Bytes)
	}
	v.FileCount = md.FileCount
	v.ShardCount = md.ShardCount
	v.UnsafeSerialization = md.UnsafeSerialization
	v.ServingProfile = mergeServingProfile(v.ServingProfile, md.ServingProfile)
	if v.LoRASpec == nil && md.LoRASpec != nil {
		v.LoRASpec = md.LoRASpec.DeepCopy()
	}
}

func mergeServingProfile(manual, detected *modeldockv1alpha1.ServingProfile) *modeldockv1alpha1.ServingProfile {
	if detected == nil {
		return manual
	}
	if manual == nil {
		return detected.DeepCopy()
	}
	out := manual.DeepCopy()
	fillString := func(dst *string, src string) {
		if *dst == "" {
			*dst = src
		}
	}
	fillInt := func(dst *int32, src int32) {
		if *dst == 0 {
			*dst = src
		}
	}
	fillString(&out.Architecture, detected.Architecture)
	fillString(&out.ParameterSize, detected.ParameterSize)
	fillString(&out.Precision, detected.Precision)
	fillString(&out.SerializationFormat, detected.SerializationFormat)
	fillString(&out.RecommendedEngine, detected.RecommendedEngine)
	fillInt(&out.MinVRAMGiB, detected.MinVRAMGiB)
	fillInt(&out.MaxPositionEmbeddings, detected.MaxPositionEmbeddings)
	fillInt(&out.RecommendedTensorParallel, detected.RecommendedTensorParallel)
	out.RequiresTrustRemoteCode = out.RequiresTrustRemoteCode || detected.RequiresTrustRemoteCode
	out.HasChatTemplate = out.HasChatTemplate || detected.HasChatTemplate
	if len(out.RecommendedExtraArgs) == 0 {
		out.RecommendedExtraArgs = slices.Clone(detected.RecommendedExtraArgs)
	}
	return out
}

// HumanSize renders bytes as a binary quantity with one decimal, e.g. 61.4GiB.
func HumanSize(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	v := float64(b) / unit
	i := 0
	for v >= unit && i < len(units)-1 {
		v /= unit
		i++
	}
	return fmt.Sprintf("%.1f%s", v, units[i])
}
