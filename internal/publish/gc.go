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
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// GCOptions controls storage garbage collection on a pool root.
type GCOptions struct {
	Root              string
	Namespace         string // optional: check namespaced Models in this namespace too
	DryRun            bool
	StagingTTL        time.Duration
	BlobGracePeriod   time.Duration
	PruneUnregistered bool
	Client            client.Reader // required when PruneUnregistered is true
	Now               time.Time
}

// GCResult summarizes what GC removed (or would remove under DryRun).
type GCResult struct {
	DryRun              bool     `json:"dryRun"`
	RemovedStaging      []string `json:"removedStaging,omitempty"`
	RemovedBlobs        []string `json:"removedBlobs,omitempty"`
	RemovedUnregistered []string `json:"removedUnregistered,omitempty"`
	ReclaimedBytes      int64    `json:"reclaimedBytes"`
}

// GC cleans expired staging directories, orphan blobs (nlink == 1), and optionally
// published version directories no longer registered on any ClusterModel.
func GC(ctx context.Context, opts GCOptions) (*GCResult, error) {
	if opts.Root == "" {
		return nil, errors.New("root directory is required")
	}
	if opts.StagingTTL <= 0 {
		opts.StagingTTL = 24 * time.Hour
	}
	if opts.BlobGracePeriod <= 0 {
		opts.BlobGracePeriod = time.Hour
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}

	res := &GCResult{DryRun: opts.DryRun}

	if err := gcStaging(opts, now, res); err != nil {
		return nil, err
	}
	if opts.PruneUnregistered {
		if err := gcUnregistered(ctx, opts, res); err != nil {
			return nil, err
		}
	}
	if err := gcOrphanBlobs(opts, now, res); err != nil {
		return nil, err
	}
	return res, nil
}

func gcStaging(opts GCOptions, now time.Time, res *GCResult) error {
	stagingRoot := filepath.Join(opts.Root, "staging")
	models, err := os.ReadDir(stagingRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read staging dir: %w", err)
	}
	for _, m := range models {
		if !m.IsDir() {
			continue
		}
		mDir := filepath.Join(stagingRoot, m.Name())
		versions, err := os.ReadDir(mDir)
		if err != nil {
			continue
		}
		for _, v := range versions {
			if !v.IsDir() {
				continue
			}
			vDir := filepath.Join(mDir, v.Name())
			if _, err := os.Stat(filepath.Join(vDir, ".lock")); err == nil {
				continue
			}
			latest, sz, err := dirLatestModAndSize(vDir)
			if err != nil || now.Sub(latest) < opts.StagingTTL {
				continue
			}
			rel := filepath.ToSlash(filepath.Join("staging", m.Name(), v.Name()))
			res.RemovedStaging = append(res.RemovedStaging, rel)
			res.ReclaimedBytes += sz
			if !opts.DryRun {
				if err := os.RemoveAll(vDir); err != nil {
					return fmt.Errorf("remove staging %s: %w", rel, err)
				}
			}
		}
	}
	return nil
}

func gcUnregistered(ctx context.Context, opts GCOptions, res *GCResult) error {
	if opts.Client == nil {
		return errors.New("kubernetes client is required for --prune-unregistered")
	}
	registered, err := registeredVersions(ctx, opts.Client, opts.Namespace)
	if err != nil {
		return err
	}
	pubRoot := filepath.Join(opts.Root, "published")
	models, err := os.ReadDir(pubRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read published dir: %w", err)
	}
	for _, m := range models {
		if !m.IsDir() {
			continue
		}
		mDir := filepath.Join(pubRoot, m.Name())
		versions, err := os.ReadDir(mDir)
		if err != nil {
			continue
		}
		for _, v := range versions {
			if !v.IsDir() || v.Name() == modeldockv1alpha1.ReservedVersionCurrent || registered[m.Name()+"/"+v.Name()] {
				continue
			}
			vDir := filepath.Join(mDir, v.Name())
			_, sz, err := dirLatestModAndSize(vDir)
			if err != nil {
				continue
			}
			rel := filepath.ToSlash(filepath.Join("published", m.Name(), v.Name()))
			res.RemovedUnregistered = append(res.RemovedUnregistered, rel)
			res.ReclaimedBytes += sz
			if !opts.DryRun {
				if err := os.RemoveAll(vDir); err != nil {
					return fmt.Errorf("remove unregistered %s: %w", rel, err)
				}
			}
		}
	}
	return nil
}

func gcOrphanBlobs(opts GCOptions, now time.Time, res *GCResult) error {
	blobRoot := filepath.Join(opts.Root, "blobs", "sha256")
	entries, err := os.ReadDir(blobRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read blobs dir: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join(blobRoot, e.Name())
		info, err := os.Lstat(p)
		if err != nil || !info.Mode().IsRegular() || now.Sub(info.ModTime()) < opts.BlobGracePeriod {
			continue
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok || st.Nlink > 1 {
			continue
		}
		rel := filepath.ToSlash(filepath.Join("blobs", "sha256", e.Name()))
		res.RemovedBlobs = append(res.RemovedBlobs, rel)
		res.ReclaimedBytes += info.Size()
		if !opts.DryRun {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove orphan blob %s: %w", rel, err)
			}
		}
	}
	return nil
}

func registeredVersions(ctx context.Context, c client.Reader, namespace string) (map[string]bool, error) {
	out := make(map[string]bool)
	if namespace != "" {
		mlist := &modeldockv1alpha1.ModelList{}
		if err := c.List(ctx, mlist, client.InNamespace(namespace)); err != nil {
			return nil, fmt.Errorf("list Models in %s: %w", namespace, err)
		}
		for i := range mlist.Items {
			m := &mlist.Items[i]
			for j := range m.Spec.Versions {
				out[m.Name+"/"+m.Spec.Versions[j].Version] = true
			}
		}
		return out, nil
	}
	list := &modeldockv1alpha1.ClusterModelList{}
	if err := c.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list ClusterModels: %w", err)
	}
	for i := range list.Items {
		m := &list.Items[i]
		for j := range m.Spec.Versions {
			out[m.Name+"/"+m.Spec.Versions[j].Version] = true
		}
	}
	return out, nil
}

func dirLatestModAndSize(dir string) (time.Time, int64, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return time.Time{}, 0, err
	}
	latest := info.ModTime()
	var total int64
	err = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if fi.ModTime().After(latest) {
			latest = fi.ModTime()
		}
		if fi.Mode().IsRegular() {
			total += fi.Size()
		}
		return nil
	})
	return latest, total, err
}
