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
	"os"
	"path/filepath"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// VerifyOptions controls integrity verification of published model versions.
type VerifyOptions struct {
	Root        string
	Model       string // optional: verify only this ClusterModel
	Version     string // optional: verify only this version (requires Model)
	Pool        string // optional: filter ClusterModels by spec.poolRef
	Concurrency int
	Client      client.Reader
}

// VerifyItem is the verification result for one model version or symlink.
type VerifyItem struct {
	Model          string `json:"model"`
	Version        string `json:"version"`
	ExpectedDigest string `json:"expectedDigest,omitempty"`
	ActualDigest   string `json:"actualDigest,omitempty"`
	OK             bool   `json:"ok"`
	Error          string `json:"error,omitempty"`
}

// VerifyReport aggregates all checked versions.
type VerifyReport struct {
	Checked int          `json:"checked"`
	Failed  int          `json:"failed"`
	Items   []VerifyItem `json:"items"`
}

// Verify recomputes deterministic digests on disk and compares them against
// ClusterModel.spec.versions[].digest and the current symlink.
func Verify(ctx context.Context, opts VerifyOptions) (*VerifyReport, error) {
	if opts.Root == "" {
		return nil, errors.New("root directory is required")
	}
	if opts.Client == nil {
		return nil, errors.New("kubernetes client is required for verify")
	}
	if opts.Version != "" && opts.Model == "" {
		return nil, errors.New("--version requires --model")
	}

	var models []modeldockv1alpha1.ClusterModel
	if opts.Model != "" {
		m := &modeldockv1alpha1.ClusterModel{}
		if err := opts.Client.Get(ctx, types.NamespacedName{Name: opts.Model}, m); err != nil {
			return nil, fmt.Errorf("get ClusterModel %s: %w", opts.Model, err)
		}
		models = []modeldockv1alpha1.ClusterModel{*m}
	} else {
		list := &modeldockv1alpha1.ClusterModelList{}
		if err := opts.Client.List(ctx, list); err != nil {
			return nil, fmt.Errorf("list ClusterModels: %w", err)
		}
		models = list.Items
	}

	rep := &VerifyReport{}
	for i := range models {
		m := &models[i]
		if opts.Pool != "" && m.Spec.PoolRef != opts.Pool {
			continue
		}
		for j := range m.Spec.Versions {
			v := &m.Spec.Versions[j]
			if !v.Mountable() {
				continue
			}
			if opts.Version != "" && v.Version != opts.Version {
				continue
			}
			item := VerifyItem{
				Model:          m.Name,
				Version:        v.Version,
				ExpectedDigest: v.Digest,
			}
			dir := filepath.Join(opts.Root, "published", m.Name, v.Version)
			if _, err := os.Stat(dir); err != nil {
				item.Error = fmt.Sprintf("directory missing: %v", err)
			} else {
				man, err := Hash(dir, opts.Concurrency)
				if err != nil {
					item.Error = fmt.Sprintf("hash failed: %v", err)
				} else {
					item.ActualDigest = man.Digest
					if v.Digest != "" && man.Digest != v.Digest {
						item.Error = fmt.Sprintf("digest mismatch: disk=%s cr=%s", man.Digest, v.Digest)
					} else {
						item.OK = true
					}
				}
			}
			rep.Checked++
			if !item.OK {
				rep.Failed++
			}
			rep.Items = append(rep.Items, item)
		}

		// Verify current symlink matches spec.defaultVersion when verifying the whole model.
		if opts.Version == "" && m.Spec.DefaultVersion != "" {
			link := filepath.Join(opts.Root, "published", m.Name, modeldockv1alpha1.ReservedVersionCurrent)
			target, err := os.Readlink(link)
			item := VerifyItem{Model: m.Name, Version: modeldockv1alpha1.ReservedVersionCurrent}
			switch {
			case err != nil:
				item.Error = fmt.Sprintf("current symlink unreadable: %v", err)
			case target != m.Spec.DefaultVersion:
				item.Error = fmt.Sprintf("current symlink points to %q, want %q", target, m.Spec.DefaultVersion)
			default:
				item.OK = true
			}
			rep.Checked++
			if !item.OK {
				rep.Failed++
			}
			rep.Items = append(rep.Items, item)
		}
	}
	return rep, nil
}
