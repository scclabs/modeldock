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
	"io"
	"io/fs"
	"os"
	"path/filepath"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

// PromoteResult summarizes a promoted model version.
type PromoteResult struct {
	Model   string `json:"model"`
	Version string `json:"version"`
	Digest  string `json:"digest"`
}

// PromoteOptions copies a tenant Model version into a public ClusterModelPool
// and publishes it as a ClusterModel version with lineage preserved.
type PromoteOptions struct {
	FromRoot    string // tenant root containing published/<fromModel>/<fromVersion>
	ToRoot      string // public pool root containing staging/, published/, blobs/
	Namespace   string // source Model namespace
	FromModel   string // source Model name
	FromVersion string // source Model version
	ToPool      string // target Public ClusterModelPool name
	ToModel     string // target ClusterModel name (defaults to FromModel)
	ToVersion   string // target ClusterModel version (defaults to FromVersion)
	SetDefault  bool
	Dedup       bool
	AllowUnsafe bool
	Concurrency int
	Client      client.Client
}

// Promote copies the verified tenant model directory into the target public pool
// staging area, runs preflight + digest + atomic publish, and updates the ClusterModel.
func Promote(ctx context.Context, opts PromoteOptions) (*PromoteResult, error) {
	if opts.FromRoot == "" || opts.ToRoot == "" || opts.Namespace == "" || opts.FromModel == "" || opts.FromVersion == "" || opts.ToPool == "" {
		return nil, errors.New("from-root, to-root, namespace, model, version and to-pool are required")
	}
	if opts.ToModel == "" {
		opts.ToModel = opts.FromModel
	}
	if opts.ToVersion == "" {
		opts.ToVersion = opts.FromVersion
	}

	srcDir := filepath.Join(opts.FromRoot, "published", opts.FromModel, opts.FromVersion)
	if _, err := os.Stat(srcDir); err != nil {
		return nil, fmt.Errorf("source model directory %s: %w", srcDir, err)
	}

	var srcModel *modeldockv1alpha1.Model
	if opts.Client != nil {
		m := &modeldockv1alpha1.Model{}
		if err := opts.Client.Get(ctx, types.NamespacedName{Namespace: opts.Namespace, Name: opts.FromModel}, m); err != nil {
			return nil, fmt.Errorf("get source Model %s/%s: %w", opts.Namespace, opts.FromModel, err)
		}
		v, ok := m.FindVersion(opts.FromVersion)
		if !ok || !v.Mountable() {
			return nil, fmt.Errorf("source Model %s/%s version %q is not Ready", opts.Namespace, opts.FromModel, opts.FromVersion)
		}
		srcModel = m
	}

	// Copy (or hardlink if same filesystem) into target staging/<toModel>/<toVersion>.
	stageDir := filepath.Join(opts.ToRoot, "staging", opts.ToModel, opts.ToVersion)
	if err := os.RemoveAll(stageDir); err != nil {
		return nil, err
	}
	if err := copyDir(srcDir, stageDir); err != nil {
		return nil, fmt.Errorf("copy to target staging: %w", err)
	}

	// Ensure target ClusterModel exists when Kubernetes client is provided.
	if opts.Client != nil {
		if err := ensurePromotedClusterModel(ctx, opts, srcModel); err != nil {
			return nil, err
		}
	}

	layout := Layout{Root: opts.ToRoot}
	artType := modeldockv1alpha1.ArtifactTypeFullWeight
	if srcModel != nil {
		artType = srcModel.EffectiveArtifactType()
	}

	insp, err := modelmeta.InspectDir(stageDir, artType, modelmeta.InspectOptions{
		AllowUnsafeFormats: opts.AllowUnsafe,
		Strict:             true,
	})
	if err != nil {
		return nil, fmt.Errorf("preflight failed: %w", err)
	}
	man, err := Hash(stageDir, opts.Concurrency)
	if err != nil {
		return nil, fmt.Errorf("hash failed: %w", err)
	}
	if opts.Dedup {
		if _, err := layout.Dedup(stageDir, man); err != nil {
			return nil, fmt.Errorf("dedup failed: %w", err)
		}
	}
	if err := layout.Publish(opts.ToModel, opts.ToVersion); err != nil {
		return nil, err
	}
	if opts.SetDefault {
		if err := layout.SetCurrent(opts.ToModel, opts.ToVersion); err != nil {
			return nil, err
		}
	}

	if opts.Client != nil {
		md := NewVersionMetadata(insp, man)
		if err := markPromotedReady(ctx, opts, md); err != nil {
			return nil, err
		}
	}

	return &PromoteResult{
		Model:   opts.ToModel,
		Version: opts.ToVersion,
		Digest:  man.Digest,
	}, nil
}

func markPromotedReady(ctx context.Context, opts PromoteOptions, md VersionMetadata) error {
	return UpdateModel(ctx, opts.Client, opts.ToModel, func(m *modeldockv1alpha1.ClusterModel) error {
		if err := SetState(opts.ToVersion, modeldockv1alpha1.VersionStateReady, true)(m); err != nil {
			return err
		}
		for i := range m.Spec.Versions {
			if m.Spec.Versions[i].Version == opts.ToVersion {
				md.Apply(&m.Spec.Versions[i])
				break
			}
		}
		if opts.SetDefault {
			m.Spec.DefaultVersion = opts.ToVersion
		}
		return nil
	})
}

func ensurePromotedClusterModel(ctx context.Context, opts PromoteOptions, srcModel *modeldockv1alpha1.Model) error {
	cm := &modeldockv1alpha1.ClusterModel{}
	err := opts.Client.Get(ctx, types.NamespacedName{Name: opts.ToModel}, cm)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get target ClusterModel %s: %w", opts.ToModel, err)
	}
	displayName := opts.ToModel
	category := modeldockv1alpha1.CategoryLLM
	artType := modeldockv1alpha1.ArtifactTypeFullWeight
	var baseRef *modeldockv1alpha1.ModelReference
	if srcModel != nil {
		displayName = srcModel.Spec.DisplayName
		category = srcModel.Spec.Category
		artType = srcModel.EffectiveArtifactType()
		if srcModel.Spec.BaseModelRef != nil && srcModel.Spec.BaseModelRef.EffectiveKind() == modeldockv1alpha1.MountKindClusterModel {
			baseRef = &modeldockv1alpha1.ModelReference{
				Name:    srcModel.Spec.BaseModelRef.Name,
				Version: srcModel.Spec.BaseModelRef.Version,
			}
		}
	}
	cm = &modeldockv1alpha1.ClusterModel{
		ObjectMeta: metav1.ObjectMeta{Name: opts.ToModel},
		Spec: modeldockv1alpha1.ClusterModelSpec{
			DisplayName:  displayName,
			Category:     category,
			PoolRef:      opts.ToPool,
			ArtifactType: artType,
			BaseModelRef: baseRef,
			Versions: []modeldockv1alpha1.ModelVersion{{
				Version: opts.ToVersion,
				State:   modeldockv1alpha1.VersionStatePreparing,
				Lineage: &modeldockv1alpha1.LineageSpec{
					SourceType: modeldockv1alpha1.SourceTypeManual,
					ParentModelRef: &modeldockv1alpha1.ModelReference{
						Kind:    modeldockv1alpha1.MountKindModel,
						Name:    opts.FromModel,
						Version: opts.FromVersion,
					},
				},
			}},
		},
	}
	if err := opts.Client.Create(ctx, cm); err != nil {
		return fmt.Errorf("create target ClusterModel %s: %w", opts.ToModel, err)
	}
	return nil
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		// Try zero-copy hardlink first; fall back to copy across filesystems.
		if err := os.Link(p, target); err == nil {
			return nil
		}
		in, err := os.Open(p)
		if err != nil {
			return err
		}
		defer func() { _ = in.Close() }()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		bufPtr := hashBufPool.Get().(*[]byte)
		_, cerr := io.CopyBuffer(out, in, *bufPtr)
		hashBufPool.Put(bufPtr)
		if err := out.Close(); err != nil && cerr == nil {
			cerr = err
		}
		return cerr
	})
}
