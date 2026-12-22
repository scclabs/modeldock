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
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// ExportOptions controls GitOps catalog export of ClusterModels.
type ExportOptions struct {
	OutDir string
	Pool   string // optional pool filter
	Model  string // optional single model filter
	Client client.Reader
}

// ExportResult summarizes exported ClusterModel manifests.
type ExportResult struct {
	Files []string `json:"files"`
}

// Export writes sanitized, GitOps-ready YAML manifests for Ready ClusterModels.
func Export(ctx context.Context, opts ExportOptions) (*ExportResult, error) {
	if opts.OutDir == "" {
		return nil, errors.New("output directory is required")
	}
	if opts.Client == nil {
		return nil, errors.New("kubernetes client is required for export")
	}

	list := &modeldockv1alpha1.ClusterModelList{}
	if err := opts.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list ClusterModels: %w", err)
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return nil, err
	}

	slices.SortFunc(list.Items, func(a, b modeldockv1alpha1.ClusterModel) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})

	res := &ExportResult{}
	for i := range list.Items {
		m := &list.Items[i]
		if opts.Pool != "" && m.Spec.PoolRef != opts.Pool {
			continue
		}
		if opts.Model != "" && m.Name != opts.Model {
			continue
		}
		hasMountable := false
		for j := range m.Spec.Versions {
			if m.Spec.Versions[j].Mountable() {
				hasMountable = true
				break
			}
		}
		if !hasMountable {
			continue
		}

		clean := modeldockv1alpha1.ClusterModel{
			TypeMeta: metav1.TypeMeta{
				APIVersion: modeldockv1alpha1.GroupVersion.String(),
				Kind:       "ClusterModel",
			},
			ObjectMeta: metav1.ObjectMeta{
				Name:   m.Name,
				Labels: m.Labels,
			},
			Spec: m.Spec,
		}
		data, err := yaml.Marshal(&clean)
		if err != nil {
			return nil, fmt.Errorf("marshal %s: %w", m.Name, err)
		}
		poolDir := filepath.Join(opts.OutDir, m.Spec.PoolRef)
		if err := os.MkdirAll(poolDir, 0o755); err != nil {
			return nil, err
		}
		dst := filepath.Join(poolDir, m.Name+".yaml")
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", dst, err)
		}
		res.Files = append(res.Files, dst)
	}
	return res, nil
}
