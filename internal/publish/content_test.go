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
	"os"
	"path/filepath"
	"testing"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHashIsContentAddressed(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	files := map[string]string{"config.json": "{}", "sub/model.safetensors": "weights"}
	writeFiles(t, a, files)
	writeFiles(t, b, files)

	ma, err := Hash(a, 2)
	if err != nil {
		t.Fatal(err)
	}
	mb, err := Hash(b, 1)
	if err != nil {
		t.Fatal(err)
	}
	if ma.Digest != mb.Digest || len(ma.Files) != 2 || ma.Bytes != int64(len("{}")+len("weights")) {
		t.Fatalf("unexpected manifests %+v %+v", ma, mb)
	}
	if ma.Files[0].Path != "config.json" || ma.Files[1].Path != "sub/model.safetensors" {
		t.Fatalf("files are not sorted: %+v", ma.Files)
	}

	writeFiles(t, b, map[string]string{"config.json": "{ }"})
	mb, err = Hash(b, 1)
	if err != nil {
		t.Fatal(err)
	}
	if ma.Digest == mb.Digest {
		t.Fatal("digest must change with content")
	}
}

func TestDedupSharesIdenticalShards(t *testing.T) {
	root := t.TempDir()
	l := Layout{Root: root}
	v1, v2 := l.Staging("m", "v1"), l.Staging("m", "v2")
	writeFiles(t, v1, map[string]string{"a.safetensors": "shared", "b.safetensors": "only-v1", "config.json": "{}"})
	writeFiles(t, v2, map[string]string{"a.safetensors": "shared", "b.safetensors": "only-v2", "config.json": "{}"})

	m1, err := Hash(v1, 2)
	if err != nil {
		t.Fatal(err)
	}
	r1, err := l.Dedup(v1, m1)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Unsupported {
		t.Skip("filesystem does not support hard links")
	}
	if r1.New != 2 || r1.Linked != 0 {
		t.Fatalf("first version: %+v", r1)
	}

	m2, err := Hash(v2, 2)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := l.Dedup(v2, m2)
	if err != nil {
		t.Fatal(err)
	}
	if r2.New != 1 || r2.Linked != 1 || r2.SavedBytes != int64(len("shared")) {
		t.Fatalf("second version: %+v", r2)
	}
	s1, _ := os.Stat(filepath.Join(v1, "a.safetensors"))
	s2, _ := os.Stat(filepath.Join(v2, "a.safetensors"))
	if !os.SameFile(s1, s2) {
		t.Fatal("identical shards should share one inode")
	}
	blob := filepath.Join(root, "blobs", "sha256", m1.Files[0].SHA256)
	if st, err := os.Stat(blob); err != nil || st.Mode().Perm() != 0o444 {
		t.Fatalf("blob %s: %v %v", blob, st, err)
	}
	// config.json is not a weight file and stays a plain copy.
	if _, err := os.Stat(filepath.Join(root, "blobs", "sha256", m1.Files[2].SHA256)); !os.IsNotExist(err) {
		t.Fatal("non-weight files must not be deduplicated")
	}
	// Re-running is a no-op.
	r3, err := l.Dedup(v2, m2)
	if err != nil || r3.New != 0 || r3.Linked != 0 {
		t.Fatalf("rerun: %+v %v", r3, err)
	}
}

func TestApplyKeepsManualServingProfile(t *testing.T) {
	v := modeldockv1alpha1.ModelVersion{
		Version:        "v1",
		ServingProfile: &modeldockv1alpha1.ServingProfile{RecommendedEngine: "sglang", RecommendedTensorParallel: 8},
	}
	md := NewVersionMetadata(&modelmeta.InspectionResult{
		WeightFiles: make([]modelmeta.WeightFile, 3),
		ServingProfile: &modeldockv1alpha1.ServingProfile{
			Architecture: "Qwen3ForCausalLM", RecommendedEngine: "vllm", RecommendedTensorParallel: 2, MinVRAMGiB: 71,
		},
		LoRASpec: &modeldockv1alpha1.LoRASpec{Rank: 32},
	}, &Manifest{Digest: "sha256:x", Bytes: 3 << 30, Files: make([]FileDigest, 5)})
	md.Apply(&v)

	sp := v.ServingProfile
	if sp.RecommendedEngine != "sglang" || sp.RecommendedTensorParallel != 8 {
		t.Fatalf("manual fields were overwritten: %+v", sp)
	}
	if sp.Architecture != "Qwen3ForCausalLM" || sp.MinVRAMGiB != 71 {
		t.Fatalf("detected fields were not filled: %+v", sp)
	}
	if v.Digest != "sha256:x" || v.Size != "3.0GiB" || v.FileCount != 5 || v.ShardCount != 3 || v.LoRASpec.Rank != 32 {
		t.Fatalf("unexpected version %+v", v)
	}
}

func TestHumanSize(t *testing.T) {
	for in, want := range map[int64]string{512: "512B", 1536: "1.5KiB", 61_400_000_000: "57.2GiB", 1 << 40: "1.0TiB"} {
		if got := HumanSize(in); got != want {
			t.Errorf("HumanSize(%d) = %s, want %s", in, got, want)
		}
	}
}
