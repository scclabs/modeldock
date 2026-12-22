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
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

const testSafetensorsB64 = "NwAAAAAAAAB7InciOnsiZHR5cGUiOiJCRjE2Iiwic2hhcGUiOls0XSwiZGF0YV9vZmZzZXRzIjpbMCw4XX19QkJCQkJCQkI="

func writeSampleModel(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.StdEncoding.DecodeString(testSafetensorsB64)
	if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"architectures":["Qwen3ForCausalLM"],"max_position_embeddings":32768}`), 0o644); err != nil {
		t.Fatal(err)
	}
}

func newFakeClient(t *testing.T, objs ...runtime.Object) *fake.ClientBuilder {
	t.Helper()
	s := runtime.NewScheme()
	if err := modeldockv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objs...)
}

func TestGCAndVerifyAndExportAndWarmup(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	// Publish a model with dedup.
	stageDir := filepath.Join(root, "staging", "qwen", "v1")
	writeSampleModel(t, stageDir)
	insp, err := modelmeta.InspectDir(stageDir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{Strict: true})
	if err != nil {
		t.Fatalf("InspectDirectory failed: %v", err)
	}
	man, err := Hash(stageDir, 2)
	if err != nil {
		t.Fatalf("Hash failed: %v", err)
	}
	layout := Layout{Root: root}
	if _, err := layout.Dedup(stageDir, man); err != nil {
		t.Fatalf("Dedup failed: %v", err)
	}
	if err := layout.Publish("qwen", "v1"); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if err := layout.SetCurrent("qwen", "v1"); err != nil {
		t.Fatalf("SetCurrent failed: %v", err)
	}

	v1 := modeldockv1alpha1.ModelVersion{Version: "v1", State: modeldockv1alpha1.VersionStateReady}
	NewVersionMetadata(insp, man).Apply(&v1)
	cm := &modeldockv1alpha1.ClusterModel{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen"},
		Spec: modeldockv1alpha1.ClusterModelSpec{
			DisplayName:    "Qwen",
			PoolRef:        "public-pool",
			DefaultVersion: "v1",
			Versions:       []modeldockv1alpha1.ModelVersion{v1},
		},
	}
	cl := newFakeClient(t, cm).Build()
	pubRes := man

	// Verify should pass.
	rep, err := Verify(ctx, VerifyOptions{Root: root, Client: cl})
	if err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if rep.Failed != 0 || rep.Checked != 2 {
		t.Fatalf("expected 2 checked / 0 failed, got %+v", rep)
	}

	// Warmup should read all files in published/qwen/v1.
	wRes, err := Warmup(ctx, filepath.Join(root, "published", "qwen", "v1"), 2)
	if err != nil || wRes.Files != 2 || wRes.Bytes == 0 {
		t.Fatalf("Warmup unexpected: %+v err=%v", wRes, err)
	}

	// Export should produce clean YAML.
	expDir := filepath.Join(t.TempDir(), "catalog")
	expRes, err := Export(ctx, ExportOptions{OutDir: expDir, Client: cl})
	if err != nil || len(expRes.Files) != 1 {
		t.Fatalf("Export failed: %+v err=%v", expRes, err)
	}

	// Create an old staging dir, an orphan blob, and an unregistered published dir.
	oldStage := filepath.Join(root, "staging", "stale", "v0")
	if err := os.MkdirAll(oldStage, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(oldStage, "part"), []byte("1234"), 0o644)
	oldTime := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(filepath.Join(oldStage, "part"), oldTime, oldTime)
	_ = os.Chtimes(oldStage, oldTime, oldTime)

	orphanBlob := filepath.Join(root, "blobs", "sha256", "deadbeef")
	_ = os.MkdirAll(filepath.Dir(orphanBlob), 0o755)
	_ = os.WriteFile(orphanBlob, []byte("orphan"), 0o644)
	_ = os.Chtimes(orphanBlob, oldTime, oldTime)

	unregDir := filepath.Join(root, "published", "ghost", "v9")
	_ = os.MkdirAll(unregDir, 0o755)
	_ = os.WriteFile(filepath.Join(unregDir, "f"), []byte("x"), 0o644)

	// Dry-run GC should report all 3 without deleting.
	gcDry, err := GC(ctx, GCOptions{Root: root, DryRun: true, PruneUnregistered: true, Client: cl})
	if err != nil {
		t.Fatalf("GC dry-run failed: %v", err)
	}
	if len(gcDry.RemovedStaging) != 1 || len(gcDry.RemovedBlobs) != 1 || len(gcDry.RemovedUnregistered) != 1 {
		t.Fatalf("unexpected dry-run GC: %+v", gcDry)
	}

	// Real GC should delete them while preserving active deduped blobs.
	gcReal, err := GC(ctx, GCOptions{Root: root, DryRun: false, PruneUnregistered: true, Client: cl})
	if err != nil {
		t.Fatalf("GC real failed: %v", err)
	}
	if len(gcReal.RemovedStaging) != 1 || len(gcReal.RemovedBlobs) != 1 || len(gcReal.RemovedUnregistered) != 1 {
		t.Fatalf("unexpected real GC: %+v", gcReal)
	}
	if _, err := os.Stat(orphanBlob); !os.IsNotExist(err) {
		t.Fatalf("orphan blob should be removed")
	}

	// Tamper with a file and ensure Verify catches digest mismatch.
	_ = os.WriteFile(filepath.Join(root, "published", "qwen", "v1", "config.json"), []byte(`{"tampered":true}`), 0o644)
	rep2, err := Verify(ctx, VerifyOptions{Root: root, Model: "qwen", Version: "v1", Client: cl})
	if err != nil {
		t.Fatalf("Verify after tamper failed: %v", err)
	}
	if rep2.Failed != 1 || rep2.Items[0].ExpectedDigest != pubRes.Digest {
		t.Fatalf("expected Verify to detect tampering, got %+v", rep2)
	}
}

func TestPromote(t *testing.T) {
	ctx := context.Background()
	tenantRoot := t.TempDir()
	publicRoot := t.TempDir()

	writeSampleModel(t, filepath.Join(tenantRoot, "published", "priv-lora", "v1"))
	tm := &modeldockv1alpha1.Model{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ws-a", Name: "priv-lora"},
		Spec: modeldockv1alpha1.ModelSpec{
			DisplayName: "Private Model",
			PoolRef:     "tenant-pool",
			Versions:    []modeldockv1alpha1.ModelVersion{{Version: "v1", State: modeldockv1alpha1.VersionStateReady}},
		},
	}
	cl := newFakeClient(t, tm).Build()

	res, err := Promote(ctx, PromoteOptions{
		FromRoot:    tenantRoot,
		ToRoot:      publicRoot,
		Namespace:   "ws-a",
		FromModel:   "priv-lora",
		FromVersion: "v1",
		ToPool:      "public-pool",
		ToModel:     "pub-model",
		ToVersion:   "v1",
		SetDefault:  true,
		Client:      cl,
	})
	if err != nil {
		t.Fatalf("Promote failed: %v", err)
	}
	if res.Digest == "" {
		t.Fatalf("expected digest on promoted model")
	}
	cm := &modeldockv1alpha1.ClusterModel{}
	if err := cl.Get(ctx, types.NamespacedName{Name: "pub-model"}, cm); err != nil {
		t.Fatalf("promoted ClusterModel not found: %v", err)
	}
	if cm.Spec.DefaultVersion != "v1" || cm.Spec.Versions[0].State != modeldockv1alpha1.VersionStateReady {
		t.Fatalf("unexpected promoted ClusterModel: %+v", cm.Spec)
	}
}
