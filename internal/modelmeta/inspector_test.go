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

package modelmeta_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

// BuildValidSafetensors creates a minimal valid .safetensors binary blob with tensor metadata.
func BuildValidSafetensors(t *testing.T, tensorName string, dtype string, shape []int64, byteLen int) []byte {
	t.Helper()
	hdr := map[string]any{
		tensorName: map[string]any{
			"dtype":        dtype,
			"shape":        shape,
			"data_offsets": []int{0, byteLen},
		},
	}
	hdrRaw, err := json.Marshal(hdr)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(hdrRaw)))
	buf.Write(lenBuf[:])
	buf.Write(hdrRaw)
	buf.Write(bytes.Repeat([]byte{0x42}, byteLen))
	return buf.Bytes()
}

func TestInspectDirFullModelAndSecurity(t *testing.T) {
	dir := t.TempDir()

	// Write config.json & tokenizer_config.json
	cfg := `{"architectures":["Qwen3ForCausalLM"],"torch_dtype":"bfloat16",` +
		`"max_position_embeddings":32768,"hidden_size":1024,` +
		`"num_hidden_layers":4,"vocab_size":32000,"intermediate_size":2048}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	tokCfg := []byte(`{"chat_template":"{% for m in messages %}{{ m.content }}{% endfor %}"}`)
	if err := os.WriteFile(filepath.Join(dir, "tokenizer_config.json"), tokCfg, 0o644); err != nil {
		t.Fatal(err)
	}
	// Training artifacts that must be filtered out automatically
	if err := os.WriteFile(filepath.Join(dir, "optimizer.pt"), []byte("big optimizer state"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rng_state_0.pth"), []byte("rng"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Valid safetensors shard
	stBytes := BuildValidSafetensors(t, "model.embed_tokens.weight", "BF16", []int64{1024, 1024}, 2048)
	if err := os.WriteFile(filepath.Join(dir, "model-00001-of-00001.safetensors"), stBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	idxCfg := []byte(`{"weight_map":{"model.embed_tokens.weight":"model-00001-of-00001.safetensors"}}`)
	if err := os.WriteFile(filepath.Join(dir, "model.safetensors.index.json"), idxCfg, 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
	if err != nil {
		t.Fatalf("InspectDir failed: %v", err)
	}
	if res.UnsafeSerialization {
		t.Fatalf("expected UnsafeSerialization=false")
	}
	if len(res.WeightFiles) != 1 || res.WeightFiles[0].SafetensorsHeaderSize == 0 {
		t.Fatalf("expected 1 safetensors shard with header size > 0, got %+v", res.WeightFiles)
	}
	sp := res.ServingProfile
	if sp.Architecture != "Qwen3ForCausalLM" || sp.Precision != "BF16" || !sp.HasChatTemplate {
		t.Fatalf("unexpected ServingProfile: %+v", res.ServingProfile)
	}
	for _, cf := range res.ConfigFiles {
		if cf.RelPath == "optimizer.pt" || cf.RelPath == "rng_state_0.pth" {
			t.Fatalf("training state %s was not filtered", cf.RelPath)
		}
	}

	// Test blocking unsafe .bin format when AllowUnsafeFormats=false
	if err := os.WriteFile(filepath.Join(dir, "pytorch_model.bin"), []byte("pickle-payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = modelmeta.InspectDir(
		dir,
		modeldockv1alpha1.ArtifactTypeFullWeight,
		modelmeta.InspectOptions{AllowUnsafeFormats: false},
	)
	if err == nil {
		t.Fatalf("expected InspectDir to reject unsafe .bin file when allowUnsafeFormats=false")
	}
	resAllow, err := modelmeta.InspectDir(
		dir,
		modeldockv1alpha1.ArtifactTypeFullWeight,
		modelmeta.InspectOptions{AllowUnsafeFormats: true},
	)
	if err != nil || !resAllow.UnsafeSerialization {
		t.Fatalf("expected AllowUnsafeFormats=true to succeed and flag UnsafeSerialization, err=%v", err)
	}
	_ = os.Remove(filepath.Join(dir, "pytorch_model.bin"))

	// Test symlink escape defense
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outsideFile, []byte("secret"), 0o644)
	if err := os.Symlink(outsideFile, filepath.Join(dir, "escape.json")); err != nil {
		t.Fatal(err)
	}
	_, err = modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
	if err == nil {
		t.Fatalf("expected InspectDir to block symlink escaping root")
	}
}

func TestInspectDirStrictRejectsTrainingStates(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("model.safetensors", BuildValidSafetensors(t, "w", "BF16", []int64{4}, 8))
	write("optimizer.pt", []byte("state"))

	if _, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{}); err != nil {
		t.Fatalf("lenient inspection should skip training states: %v", err)
	}
	if _, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{Strict: true}); err == nil {
		t.Fatal("strict inspection must reject optimizer.pt")
	}
	_, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{
		Strict: true, IncludeTrainingStates: true, AllowUnsafeFormats: true,
	})
	if err != nil {
		t.Fatalf("training states are allowed when requested: %v", err)
	}
}

func TestInspectSafetensorsSecurityLimits(t *testing.T) {
	dir := t.TempDir()

	// Implausible headerLen larger than file size must be rejected without 64MiB allocation.
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], 64*1024*1024)
	tiny := append(lenBuf[:], []byte(`{"w":{"dtype":"BF16","shape":[4]}}`)...)
	p := filepath.Join(dir, "tiny.safetensors")
	if err := os.WriteFile(p, tiny, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := modelmeta.InspectSafetensorsFile(p); err == nil {
		t.Fatal("expected implausible header length error")
	}

	// Overflowing tensor shape must be rejected.
	hdr := []byte(`{"w":{"dtype":"BF16","shape":[9223372036854775807,2]}}`)
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(hdr)))
	overflow := append(lenBuf[:], hdr...)
	p2 := filepath.Join(dir, "overflow.safetensors")
	if err := os.WriteFile(p2, overflow, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := modelmeta.InspectSafetensorsFile(p2); err == nil {
		t.Fatal("expected int64 overflow error")
	}
}

func TestInspectDirInternalSymlinksUseTargetStat(t *testing.T) {
	dir := t.TempDir()
	blobs := filepath.Join(dir, "blobs")
	if err := os.MkdirAll(blobs, 0o755); err != nil {
		t.Fatal(err)
	}
	stBytes := BuildValidSafetensors(t, "w", "BF16", []int64{32, 32}, 2048)
	blobFile := filepath.Join(blobs, "sha256-deadbeef")
	if err := os.WriteFile(blobFile, stBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	// Symlink inside root pointing to weight blob and symlink pointing to an internal subdir.
	if err := os.Symlink(filepath.Join("blobs", "sha256-deadbeef"), filepath.Join(dir, "model.safetensors")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("blobs", filepath.Join(dir, "blobs-link")); err != nil {
		t.Fatal(err)
	}

	res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
	if err != nil {
		t.Fatalf("InspectDir failed: %v", err)
	}
	if len(res.WeightFiles) != 1 {
		t.Fatalf("expected 1 weight file, got %d", len(res.WeightFiles))
	}
	if res.WeightFiles[0].Size != int64(len(stBytes)) {
		t.Fatalf("symlinked weight size = %d, want target file size %d", res.WeightFiles[0].Size, len(stBytes))
	}
	for _, cf := range res.ConfigFiles {
		if cf.RelPath == "blobs-link" {
			t.Fatalf("symlinked directory %q must not be recorded as a ConfigFile", cf.RelPath)
		}
	}
}

func TestInspectDirQwen4NestedMultimodalConfig(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	cfg := `{
  "architectures": ["Qwen4MoeForConditionalGeneration"],
  "model_type": "qwen4_moe",
  "transformers_version": "5.1.0",
  "text_config": {
    "model_type": "qwen4_moe_text",
    "dtype": "bfloat16",
    "max_position_embeddings": 1048576,
    "hidden_size": 2048,
    "num_hidden_layers": 40,
    "vocab_size": 248320,
    "num_experts": 256,
    "moe_intermediate_size": 512,
    "shared_expert_intermediate_size": 512
  },
  "vision_config": {
    "depth": 27,
    "hidden_size": 1152
  }
}`
	write("config.json", cfg)
	write("tokenizer_config.json", `{"tokenizer_class":"Qwen2Tokenizer"}`)
	write("chat_template.jinja", `{% for m in messages %}{{ m.content }}{% endfor %}`)
	write("encoding_qwen4.py", "# custom Qwen4 tokenizer/encoding module\n")

	stBytes := BuildValidSafetensors(t, "model.embed_tokens.weight", "BF16", []int64{1024, 1024}, 2048)
	if err := os.WriteFile(filepath.Join(dir, "model-00001-of-00001.safetensors"), stBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	write("model.safetensors.index.json", `{"weight_map":{"model.embed_tokens.weight":"model-00001-of-00001.safetensors"}}`)

	res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{Strict: true})
	if err != nil {
		t.Fatalf("InspectDir failed: %v", err)
	}
	sp := res.ServingProfile
	if sp.Architecture != "Qwen4MoeForConditionalGeneration" {
		t.Errorf("Architecture = %q, want Qwen4MoeForConditionalGeneration", sp.Architecture)
	}
	if sp.Precision != "BF16" {
		t.Errorf("Precision = %q, want BF16", sp.Precision)
	}
	if sp.MaxPositionEmbeddings != 1048576 {
		t.Errorf("MaxPositionEmbeddings = %d, want 1048576", sp.MaxPositionEmbeddings)
	}
	if !sp.RequiresTrustRemoteCode {
		t.Errorf("RequiresTrustRemoteCode = false, want true (encoding_qwen4.py present)")
	}
	if !sp.HasChatTemplate {
		t.Errorf("HasChatTemplate = false, want true (chat_template.jinja present)")
	}
	if sp.ParameterSize != "33.5B" {
		t.Errorf("ParameterSize = %q, want 33.5B", sp.ParameterSize)
	}
}

func TestParseModelConfigJSONNestedAndDtypeFallbacks(t *testing.T) {
	tests := []struct {
		name            string
		raw             string
		wantArch        string
		wantPrecision   string
		wantMaxPos      int32
		wantParamSize   string
		wantTrustRemote bool
	}{
		{
			name:          "top-level dtype without torch_dtype",
			raw:           `{"model_type":"qwen4_moe","dtype":"float16","max_position_embeddings":65536}`,
			wantArch:      "qwen4_moe",
			wantPrecision: "FP16",
			wantMaxPos:    65536,
		},
		{
			name:          "nested text_config torch_dtype and dense params",
			raw:           `{"architectures":["Gemma3ForConditionalGeneration"],"text_config":{"torch_dtype":"bfloat16","max_position_embeddings":131072,"hidden_size":2048,"num_hidden_layers":24,"vocab_size":64000,"intermediate_size":8192}}`,
			wantArch:      "Gemma3ForConditionalGeneration",
			wantPrecision: "BF16",
			wantMaxPos:    131072,
			wantParamSize: "1.7B",
		},
		{
			name:          "top-level fields override text_config",
			raw:           `{"architectures":["VLMForConditionalGeneration"],"torch_dtype":"float16","max_position_embeddings":32768,"text_config":{"dtype":"bfloat16","max_position_embeddings":131072}}`,
			wantArch:      "VLMForConditionalGeneration",
			wantPrecision: "FP16",
			wantMaxPos:    32768,
		},
		{
			name:          "nested text_config quantization_config",
			raw:           `{"architectures":["Qwen4MoeForConditionalGeneration"],"text_config":{"dtype":"bfloat16","quantization_config":{"quant_method":"fp8"}}}`,
			wantArch:      "Qwen4MoeForConditionalGeneration",
			wantPrecision: "FP8",
		},
		{
			name:            "null and empty auto_map do not force trust_remote_code",
			raw:             `{"model_type":"llama","auto_map":null,"text_config":{"auto_map":{}}}`,
			wantArch:        "llama",
			wantTrustRemote: false,
		},
		{
			name:            "nested text_config auto_map sets trust_remote_code",
			raw:             `{"model_type":"custom_vlm","text_config":{"auto_map":{"AutoModel":"modeling_custom.CustomModel"}}}`,
			wantArch:        "custom_vlm",
			wantTrustRemote: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sp := &modeldockv1alpha1.ServingProfile{}
			modelmeta.ParseModelConfigJSON([]byte(tc.raw), sp)
			if sp.Architecture != tc.wantArch {
				t.Errorf("Architecture = %q, want %q", sp.Architecture, tc.wantArch)
			}
			if sp.Precision != tc.wantPrecision {
				t.Errorf("Precision = %q, want %q", sp.Precision, tc.wantPrecision)
			}
			if sp.MaxPositionEmbeddings != tc.wantMaxPos {
				t.Errorf("MaxPositionEmbeddings = %d, want %d", sp.MaxPositionEmbeddings, tc.wantMaxPos)
			}
			if sp.ParameterSize != tc.wantParamSize {
				t.Errorf("ParameterSize = %q, want %q", sp.ParameterSize, tc.wantParamSize)
			}
			if sp.RequiresTrustRemoteCode != tc.wantTrustRemote {
				t.Errorf("RequiresTrustRemoteCode = %v, want %v", sp.RequiresTrustRemoteCode, tc.wantTrustRemote)
			}
		})
	}
}

func TestPopulateMetadataTrustRemoteCodeDetection(t *testing.T) {
	t.Run("tokenizer_config auto_map", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"architectures":["CustomForCausalLM"]}`), 0o644); err != nil {
			t.Fatal(err)
		}
		tokCfg := `{"auto_map":{"AutoTokenizer":["tokenization_custom.CustomTokenizer",null]}}`
		if err := os.WriteFile(filepath.Join(dir, "tokenizer_config.json"), []byte(tokCfg), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), BuildValidSafetensors(t, "w", "BF16", []int64{8}, 16), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
		if err != nil {
			t.Fatalf("InspectDir failed: %v", err)
		}
		if !res.ServingProfile.RequiresTrustRemoteCode {
			t.Fatal("expected RequiresTrustRemoteCode=true when tokenizer_config.json has auto_map")
		}
	})

	for _, pyName := range []string{"modeling_custom.py", "tokenization_custom.py", "encoding_qwen4.py"} {
		t.Run("python module "+pyName, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"architectures":["CustomForCausalLM"]}`), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, pyName), []byte("pass\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), BuildValidSafetensors(t, "w", "BF16", []int64{8}, 16), 0o644); err != nil {
				t.Fatal(err)
			}
			res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
			if err != nil {
				t.Fatalf("InspectDir failed: %v", err)
			}
			if !res.ServingProfile.RequiresTrustRemoteCode {
				t.Fatalf("expected RequiresTrustRemoteCode=true when %s is present", pyName)
			}
		})
	}

	t.Run("direct PopulateMetadataFromDir without pre-populated ConfigFiles", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "encoding_qwen4.py"), []byte("pass\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		res := &modelmeta.InspectionResult{}
		if err := modelmeta.PopulateMetadataFromDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, res); err != nil {
			t.Fatalf("PopulateMetadataFromDir failed: %v", err)
		}
		if !res.ServingProfile.RequiresTrustRemoteCode {
			t.Fatal("expected RequiresTrustRemoteCode=true for direct PopulateMetadataFromDir call")
		}
	})

	t.Run("standard model without python modules or auto_map", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"architectures":["Qwen3ForCausalLM"],"torch_dtype":"bfloat16"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "tokenizer_config.json"), []byte(`{"tokenizer_class":"Qwen2Tokenizer"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "model.safetensors"), BuildValidSafetensors(t, "w", "BF16", []int64{8}, 16), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{})
		if err != nil {
			t.Fatalf("InspectDir failed: %v", err)
		}
		if res.ServingProfile.RequiresTrustRemoteCode {
			t.Fatal("expected RequiresTrustRemoteCode=false for standard model")
		}
	})
}
