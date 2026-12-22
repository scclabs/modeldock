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
	"fmt"
	"os"
	"path/filepath"
	"testing"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/modelmeta"
)

func buildLargeHeaderSafetensors(b *testing.B, numTensors int) []byte {
	b.Helper()
	hdr := make(map[string]any, numTensors+1)
	hdr["__metadata__"] = map[string]string{"format": "pt"}
	offset := 0
	for i := range numTensors {
		hdr[fmt.Sprintf("model.layers.%d.self_attn.q_proj.weight", i)] = map[string]any{
			"dtype":        "BF16",
			"shape":        []int64{4096, 4096},
			"data_offsets": []int{offset, offset + 16},
		}
		offset += 16
	}
	hdrRaw, err := json.Marshal(hdr)
	if err != nil {
		b.Fatal(err)
	}
	var buf bytes.Buffer
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(hdrRaw)))
	buf.Write(lenBuf[:])
	buf.Write(hdrRaw)
	buf.Write(bytes.Repeat([]byte{0x42}, 64))
	return buf.Bytes()
}

func BenchmarkInspectDir(b *testing.B) {
	dir := b.TempDir()
	cfg := `{"architectures":["Qwen3ForCausalLM"],"torch_dtype":"bfloat16","max_position_embeddings":32768}`
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(cfg), 0o644); err != nil {
		b.Fatal(err)
	}
	st := buildLargeHeaderSafetensors(b, 500)
	for i := range 8 {
		name := fmt.Sprintf("model-%05d-of-00008.safetensors", i+1)
		if err := os.WriteFile(filepath.Join(dir, name), st, 0o644); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := modelmeta.InspectDir(dir, modeldockv1alpha1.ArtifactTypeFullWeight, modelmeta.InspectOptions{Strict: true}); err != nil {
			b.Fatalf("InspectDir: %v", err)
		}
	}
}
