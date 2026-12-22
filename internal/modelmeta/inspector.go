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

package modelmeta

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// InspectOptions controls pre-flight directory scanning and security policies.
type InspectOptions struct {
	AllowUnsafeFormats    bool
	IncludeTrainingStates bool
	IncludePatterns       []string
	ExcludePatterns       []string
	// Strict rejects files that would otherwise be skipped (training states,
	// excluded patterns) instead of ignoring them. modeldock-publish uses it
	// because a published directory is exposed as-is to every consumer.
	Strict bool
}

// WeightFile describes a single model weight file discovered during pre-flight inspection.
type WeightFile struct {
	RelPath               string
	AbsPath               string
	Size                  int64
	SafetensorsHeaderSize int64
	TotalParams           int64
	PrimaryDtype          string
}

// ConfigFile describes a small config, tokenizer, or metadata file in a model directory.
type ConfigFile struct {
	RelPath string
	AbsPath string
	Size    int64
}

// InspectionResult summarizes extracted ModelDock metadata and classified files.
type InspectionResult struct {
	ConfigFiles         []ConfigFile
	WeightFiles         []WeightFile
	TotalSizeBytes      int64
	WeightSizeBytes     int64
	UnsafeSerialization bool
	ServingProfile      *modeldockv1alpha1.ServingProfile
	LoRASpec            *modeldockv1alpha1.LoRASpec
}

const (
	defaultRecommendedEngine = "vllm"
	precisionFP8             = "FP8"
	precisionINT8            = "INT8"
	precisionUnknown         = "Unknown"
)

var defaultTrainingStateExcludes = []string{
	"optimizer.pt",
	"optimizer*.pt",
	"optimizer*.bin",
	"scheduler.pt",
	"rng_state*.pth",
	"rng_state*.pt",
	"zero_pp_rank_*",
	"zero_stage*",
	"global_step*",
	"wandb/**",
	".git/**",
}

// InspectDir performs security validation, file classification, and metadata extraction on a local model directory.
func InspectDir(
	root string,
	artifactType modeldockv1alpha1.ArtifactType,
	opts InspectOptions,
) (*InspectionResult, error) {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("resolve model directory %q: %w", root, err)
	}
	info, err := os.Stat(realRoot)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%q is not a directory", root)
	}

	res := &InspectionResult{
		ServingProfile: &modeldockv1alpha1.ServingProfile{
			RecommendedEngine: defaultRecommendedEngine,
		},
	}

	err = filepath.WalkDir(realRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == realRoot {
			return nil
		}
		return inspectWalkEntry(realRoot, path, d, opts, res)
	})
	if err != nil {
		return nil, err
	}

	if len(res.WeightFiles) == 0 {
		return nil, errors.New("no valid weight files found in model directory")
	}

	// Verify model.safetensors.index.json completeness if present.
	if err := verifySafetensorsIndex(realRoot, res.WeightFiles); err != nil {
		return nil, err
	}

	// Parse metadata files to populate ServingProfile and LoRASpec.
	if err := PopulateMetadataFromDir(realRoot, artifactType, res); err != nil {
		return nil, err
	}
	return res, nil
}

func inspectWalkEntry(
	realRoot, path string,
	d fs.DirEntry,
	opts InspectOptions,
	res *InspectionResult,
) error {
	// Symlink escape defense.
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("cannot resolve path %q: %w", path, err)
	}
	relCheck, err := filepath.Rel(realRoot, resolved)
	if err != nil || strings.HasPrefix(relCheck, "..") || filepath.IsAbs(relCheck) {
		return fmt.Errorf("security violation: path %q escapes model root via symlink", path)
	}

	rel, err := filepath.Rel(realRoot, path)
	if err != nil {
		return err
	}
	relSlash := filepath.ToSlash(rel)

	if shouldSkipPath(relSlash, opts) {
		if opts.Strict {
			return fmt.Errorf("%q is a training state or excluded file; remove it or pass --include-training-states", relSlash)
		}
		if d.IsDir() {
			return filepath.SkipDir
		}
		return nil
	}
	if d.IsDir() {
		return nil
	}
	if len(opts.IncludePatterns) > 0 && !matchesAnyPattern(relSlash, opts.IncludePatterns) {
		if opts.Strict {
			return fmt.Errorf("%q does not match the include patterns", relSlash)
		}
		return nil
	}

	fi, err := os.Stat(resolved)
	if err != nil {
		return err
	}
	if fi.IsDir() {
		return nil
	}
	size := fi.Size()
	if !isWeightFile(relSlash) {
		res.ConfigFiles = append(res.ConfigFiles, ConfigFile{
			RelPath: relSlash,
			AbsPath: resolved,
			Size:    size,
		})
		res.TotalSizeBytes += size
		return nil
	}
	return recordWeightFile(relSlash, resolved, size, opts, res)
}

func shouldSkipPath(relSlash string, opts InspectOptions) bool {
	if !opts.IncludeTrainingStates && matchesAnyPattern(relSlash, defaultTrainingStateExcludes) {
		return true
	}
	return matchesAnyPattern(relSlash, opts.ExcludePatterns)
}

func recordWeightFile(
	relSlash, resolved string,
	size int64,
	opts InspectOptions,
	res *InspectionResult,
) error {
	if size == 0 {
		return fmt.Errorf("weight file %q is empty", relSlash)
	}
	if isUnsafePickleWeight(relSlash) {
		if !opts.AllowUnsafeFormats {
			return fmt.Errorf(
				"unsafe pickle weight format %q blocked (set allowUnsafeFormats=true to override)",
				relSlash,
			)
		}
		res.UnsafeSerialization = true
	}
	var hdrSize, totalParams int64
	var primaryDtype string
	if strings.HasSuffix(strings.ToLower(relSlash), ".safetensors") {
		hs, p, dt, err := InspectSafetensorsFile(resolved)
		if err != nil {
			return fmt.Errorf("invalid safetensors file %q: %w", relSlash, err)
		}
		hdrSize, totalParams, primaryDtype = hs, p, dt
	}
	res.WeightFiles = append(res.WeightFiles, WeightFile{
		RelPath:               relSlash,
		AbsPath:               resolved,
		Size:                  size,
		SafetensorsHeaderSize: hdrSize,
		TotalParams:           totalParams,
		PrimaryDtype:          primaryDtype,
	})
	res.WeightSizeBytes += size
	res.TotalSizeBytes += size
	return nil
}

const maxConfigFileBytes = 16 * 1024 * 1024

func readRegularFileWithin(dir, name string) ([]byte, error) {
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	target := filepath.Join(realDir, name)
	resolved, err := filepath.EvalSymlinks(target)
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(realDir, resolved)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return nil, fmt.Errorf("security violation: path %q escapes model root", name)
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, maxConfigFileBytes))
}

// PopulateMetadataFromDir parses config.json, tokenizer_config.json, adapter_config.json, and weight stats.
func PopulateMetadataFromDir(dir string, artifactType modeldockv1alpha1.ArtifactType, res *InspectionResult) error {
	if res.ServingProfile == nil {
		res.ServingProfile = &modeldockv1alpha1.ServingProfile{RecommendedEngine: defaultRecommendedEngine}
	}

	// Determine serialization format.
	res.ServingProfile.SerializationFormat = detectSerializationFormat(res.WeightFiles)

	// Read config.json if present.
	if raw, err := readRegularFileWithin(dir, "config.json"); err == nil {
		ParseModelConfigJSON(raw, res.ServingProfile)
	}

	// Read tokenizer_config.json or chat_template.jinja.
	if raw, err := readRegularFileWithin(dir, "tokenizer_config.json"); err == nil {
		var tok map[string]any
		if json.Unmarshal(raw, &tok) == nil {
			if ct, ok := tok["chat_template"]; ok && ct != nil && ct != "" {
				res.ServingProfile.HasChatTemplate = true
			}
			if hasAutoMap(tok) {
				res.ServingProfile.RequiresTrustRemoteCode = true
			}
		}
	}
	if _, err := readRegularFileWithin(dir, "chat_template.jinja"); err == nil {
		res.ServingProfile.HasChatTemplate = true
	}

	// Custom model/tokenizer Python modules in the model directory require trust_remote_code.
	if !res.ServingProfile.RequiresTrustRemoteCode && hasCustomPythonModule(dir, res.ConfigFiles) {
		res.ServingProfile.RequiresTrustRemoteCode = true
	}

	// Check LoRA adapter_config.json.
	if raw, err := readRegularFileWithin(dir, "adapter_config.json"); err == nil {
		lora, baseArch := ParseAdapterConfigJSON(raw)
		res.LoRASpec = lora
		if res.ServingProfile.Architecture == "" && baseArch != "" {
			res.ServingProfile.Architecture = baseArch
		}
	} else if artifactType == modeldockv1alpha1.ArtifactTypeLoRAAdapter {
		return errors.New("adapter_config.json is required for LoRAAdapter artifacts")
	}

	// Infer parameter size / precision / VRAM estimates from weight files if missing.
	FinalizeServingProfile(artifactType, res.WeightFiles, res.WeightSizeBytes, res.ServingProfile)
	return nil
}

// ParseModelConfigJSON extracts architecture, context length, precision, and trust_remote_code hints from config.json.
func ParseModelConfigJSON(raw []byte, sp *modeldockv1alpha1.ServingProfile) {
	var cfg map[string]any
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return
	}
	textCfg, _ := cfg["text_config"].(map[string]any)

	if archs, ok := cfg["architectures"].([]any); ok && len(archs) > 0 {
		if s, ok := archs[0].(string); ok {
			sp.Architecture = s
		}
	}
	if sp.Architecture == "" {
		if mt, ok := cfg["model_type"].(string); ok {
			sp.Architecture = mt
		}
	}
	if mpe := extractMaxPositionEmbeddings(cfg); mpe > 0 {
		sp.MaxPositionEmbeddings = mpe
	} else if mpe := extractMaxPositionEmbeddings(textCfg); mpe > 0 {
		sp.MaxPositionEmbeddings = mpe
	}
	if hasAutoMap(cfg) || hasAutoMap(textCfg) {
		sp.RequiresTrustRemoteCode = true
	}
	if p := extractConfigPrecision(cfg); p != "" {
		sp.Precision = p
	} else if p := extractConfigPrecision(textCfg); p != "" {
		sp.Precision = p
	}
	qcfg, ok := cfg["quantization_config"].(map[string]any)
	if !ok && textCfg != nil {
		qcfg, ok = textCfg["quantization_config"].(map[string]any)
	}
	if ok {
		if qm, ok := qcfg["quant_method"].(string); ok {
			bits, _ := qcfg["bits"].(float64)
			switch strings.ToLower(qm) {
			case "awq":
				sp.Precision = "INT4-AWQ"
			case "gptq":
				sp.Precision = "INT4-GPTQ"
			case "fp8":
				sp.Precision = precisionFP8
			default:
				if bits == 8 {
					sp.Precision = precisionINT8
				}
			}
		}
	}
	// Estimate parameter count from Transformer config if available.
	if sp.ParameterSize == "" {
		est := estimateParamsFromConfig(cfg)
		if est == 0 && textCfg != nil {
			est = estimateParamsFromConfig(textCfg)
		}
		if est > 0 {
			sp.ParameterSize = FormatParamCount(est)
		}
	}
}

func extractMaxPositionEmbeddings(cfg map[string]any) int32 {
	if cfg == nil {
		return 0
	}
	if mpe, ok := cfg["max_position_embeddings"].(float64); ok && mpe > 0 && mpe <= math.MaxInt32 {
		return int32(mpe)
	}
	return 0
}

func extractConfigPrecision(cfg map[string]any) string {
	if cfg == nil {
		return ""
	}
	for _, key := range []string{"torch_dtype", "dtype"} {
		if dtype, ok := cfg[key].(string); ok && strings.TrimSpace(dtype) != "" {
			if p := normalizePrecision(dtype); p != precisionUnknown {
				return p
			}
		}
	}
	return ""
}

func hasAutoMap(cfg map[string]any) bool {
	if cfg == nil {
		return false
	}
	v, ok := cfg["auto_map"]
	if !ok || v == nil {
		return false
	}
	if m, isMap := v.(map[string]any); isMap {
		return len(m) > 0
	}
	return true
}

func hasCustomPythonModule(dir string, configFiles []ConfigFile) bool {
	if len(configFiles) > 0 {
		for _, cf := range configFiles {
			if strings.HasSuffix(strings.ToLower(cf.RelPath), ".py") {
				return true
			}
		}
		return false
	}
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return false
	}
	entries, err := os.ReadDir(realDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name()), ".py") {
			continue
		}
		resolved, err := filepath.EvalSymlinks(filepath.Join(realDir, entry.Name()))
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(realDir, resolved)
		if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
			continue
		}
		if fi, err := os.Stat(resolved); err == nil && !fi.IsDir() {
			return true
		}
	}
	return false
}

// ParseAdapterConfigJSON parses PEFT adapter_config.json into LoRASpec.
func ParseAdapterConfigJSON(raw []byte) (*modeldockv1alpha1.LoRASpec, string) {
	var cfg struct {
		R                   int32    `json:"r"`
		LoraAlpha           int32    `json:"lora_alpha"`
		TargetModules       []string `json:"target_modules"`
		BaseModelNameOrPath string   `json:"base_model_name_or_path"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil || cfg.R <= 0 {
		return nil, ""
	}
	return &modeldockv1alpha1.LoRASpec{
		Rank:          cfg.R,
		Alpha:         cfg.LoraAlpha,
		TargetModules: cfg.TargetModules,
	}, cfg.BaseModelNameOrPath
}

// InspectSafetensorsFile validates a .safetensors header and returns (headerSize, totalParams, primaryDtype, err).
func InspectSafetensorsFile(path string) (int64, int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, "", err
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return 0, 0, "", err
	}
	if st.Size() < 8 {
		return 0, 0, "", fmt.Errorf("safetensors file too small (%d bytes)", st.Size())
	}

	var lenBuf [8]byte
	if _, err := io.ReadFull(f, lenBuf[:]); err != nil {
		return 0, 0, "", fmt.Errorf("read safetensors header length: %w", err)
	}
	headerLen := binary.LittleEndian.Uint64(lenBuf[:])
	if headerLen == 0 || headerLen > 64*1024*1024 || headerLen > uint64(st.Size()-8) {
		return 0, 0, "", fmt.Errorf("implausible safetensors header length %d", headerLen)
	}
	hdrBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(f, hdrBytes); err != nil {
		return 0, 0, "", fmt.Errorf("read safetensors header JSON: %w", err)
	}

	dec := json.NewDecoder(bytes.NewReader(hdrBytes))
	tok, err := dec.Token()
	if err != nil {
		return 0, 0, "", fmt.Errorf("parse safetensors header JSON: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return 0, 0, "", errors.New("parse safetensors header JSON: expected object")
	}

	var totalParams int64
	dtypeCounts := map[string]int64{}
	var tm struct {
		DType string  `json:"dtype"`
		Shape []int64 `json:"shape"`
	}
	var discard json.RawMessage
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return 0, 0, "", fmt.Errorf("parse safetensors header JSON: %w", err)
		}
		name, ok := keyTok.(string)
		if !ok {
			return 0, 0, "", errors.New("parse safetensors header JSON: expected string key")
		}
		if name == "__metadata__" {
			if err := dec.Decode(&discard); err != nil {
				return 0, 0, "", fmt.Errorf("parse safetensors header JSON: %w", err)
			}
			continue
		}
		tm.DType = ""
		tm.Shape = tm.Shape[:0]
		if err := dec.Decode(&tm); err != nil {
			continue
		}
		elems := int64(1)
		validShape := len(tm.Shape) > 0
		for _, dim := range tm.Shape {
			if dim < 0 {
				validShape = false
				break
			}
			if dim > 0 && elems > math.MaxInt64/dim {
				return 0, 0, "", fmt.Errorf("safetensors tensor %q shape overflows int64", name)
			}
			elems *= dim
		}
		if !validShape {
			elems = 0
		}
		totalParams += elems
		if tm.DType != "" {
			dtypeCounts[tm.DType] += elems
		}
	}
	if _, err := dec.Token(); err != nil {
		return 0, 0, "", fmt.Errorf("parse safetensors header JSON: %w", err)
	}

	primaryDtype := ""
	var maxCount int64
	for dt, c := range dtypeCounts {
		if c > maxCount {
			maxCount = c
			primaryDtype = dt
		}
	}
	return int64(headerLen), totalParams, primaryDtype, nil
}

// FinalizeServingProfile fills precision, parameter size, VRAM estimate, and TP recommendation.
func FinalizeServingProfile(
	artifactType modeldockv1alpha1.ArtifactType,
	weights []WeightFile,
	weightBytes int64,
	sp *modeldockv1alpha1.ServingProfile,
) {
	if sp.RecommendedEngine == "" {
		sp.RecommendedEngine = defaultRecommendedEngine
	}
	if sp.SerializationFormat == "" {
		sp.SerializationFormat = detectSerializationFormat(weights)
	}
	var totalParams int64
	var primaryDtype string
	for _, w := range weights {
		if w.TotalParams > 0 || w.PrimaryDtype != "" {
			totalParams += w.TotalParams
			if primaryDtype == "" && w.PrimaryDtype != "" {
				primaryDtype = w.PrimaryDtype
			}
			continue
		}
		if w.AbsPath != "" && strings.HasSuffix(strings.ToLower(w.RelPath), ".safetensors") {
			_, p, dt, err := InspectSafetensorsFile(w.AbsPath)
			if err == nil {
				totalParams += p
				if primaryDtype == "" && dt != "" {
					primaryDtype = dt
				}
			}
		}
	}
	if sp.Precision == "" && primaryDtype != "" {
		sp.Precision = normalizePrecision(primaryDtype)
	}
	if sp.Precision == "" {
		sp.Precision = precisionUnknown
	}
	if sp.ParameterSize == "" && totalParams > 0 {
		sp.ParameterSize = FormatParamCount(totalParams)
	}

	if artifactType == modeldockv1alpha1.ArtifactTypeLoRAAdapter {
		vram := max(int32(math.Ceil(float64(weightBytes)/(1024*1024*1024)))+1, 1)
		if sp.MinVRAMGiB == 0 {
			sp.MinVRAMGiB = vram
		}
		return
	}

	if sp.MinVRAMGiB == 0 {
		weightGiB := float64(weightBytes) / (1024 * 1024 * 1024)
		// Add ~15% KV cache & activation headroom, minimum 1 GiB.
		est := max(int32(math.Ceil(weightGiB*1.15)), 1)
		sp.MinVRAMGiB = est
	}
	if sp.RecommendedTensorParallel == 0 {
		switch {
		case sp.MinVRAMGiB <= 70:
			sp.RecommendedTensorParallel = 1
		case sp.MinVRAMGiB <= 140:
			sp.RecommendedTensorParallel = 2
		case sp.MinVRAMGiB <= 280:
			sp.RecommendedTensorParallel = 4
		default:
			sp.RecommendedTensorParallel = 8
		}
	}
}

func verifySafetensorsIndex(root string, weights []WeightFile) error {
	raw, err := readRegularFileWithin(root, "model.safetensors.index.json")
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var idx struct {
		WeightMap map[string]string `json:"weight_map"`
	}
	if err := json.Unmarshal(raw, &idx); err != nil {
		return fmt.Errorf("invalid model.safetensors.index.json: %w", err)
	}
	present := make(map[string]struct{}, len(weights))
	for _, w := range weights {
		present[w.RelPath] = struct{}{}
	}
	for tensorName, shard := range idx.WeightMap {
		cleanShard := filepath.ToSlash(filepath.Clean(shard))
		if _, ok := present[cleanShard]; !ok {
			return fmt.Errorf("model.safetensors.index.json references missing shard %q (for tensor %s)", cleanShard, tensorName)
		}
	}
	return nil
}

func detectSerializationFormat(weights []WeightFile) string {
	for _, w := range weights {
		low := strings.ToLower(w.RelPath)
		switch {
		case strings.HasSuffix(low, ".safetensors"):
			return "safetensors"
		case strings.HasSuffix(low, ".gguf"):
			return "gguf"
		case strings.HasSuffix(low, ".bin"), strings.HasSuffix(low, ".pt"), strings.HasSuffix(low, ".pth"):
			return "pytorch-bin"
		}
	}
	return "unknown"
}

// IsWeightFile reports whether rel names a weight file by extension.
func IsWeightFile(rel string) bool { return isWeightFile(rel) }

func isWeightFile(rel string) bool {
	low := strings.ToLower(rel)
	for _, ext := range []string{".safetensors", ".gguf", ".bin", ".pt", ".pth", ".ckpt", ".pkl"} {
		if strings.HasSuffix(low, ext) {
			return true
		}
	}
	return false
}

func isUnsafePickleWeight(rel string) bool {
	low := strings.ToLower(rel)
	for _, ext := range []string{".bin", ".pt", ".pth", ".ckpt", ".pkl"} {
		if strings.HasSuffix(low, ext) {
			return true
		}
	}
	return false
}

func normalizePrecision(s string) string {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "BF16", "BFLOAT16":
		return "BF16"
	case "F16", "FP16", "FLOAT16":
		return "FP16"
	case "F32", "FP32", "FLOAT32":
		return "FP32"
	case "F8_E4M3", "F8_E5M2", precisionFP8, "FLOAT8_E4M3FN":
		return precisionFP8
	case "I8", precisionINT8:
		return precisionINT8
	default:
		return precisionUnknown
	}
}

func estimateParamsFromConfig(cfg map[string]any) int64 {
	if cfg == nil {
		return 0
	}
	h, _ := cfg["hidden_size"].(float64)
	l, _ := cfg["num_hidden_layers"].(float64)
	v, _ := cfg["vocab_size"].(float64)
	inter, _ := cfg["intermediate_size"].(float64)
	if h <= 0 || l <= 0 {
		return 0
	}
	numExperts := extractFirstPositiveFloat(cfg, "num_experts", "n_routed_experts", "num_local_experts")
	var ffn float64
	if numExperts > 0 {
		moeInter, _ := cfg["moe_intermediate_size"].(float64)
		if moeInter <= 0 {
			if inter > 0 {
				moeInter = inter
			} else {
				moeInter = 4 * h
			}
		}
		sharedInter, _ := cfg["shared_expert_intermediate_size"].(float64)
		ffn = numExperts*3*h*moeInter + 3*h*sharedInter
	} else {
		if inter <= 0 {
			inter = 4 * h
		}
		ffn = 3 * h * inter
	}
	// Rough Transformer parameter count: embed + L * (4*h^2 + ffn)
	total := v*h + l*(4*h*h+ffn)
	return int64(total)
}

func extractFirstPositiveFloat(cfg map[string]any, keys ...string) float64 {
	for _, k := range keys {
		if v, ok := cfg[k].(float64); ok && v > 0 {
			return v
		}
	}
	return 0
}

// FormatParamCount renders an integer parameter count like "7B", "32B", or "150M".
func FormatParamCount(n int64) string {
	switch {
	case n >= 1_000_000_000:
		val := float64(n) / 1_000_000_000
		if math.Abs(val-math.Round(val)) < 0.1 {
			return fmt.Sprintf("%.0fB", math.Round(val))
		}
		return fmt.Sprintf("%.1fB", val)
	case n >= 1_000_000:
		return fmt.Sprintf("%.0fM", math.Round(float64(n)/1_000_000))
	case n >= 1_000:
		return fmt.Sprintf("%.0fK", math.Round(float64(n)/1_000))
	default:
		return fmt.Sprintf("%d", n)
	}
}

func matchesAnyPattern(relSlash string, patterns []string) bool {
	base := filepath.Base(relSlash)
	for _, pat := range patterns {
		pat = filepath.ToSlash(strings.TrimSpace(pat))
		if pat == "" {
			continue
		}
		if prefix, ok := strings.CutSuffix(pat, "/**"); ok {
			if relSlash == prefix || strings.HasPrefix(relSlash, prefix+"/") {
				return true
			}
		}
		if ok, _ := filepath.Match(pat, relSlash); ok {
			return true
		}
		if ok, _ := filepath.Match(pat, base); ok {
			return true
		}
	}
	return false
}
