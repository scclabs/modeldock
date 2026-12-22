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

// Package mounts parses and validates the pod mount annotation.
package mounts

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// MaxRequests bounds the size of one annotation.
const MaxRequests = 64

// MaxAnnotationBytes bounds the raw annotation byte length to prevent parser DoS.
const MaxAnnotationBytes = 64 * 1024

// systemPaths may never be shadowed by a model mount (nor any subpath beneath them, except "/").
var systemPaths = []string{
	"/bin", "/sbin", "/usr", "/etc", "/lib", "/lib64",
	"/proc", "/sys", "/dev", "/run", "/var/run",
}

// Parse decodes and statically validates the annotation value.
func Parse(raw string) ([]modeldockv1alpha1.MountRequest, error) {
	if len(raw) > MaxAnnotationBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", modeldockv1alpha1.AnnotationMounts, MaxAnnotationBytes)
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var reqs []modeldockv1alpha1.MountRequest
	if err := dec.Decode(&reqs); err != nil {
		return nil, fmt.Errorf("%s must be a JSON array of mount requests: %w", modeldockv1alpha1.AnnotationMounts, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s must contain a single JSON array without trailing data", modeldockv1alpha1.AnnotationMounts)
	}
	if len(reqs) == 0 {
		return nil, fmt.Errorf("%s is empty", modeldockv1alpha1.AnnotationMounts)
	}
	if len(reqs) > MaxRequests {
		return nil, fmt.Errorf("%s has %d entries, at most %d are allowed", modeldockv1alpha1.AnnotationMounts, len(reqs), MaxRequests)
	}
	for i := range reqs {
		if err := Validate(&reqs[i]); err != nil {
			return nil, fmt.Errorf("mount %d: %w", i, err)
		}
	}
	return reqs, nil
}

// Validate checks one request and defaults its kind.
func Validate(r *modeldockv1alpha1.MountRequest) error {
	if r.Kind == "" {
		r.Kind = modeldockv1alpha1.MountKindClusterModel
	}
	switch {
	case r.Name != "" && r.Pool != "":
		return errors.New("name and pool are mutually exclusive")
	case r.Name == "" && r.Pool == "":
		return errors.New("one of name or pool is required")
	case r.Pool != "" && r.Version != "":
		return errors.New("version cannot be combined with pool")
	}
	if r.Kind != modeldockv1alpha1.MountKindClusterModel && r.Kind != modeldockv1alpha1.MountKindModel {
		return fmt.Errorf("kind %q is not supported; use %s or %s", r.Kind, modeldockv1alpha1.MountKindClusterModel, modeldockv1alpha1.MountKindModel)
	}
	if r.Pool != "" && r.Kind == modeldockv1alpha1.MountKindModel {
		return errors.New("pool cannot be combined with kind Model")
	}
	if r.Name != "" && strings.ContainsAny(r.Name, "/\\\x00") {
		return fmt.Errorf("name %q contains a forbidden character", r.Name)
	}
	if r.Pool != "" && r.Pool != modeldockv1alpha1.PoolWildcard && strings.ContainsAny(r.Pool, "/\\\x00") {
		return fmt.Errorf("pool %q contains a forbidden character", r.Pool)
	}
	if r.Version == modeldockv1alpha1.ReservedVersionCurrent {
		return fmt.Errorf("version %q is reserved; pin an explicit version", r.Version)
	}
	if r.Version != "" && (strings.ContainsAny(r.Version, "/\\\x00") || r.Version == "." || r.Version == "..") {
		return fmt.Errorf("version %q contains a forbidden character", r.Version)
	}
	if len(r.ContainerNames) > 0 {
		seen := make(map[string]struct{}, len(r.ContainerNames))
		for _, c := range r.ContainerNames {
			if c == "" {
				return errors.New("containerNames cannot contain an empty name")
			}
			if _, dup := seen[c]; dup {
				return fmt.Errorf("containerNames contains duplicate %q", c)
			}
			seen[c] = struct{}{}
		}
	}
	return ValidateMountPath(r.MountPath)
}

// ValidateMountPath rejects relative, unclean and system paths.
func ValidateMountPath(p string) error {
	switch {
	case p == "":
		return errors.New("mountPath is required")
	case !strings.HasPrefix(p, "/"):
		return fmt.Errorf("mountPath %q must be absolute", p)
	case path.Clean(p) != p:
		return fmt.Errorf("mountPath %q is not clean", p)
	case strings.ContainsAny(p, "\x00\\:"):
		return fmt.Errorf("mountPath %q contains a forbidden character", p)
	case p == "/":
		return fmt.Errorf("mountPath %q would shadow a system directory", p)
	}
	for _, sys := range systemPaths {
		if Overlap(p, sys) {
			return fmt.Errorf("mountPath %q would shadow a system directory", p)
		}
	}
	return nil
}

// ValidateSubPath rejects empty, absolute, unclean, or traversing subPaths.
func ValidateSubPath(sub string) error {
	if sub == "" {
		return errors.New("subPath is empty")
	}
	if strings.HasPrefix(sub, "/") || strings.ContainsAny(sub, "\\\x00") {
		return fmt.Errorf("subPath %q is invalid", sub)
	}
	if path.Clean(sub) != sub {
		return fmt.Errorf("subPath %q is not clean", sub)
	}
	for seg := range strings.SplitSeq(sub, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("subPath %q contains traversal segment", sub)
		}
	}
	return nil
}

// Overlap reports whether two clean absolute paths are equal or nested.
func Overlap(a, b string) bool {
	if a == b {
		return true
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return a == "/" || strings.HasPrefix(b, a+"/")
}
