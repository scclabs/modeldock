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

package naming

import (
	"strings"
	"testing"
)

func TestPVNameFitsSubdomain(t *testing.T) {
	short := PVName("public-main", "ws-alpha")
	if short != "pv-modeldock-public-main-ws-alpha" {
		t.Fatalf("unexpected name %q", short)
	}
	long := PVName(strings.Repeat("p", 48), strings.Repeat("n", 63)+strings.Repeat("x", 200))
	if len(long) > 253 {
		t.Fatalf("name too long: %d", len(long))
	}
	if long == PVName(strings.Repeat("p", 48), strings.Repeat("n", 63)+strings.Repeat("y", 200)) {
		t.Fatal("hash suffix does not disambiguate")
	}
}

func TestVolumeHandle(t *testing.T) {
	if got := VolumeHandle("modeldock-{pool}-{namespace}", "p", "ns"); got != "modeldock-p-ns" {
		t.Fatalf("got %q", got)
	}
	if !UnknownPlaceholder("x-{namespace}-{foo}") || UnknownPlaceholder("{pool}/{namespace}") {
		t.Fatal("placeholder detection is wrong")
	}
}

func TestEnvNames(t *testing.T) {
	if got := ModelEnv("qwen3-8b"); got != "MODEL_QWEN3_8B_DIR" {
		t.Fatalf("got %q", got)
	}
	if got := PoolEnv("public-main"); got != "MODELDOCK_POOL_PUBLIC_MAIN_DIR" {
		t.Fatalf("got %q", got)
	}
}
