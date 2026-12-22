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

package controller

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"

	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

// WarmupIndex provides a lock-free O(1) lookup from "model/version" to the
// warmed node label key for the Pod mutating webhook hot path.
type WarmupIndex struct {
	mu   sync.Mutex
	snap atomic.Pointer[map[string]string]
}

// NewWarmupIndex creates an initialized empty WarmupIndex.
func NewWarmupIndex() *WarmupIndex {
	idx := &WarmupIndex{}
	empty := map[string]string{}
	idx.snap.Store(&empty)
	return idx
}

// Lookup returns the node label key for model/version in O(1) with zero locks and zero allocs.
func (w *WarmupIndex) Lookup(model, version string) (string, bool) {
	if w == nil {
		return "", false
	}
	m := w.snap.Load()
	if m == nil || len(*m) == 0 {
		return "", false
	}
	k, ok := (*m)[model+"/"+version]
	return k, ok
}

// Set records or updates the node label key for model/version.
func (w *WarmupIndex) Set(model, version, labelKey string) {
	if w == nil {
		return
	}
	key := model + "/" + version
	w.mu.Lock()
	defer w.mu.Unlock()
	cur := *w.snap.Load()
	if cur[key] == labelKey {
		return
	}
	next := make(map[string]string, len(cur)+1)
	maps.Copy(next, cur)
	next[key] = labelKey
	w.snap.Store(&next)
}

// Delete removes model/version from the warmup index.
func (w *WarmupIndex) Delete(model, version string) {
	if w == nil {
		return
	}
	key := model + "/" + version
	w.mu.Lock()
	defer w.mu.Unlock()
	cur := *w.snap.Load()
	if _, ok := cur[key]; !ok {
		return
	}
	next := make(map[string]string, len(cur))
	maps.Copy(next, cur)
	delete(next, key)
	w.snap.Store(&next)
}

// Attach subscribes WarmupIndex to the Manager's ModelWarmup informer so that
// every replica (leader and followers serving webhooks) maintains an up-to-date
// lock-free O(1) snapshot.
func (w *WarmupIndex) Attach(ctx context.Context, c cache.Cache) error {
	inf, err := c.GetInformer(ctx, &modeldockv1alpha1.ModelWarmup{})
	if err != nil {
		return err
	}
	update := func(obj any) {
		wu, ok := obj.(*modeldockv1alpha1.ModelWarmup)
		if !ok {
			return
		}
		if wu.DeletionTimestamp.IsZero() && wu.Status.WarmedNodes > 0 && wu.Status.NodeLabelKey != "" {
			w.Set(wu.Spec.ModelRef.Name, wu.Spec.ModelRef.Version, wu.Status.NodeLabelKey)
		} else {
			w.Delete(wu.Spec.ModelRef.Name, wu.Spec.ModelRef.Version)
		}
	}
	_, err = inf.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    update,
		UpdateFunc: func(_, newObj any) { update(newObj) },
		DeleteFunc: func(obj any) {
			if d, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = d.Obj
			}
			if wu, ok := obj.(*modeldockv1alpha1.ModelWarmup); ok {
				w.Delete(wu.Spec.ModelRef.Name, wu.Spec.ModelRef.Version)
			}
		},
	})
	return err
}
