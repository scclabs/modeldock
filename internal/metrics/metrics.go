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

// Package metrics registers and exposes modeldock Prometheus metrics.
package metrics

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	labelPool  = "pool"
	labelKind  = "kind"
	labelModel = "model"
)

var (
	// PoolProjectedNamespaces tracks Bound shadow PVCs per pool.
	PoolProjectedNamespaces = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_pool_projected_namespaces",
		Help: "Number of namespaces with a Bound shadow PVC for the pool.",
	}, []string{labelPool})

	// PoolFailedNamespaces tracks namespaces where projection failed per pool.
	PoolFailedNamespaces = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_pool_failed_namespaces",
		Help: "Number of namespaces where pool projection failed.",
	}, []string{labelPool})

	// PoolReady reports 1 when the pool Ready condition is True, 0 otherwise.
	PoolReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_pool_ready",
		Help: "Whether the ClusterModelPool Ready condition is True (1) or False (0).",
	}, []string{labelPool})

	// ModelVersions counts model versions by kind, pool, category, artifact_type, and state.
	ModelVersions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_model_versions",
		Help: "Number of versions declared on a model by state.",
	}, []string{labelKind, labelModel, labelPool, "state"})

	// ModelActivePods tracks non-terminated pods mounting each model version.
	ModelActivePods = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_model_active_pods",
		Help: "Number of active pods currently mounting a model version.",
	}, []string{labelKind, labelModel, "version"})

	// WebhookRequestsTotal counts admission webhook decisions.
	WebhookRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "modeldock_webhook_requests_total",
		Help: "Total admission webhook requests processed by result and reason.",
	}, []string{"webhook", "result", "reason"})

	// WebhookDurationSeconds observes admission webhook latency.
	WebhookDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "modeldock_webhook_duration_seconds",
		Help:    "Duration of admission webhook handling in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"webhook"})

	// ModelMountInjectionsTotal counts successful model mounts injected into pods.
	ModelMountInjectionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "modeldock_model_mount_injections_total",
		Help: "Total number of model mounts injected into pods.",
	}, []string{labelPool, labelKind, labelModel, "version"})

	// CertExpiryTimestampSeconds reports the NotAfter Unix timestamp of the webhook TLS cert.
	CertExpiryTimestampSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "modeldock_cert_expiry_timestamp_seconds",
		Help: "Unix timestamp when the webhook TLS certificate expires.",
	}, []string{"secret"})
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		PoolProjectedNamespaces,
		PoolFailedNamespaces,
		PoolReady,
		ModelVersions,
		ModelActivePods,
		WebhookRequestsTotal,
		WebhookDurationSeconds,
		ModelMountInjectionsTotal,
		CertExpiryTimestampSeconds,
	)
}

// DeletePoolMetrics removes per-pool gauge series when a pool is deleted.
func DeletePoolMetrics(pool string) {
	PoolProjectedNamespaces.DeleteLabelValues(pool)
	PoolFailedNamespaces.DeleteLabelValues(pool)
	PoolReady.DeleteLabelValues(pool)
}

// DeleteModelMetrics removes per-model gauge series when a model is deleted.
func DeleteModelMetrics(kind, model string) {
	ModelVersions.DeletePartialMatch(prometheus.Labels{labelKind: kind, labelModel: model})
	ModelActivePods.DeletePartialMatch(prometheus.Labels{labelKind: kind, labelModel: model})
}

// ObserveCertExpiry reads tls.crt from certDir and updates CertExpiryTimestampSeconds.
func ObserveCertExpiry(certDir, secretName string) error {
	data, err := os.ReadFile(filepath.Join(certDir, "tls.crt"))
	if err != nil {
		return err
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return err
	}
	CertExpiryTimestampSeconds.WithLabelValues(secretName).Set(float64(cert.NotAfter.Unix()))
	return nil
}
