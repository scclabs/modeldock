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

package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/controller"
	"github.com/scclabs/modeldock/internal/metrics"
	"github.com/scclabs/modeldock/internal/selection"
	webhookv1 "github.com/scclabs/modeldock/internal/webhook/v1"
	webhookv1alpha1 "github.com/scclabs/modeldock/internal/webhook/v1alpha1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(modeldockv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

type options struct {
	metricsAddr, probeAddr           string
	webhookCertPath                  string
	webhookPort                      int
	enableLeaderElection             bool
	secureMetrics, enableHTTP2       bool
	excludedNamespaces               string
	certRotation                     bool
	certSecret, certServiceName      string
	mutatingWebhook, validatingHooks string
	kubeAPIQPS                       float64
	kubeAPIBurst                     int
	poolConcurrency                  int
	modelConcurrency                 int
	publishImage                     string
	syncNamespace                    string
	maxConcurrentSyncsPerPool        int
}

func main() {
	var o options
	flag.StringVar(&o.metricsAddr, "metrics-bind-address", "0",
		"The address the metrics endpoint binds to. Use :8443 for HTTPS or :8080 for HTTP, or 0 to disable.")
	flag.StringVar(&o.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&o.enableLeaderElection, "leader-elect", false, "Enable leader election for the controllers.")
	flag.BoolVar(&o.secureMetrics, "metrics-secure", true, "Serve metrics over HTTPS with authn/authz.")
	flag.BoolVar(&o.enableHTTP2, "enable-http2", false, "Enable HTTP/2 for the metrics and webhook servers.")
	flag.StringVar(&o.webhookCertPath, "webhook-cert-path", "/tmp/k8s-webhook-server/serving-certs",
		"Directory holding the webhook tls.crt and tls.key.")
	flag.IntVar(&o.webhookPort, "webhook-port", 9443, "Port the webhook server listens on.")
	flag.StringVar(&o.excludedNamespaces, "excluded-namespaces", "kube-system,kube-public,kube-node-lease",
		"Comma separated namespaces that pools are never projected into.")
	flag.BoolVar(&o.certRotation, "cert-rotation", true,
		"Generate and rotate the webhook certificate and inject caBundle (disable when using cert-manager).")
	flag.StringVar(&o.certSecret, "cert-secret", "modeldock-webhook-cert", "Secret holding the rotated certificate.")
	flag.StringVar(&o.certServiceName, "cert-service-name", "modeldock-webhook", "Service fronting the webhook.")
	flag.StringVar(&o.mutatingWebhook, "mutating-webhook-configuration", "modeldock-mutating",
		"MutatingWebhookConfiguration to inject the CA into.")
	flag.StringVar(&o.validatingHooks, "validating-webhook-configuration", "modeldock-validating",
		"ValidatingWebhookConfiguration to inject the CA into.")
	flag.Float64Var(&o.kubeAPIQPS, "kube-api-qps", 100, "QPS limit for Kubernetes API requests.")
	flag.IntVar(&o.kubeAPIBurst, "kube-api-burst", 200, "Burst limit for Kubernetes API requests.")
	flag.IntVar(&o.poolConcurrency, "pool-concurrency", 2, "Max concurrent reconciles for ClusterModelPool.")
	flag.IntVar(&o.modelConcurrency, "model-concurrency", 4, "Max concurrent reconciles for ClusterModel and Model.")
	flag.StringVar(&o.publishImage, "publish-image", os.Getenv("MODELDOCK_PUBLISH_IMAGE"),
		"Default container image for ModelSyncJob and ModelWarmup Jobs.")
	flag.StringVar(&o.syncNamespace, "sync-namespace", os.Getenv("POD_NAMESPACE"),
		"Namespace allowed to run ModelSyncJobs (empty allows all namespaces).")
	flag.IntVar(&o.maxConcurrentSyncsPerPool, "max-concurrent-syncs-per-pool", 2,
		"Maximum concurrent running ModelSyncJobs per ClusterModelPool.")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	if err := run(o); err != nil {
		setupLog.Error(err, "Manager exited with error")
		os.Exit(1)
	}
}

func run(o options) error {
	var tlsOpts []func(*tls.Config)
	if !o.enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) { c.NextProtos = []string{"http/1.1"} })
	}
	excluded := selection.NewExcluded(splitList(o.excludedNamespaces))
	webhooksEnabled := os.Getenv("ENABLE_WEBHOOKS") != "false"

	metricsOpts := metricsserver.Options{BindAddress: o.metricsAddr, SecureServing: o.secureMetrics, TLSOpts: tlsOpts}
	if o.secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	cfg := ctrl.GetConfigOrDie()
	if o.kubeAPIQPS > 0 {
		cfg.QPS = float32(o.kubeAPIQPS)
	}
	if o.kubeAPIBurst > 0 {
		cfg.Burst = o.kubeAPIBurst
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsOpts,
		WebhookServer: webhook.NewServer(webhook.Options{
			Port: o.webhookPort, CertDir: o.webhookCertPath, TLSOpts: tlsOpts,
		}),
		HealthProbeBindAddress: o.probeAddr,
		LeaderElection:         o.enableLeaderElection,
		LeaderElectionID:       "modeldock.scclabs.dev",
		Cache:                  controller.CacheOptions(),
	})
	if err != nil {
		return fmt.Errorf("create manager: %w", err)
	}

	ctx := ctrl.SetupSignalHandler()
	if err := controller.IndexFields(ctx, mgr); err != nil {
		return fmt.Errorf("index fields: %w", err)
	}
	if err := (&controller.ClusterModelPoolReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                mgr.GetEventRecorder("modeldock-controller"),
		Excluded:                excluded,
		MaxConcurrentReconciles: o.poolConcurrency,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup clustermodelpool controller: %w", err)
	}
	usageTracker := controller.NewUsageTracker()
	warmupIndex := controller.NewWarmupIndex()
	if err := warmupIndex.Attach(ctx, mgr.GetCache()); err != nil {
		return fmt.Errorf("attach warmup index: %w", err)
	}

	if err := (&controller.ClusterModelReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		Usage:                   usageTracker,
		MaxConcurrentReconciles: o.modelConcurrency,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup clustermodel controller: %w", err)
	}
	if err := (&controller.ModelReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		Usage:                   usageTracker,
		MaxConcurrentReconciles: o.modelConcurrency,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup model controller: %w", err)
	}
	if err := (&controller.ModelSyncJobReconciler{
		Client:               mgr.GetClient(),
		Scheme:               mgr.GetScheme(),
		DefaultImage:         o.publishImage,
		SyncNamespace:        o.syncNamespace,
		MaxConcurrentPerPool: o.maxConcurrentSyncsPerPool,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup modelsyncjob controller: %w", err)
	}
	if err := (&controller.ModelWarmupReconciler{
		Client:       mgr.GetClient(),
		Scheme:       mgr.GetScheme(),
		DefaultImage: o.publishImage,
		WarmupIndex:  warmupIndex,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup modelwarmup controller: %w", err)
	}

	certsReady := make(chan struct{})
	if webhooksEnabled && o.certRotation {
		ns := os.Getenv("POD_NAMESPACE")
		if ns == "" {
			return fmt.Errorf("POD_NAMESPACE must be set when --cert-rotation is enabled")
		}
		if err := rotator.AddRotator(mgr, &rotator.CertRotator{
			SecretKey:      types.NamespacedName{Namespace: ns, Name: o.certSecret},
			CertDir:        o.webhookCertPath,
			CAName:         "modeldock-ca",
			CAOrganization: "scclabs",
			DNSName:        fmt.Sprintf("%s.%s.svc", o.certServiceName, ns),
			ExtraDNSNames:  []string{fmt.Sprintf("%s.%s.svc.cluster.local", o.certServiceName, ns)},
			IsReady:        certsReady,
			Webhooks: []rotator.WebhookInfo{
				{Name: o.mutatingWebhook, Type: rotator.Mutating},
				{Name: o.validatingHooks, Type: rotator.Validating},
			},
			// Every replica serves webhooks, so every replica needs certificates.
			RequireLeaderElection: false,
		}); err != nil {
			return fmt.Errorf("add cert rotator: %w", err)
		}
	} else {
		close(certsReady)
	}

	if webhooksEnabled {
		// The webhook server reads its certificate at start, so webhooks are
		// registered (which starts the server) only once certificates exist.
		go func() {
			<-certsReady
			if err := setupWebhooks(mgr, excluded, o.syncNamespace, warmupIndex.Lookup); err != nil {
				setupLog.Error(err, "Failed to set up webhooks")
				os.Exit(1)
			}
			setupLog.Info("Webhooks registered")
			_ = metrics.ObserveCertExpiry(o.webhookCertPath, o.certSecret)
			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					_ = metrics.ObserveCertExpiry(o.webhookCertPath, o.certSecret)
				}
			}
		}()
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("add healthz: %w", err)
	}
	ready := healthz.Ping
	if webhooksEnabled {
		ready = func(r *http.Request) error {
			select {
			case <-certsReady:
				return mgr.GetWebhookServer().StartedChecker()(r)
			default:
				return fmt.Errorf("webhook certificates are not ready")
			}
		}
	}
	if err := mgr.AddReadyzCheck("readyz", ready); err != nil {
		return fmt.Errorf("add readyz: %w", err)
	}

	setupLog.Info("Starting manager", "excludedNamespaces", o.excludedNamespaces)
	return mgr.Start(ctx)
}

func setupWebhooks(
	mgr ctrl.Manager,
	excluded selection.Excluded,
	syncNamespace string,
	warmupLookup func(model, version string) (string, bool),
) error {
	if err := webhookv1alpha1.SetupClusterModelPoolWebhookWithManager(mgr); err != nil {
		return fmt.Errorf("setup pool webhook: %w", err)
	}
	if err := webhookv1alpha1.SetupClusterModelWebhookWithManager(mgr); err != nil {
		return fmt.Errorf("setup clustermodel webhook: %w", err)
	}
	if err := webhookv1alpha1.SetupModelWebhookWithManager(mgr, excluded); err != nil {
		return fmt.Errorf("setup model webhook: %w", err)
	}
	if err := webhookv1alpha1.SetupModelSyncJobWebhookWithManager(mgr, syncNamespace); err != nil {
		return fmt.Errorf("setup modelsyncjob webhook: %w", err)
	}
	if err := webhookv1alpha1.SetupModelWarmupWebhookWithManager(mgr, excluded); err != nil {
		return fmt.Errorf("setup modelwarmup webhook: %w", err)
	}
	if err := webhookv1.SetupPodWebhookWithManager(mgr, excluded, warmupLookup); err != nil {
		return fmt.Errorf("setup pod webhook: %w", err)
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
