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

// Command kubectl-modeldock is a kubectl plugin for inspecting models,
// tracking pod usage, generating mount annotations and diagnosing pools.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
)

const usage = `Usage:
  kubectl modeldock list          [--pool POOL] [--category CAT] [--ready-only] [-n NS]
  kubectl modeldock describe      <model>[:version] [-n NS]
  kubectl modeldock usage         <model>[:version] [-n NS]
  kubectl modeldock mount-snippet <model>[:version] [--mount-path /models/base]
                                 [--lora NAME[:V]] [--inject-serving-env] [--kind ClusterModel|Model]
  kubectl modeldock doctor        [pool]
`

func main() {
	if len(os.Args) < 2 || os.Args[1] == "-h" || os.Args[1] == "--help" || os.Args[1] == "help" {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	var (
		pool, category, ns, mountPath, lora, kind string
		readyOnly, injectServingEnv               bool
	)
	fs.StringVar(&pool, "pool", "", "filter by ClusterModelPool name")
	fs.StringVar(&category, "category", "", "filter by category")
	fs.BoolVar(&readyOnly, "ready-only", false, "only show models with Ready versions")
	fs.StringVar(&ns, "n", "", "namespace (for namespaced Model or usage filter)")
	fs.StringVar(&mountPath, "mount-path", "/models/base", "mountPath for mount-snippet")
	fs.StringVar(&lora, "lora", "", "optional LoRA adapter name[:version] for mount-snippet")
	fs.BoolVar(&injectServingEnv, "inject-serving-env", false, "enable injectServingEnv in mount-snippet")
	fs.StringVar(&kind, "kind", string(modeldockv1alpha1.MountKindClusterModel), "ClusterModel or Model")
	if err := fs.Parse(reorderFlags(args, fs)); err != nil {
		return err
	}

	if cmd == "mount-snippet" {
		return runMountSnippet(fs.Args(), kind, mountPath, lora, injectServingEnv)
	}

	cl, err := newClient()
	if err != nil {
		return err
	}
	switch cmd {
	case "list":
		return runList(ctx, cl, pool, category, ns, readyOnly)
	case "describe":
		return runDescribe(ctx, cl, fs.Args(), ns)
	case "usage":
		return runUsage(ctx, cl, fs.Args(), ns)
	case "doctor":
		return runDoctor(ctx, cl, fs.Args())
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func runList(ctx context.Context, cl client.Client, pool, category, ns string, readyOnly bool) error {
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	if ns != "" {
		list := &modeldockv1alpha1.ModelList{}
		if err := cl.List(ctx, list, client.InNamespace(ns)); err != nil {
			return err
		}
		_, _ = fmt.Fprintln(tw, "NAMESPACE\tNAME\tPOOL\tTYPE\tDEFAULT\tREADY\tCATEGORY")
		for i := range list.Items {
			m := &list.Items[i]
			if pool != "" && m.Spec.PoolRef != pool {
				continue
			}
			if category != "" && string(m.Spec.Category) != category {
				continue
			}
			if readyOnly && m.Status.ReadyVersions == 0 {
				continue
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
				m.Namespace, m.Name, m.Spec.PoolRef, m.EffectiveArtifactType(),
				m.Spec.DefaultVersion, m.Status.ReadyVersions, m.Spec.Category)
		}
		return tw.Flush()
	}

	list := &modeldockv1alpha1.ClusterModelList{}
	if err := cl.List(ctx, list); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(tw, "NAME\tPOOL\tTYPE\tDEFAULT\tREADY\tCATEGORY\tENGINE\tMIN-VRAM")
	for i := range list.Items {
		m := &list.Items[i]
		if pool != "" && m.Spec.PoolRef != pool {
			continue
		}
		if category != "" && string(m.Spec.Category) != category {
			continue
		}
		if readyOnly && m.Status.ReadyVersions == 0 {
			continue
		}
		engine, vram := "-", "-"
		if v, ok := m.FindVersion(m.Spec.DefaultVersion); ok && v.ServingProfile != nil {
			if v.ServingProfile.RecommendedEngine != "" {
				engine = v.ServingProfile.RecommendedEngine
			}
			if v.ServingProfile.MinVRAMGiB > 0 {
				vram = fmt.Sprintf("%dGiB", v.ServingProfile.MinVRAMGiB)
			}
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			m.Name, m.Spec.PoolRef, m.EffectiveArtifactType(), m.Spec.DefaultVersion,
			m.Status.ReadyVersions, m.Spec.Category, engine, vram)
	}
	return tw.Flush()
}

func runDescribe(ctx context.Context, cl client.Client, args []string, ns string) error {
	if len(args) != 1 {
		return errors.New("describe requires <model>[:version]")
	}
	name, ver := splitModelVersion(args[0])
	var (
		versions       []modeldockv1alpha1.ModelVersion
		defaultVersion string
		poolRef        string
		artType        modeldockv1alpha1.ArtifactType
	)
	if ns != "" {
		m := &modeldockv1alpha1.Model{}
		if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, m); err != nil {
			return err
		}
		versions = m.Spec.Versions
		defaultVersion = m.Spec.DefaultVersion
		poolRef = m.Spec.PoolRef
		artType = m.EffectiveArtifactType()
	} else {
		m := &modeldockv1alpha1.ClusterModel{}
		if err := cl.Get(ctx, types.NamespacedName{Name: name}, m); err != nil {
			return err
		}
		versions = m.Spec.Versions
		defaultVersion = m.Spec.DefaultVersion
		poolRef = m.Spec.PoolRef
		artType = m.EffectiveArtifactType()
	}
	fmt.Printf("Name:           %s\nPool:           %s\nArtifactType:   %s\nDefaultVersion: %s\n",
		name, poolRef, artType, defaultVersion)
	for i := range versions {
		v := &versions[i]
		if ver != "" && v.Version != ver {
			continue
		}
		fmt.Printf("\nVersion: %s (%s)\n", v.Version, v.State)
		if v.Digest != "" {
			fmt.Printf("  Digest: %s\n", v.Digest)
		}
		if v.Size != "" {
			fmt.Printf("  Size:   %s (%d files, %d shards)\n", v.Size, v.FileCount, v.ShardCount)
		}
		if v.ServingProfile != nil {
			raw, _ := json.MarshalIndent(v.ServingProfile, "  ", "  ")
			fmt.Printf("  ServingProfile: %s\n", string(raw))
		}
		if v.LoRASpec != nil {
			raw, _ := json.MarshalIndent(v.LoRASpec, "  ", "  ")
			fmt.Printf("  LoRASpec: %s\n", string(raw))
		}
	}
	return nil
}

func runUsage(ctx context.Context, cl client.Client, args []string, ns string) error {
	if len(args) != 1 {
		return errors.New("usage requires <model>[:version]")
	}
	name, ver := splitModelVersion(args[0])
	pods := &corev1.PodList{}
	opts := []client.ListOption{
		client.MatchingLabels{modeldockv1alpha1.LabelHasMounts: modeldockv1alpha1.LabelManagedValue},
	}
	if ns != "" {
		opts = append(opts, client.InNamespace(ns))
	}
	if err := cl.List(ctx, pods, opts...); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tPOD\tPHASE\tKIND\tVERSION\tMOUNT-PATH")
	for i := range pods.Items {
		p := &pods.Items[i]
		raw := p.Annotations[modeldockv1alpha1.AnnotationResolved]
		if raw == "" {
			continue
		}
		var resolved []modeldockv1alpha1.ResolvedMount
		if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
			continue
		}
		for j := range resolved {
			rm := &resolved[j]
			if rm.Name != name {
				continue
			}
			if ver != "" && rm.Version != ver {
				continue
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
				p.Namespace, p.Name, p.Status.Phase, rm.Kind, rm.Version, rm.MountPath)
		}
	}
	return tw.Flush()
}

func runMountSnippet(args []string, kind, mountPath, lora string, injectServingEnv bool) error {
	if len(args) != 1 {
		return errors.New("mount-snippet requires <model>[:version]")
	}
	name, ver := splitModelVersion(args[0])
	reqs := []modeldockv1alpha1.MountRequest{{
		Kind:             modeldockv1alpha1.MountKind(kind),
		Name:             name,
		Version:          ver,
		MountPath:        mountPath,
		InjectServingEnv: injectServingEnv,
	}}
	if lora != "" {
		lName, lVer := splitModelVersion(lora)
		reqs = append(reqs, modeldockv1alpha1.MountRequest{
			Kind:      modeldockv1alpha1.MountKind(kind),
			Name:      lName,
			Version:   lVer,
			MountPath: "/models/lora-" + lName,
		})
	}
	data, err := json.MarshalIndent(reqs, "      ", "  ")
	if err != nil {
		return err
	}
	fmt.Printf("metadata:\n  annotations:\n    %s: |\n      %s\n", modeldockv1alpha1.AnnotationMounts, string(data))
	return nil
}

func runDoctor(ctx context.Context, cl client.Client, args []string) error {
	poolFilter := ""
	if len(args) > 0 {
		poolFilter = args[0]
	}
	pools := &modeldockv1alpha1.ClusterModelPoolList{}
	if err := cl.List(ctx, pools); err != nil {
		return err
	}
	fmt.Println("=== ClusterModelPools ===")
	for i := range pools.Items {
		p := &pools.Items[i]
		if poolFilter != "" && p.Name != poolFilter {
			continue
		}
		ready := meta.FindStatusCondition(p.Status.Conditions, modeldockv1alpha1.PoolConditionReady)
		status := "Unknown"
		if ready != nil {
			status = fmt.Sprintf("%s (%s)", ready.Status, ready.Reason)
		}
		fmt.Printf("  %-24s purpose=%-13s projected=%-4d failed=%-2d ready=%s\n",
			p.Name, p.EffectivePurpose(), p.Status.ProjectedNamespaces, len(p.Status.FailedNamespaces), status)
	}

	mwh := &admissionv1.MutatingWebhookConfigurationList{}
	if err := cl.List(ctx, mwh); err == nil {
		fmt.Println("\n=== Webhooks ===")
		for i := range mwh.Items {
			if strings.Contains(mwh.Items[i].Name, "modeldock") {
				caLen := 0
				if len(mwh.Items[i].Webhooks) > 0 {
					caLen = len(mwh.Items[i].Webhooks[0].ClientConfig.CABundle)
				}
				fmt.Printf("  Mutating   %-32s caBundleBytes=%d\n", mwh.Items[i].Name, caLen)
			}
		}
	}
	vwh := &admissionv1.ValidatingWebhookConfigurationList{}
	if err := cl.List(ctx, vwh); err == nil {
		for i := range vwh.Items {
			if strings.Contains(vwh.Items[i].Name, "modeldock") {
				caLen := 0
				if len(vwh.Items[i].Webhooks) > 0 {
					caLen = len(vwh.Items[i].Webhooks[0].ClientConfig.CABundle)
				}
				fmt.Printf("  Validating %-32s caBundleBytes=%d\n", vwh.Items[i].Name, caLen)
			}
		}
	}
	return nil
}

func splitModelVersion(s string) (string, string) {
	if name, ver, ok := strings.Cut(s, ":"); ok {
		return name, ver
	}
	return s, ""
}

// reorderFlags moves flag arguments before positional arguments so users can write
// either "kubectl modeldock usage -n ns model" or "kubectl modeldock usage model -n ns".
func reorderFlags(args []string, fs *flag.FlagSet) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(a, "-") && len(a) > 1 {
			flags = append(flags, a)
			name := strings.TrimLeft(a, "-")
			if !strings.Contains(name, "=") {
				if f := fs.Lookup(name); f != nil {
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
						if i+1 < len(args) {
							i++
							flags = append(flags, args[i])
						}
					}
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

func newClient() (client.Client, error) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(modeldockv1alpha1.AddToScheme(scheme))
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, err
	}
	return client.New(cfg, client.Options{Scheme: scheme})
}
