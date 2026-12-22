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

// Command modeldock-publish downloads, inspects and publishes model versions.
// It runs where the pool storage is mounted read-write, moves
// staging/<name>/<version> to published/<name>/<version>, maintains the
// current symlink and updates the ClusterModel.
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
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	modeldockv1alpha1 "github.com/scclabs/modeldock/api/v1alpha1"
	"github.com/scclabs/modeldock/internal/hub"
	"github.com/scclabs/modeldock/internal/modelmeta"
	"github.com/scclabs/modeldock/internal/publish"
)

const (
	cmdPublish    = "publish"
	cmdSetDefault = "set-default"
	cmdDeprecate  = "deprecate"
)

const usage = `Usage:
  modeldock-publish download    (--out DIR | --root DIR --model NAME --version V)
                               [--provider HuggingFace|ModelScope|S3|OCI] [--repo-id ORG/REPO]
                               [--bucket BUCKET --prefix PREFIX --region REGION]
                               [--revision REV] [--endpoint URL] [--include GLOBS] [--exclude GLOBS] [--concurrency N]
  modeldock-publish inspect     --dir DIR [--artifact-type T] [--allow-unsafe-formats] [--digest=false]
  modeldock-publish publish     --root DIR --model NAME --version V [--register] [--set-default]
                               [--dedup] [--allow-unsafe-formats] [--include-training-states]
  modeldock-publish set-default --root DIR --model NAME --version V
  modeldock-publish deprecate   --model NAME --version V
  modeldock-publish gc          --root DIR [--dry-run=true] [--staging-ttl 24h] [--blob-grace 1h] [--prune-unregistered]
  modeldock-publish verify      --root DIR [--model NAME] [--version V] [--pool POOL] [--concurrency N]
  modeldock-publish promote     --from-root DIR --to-root DIR --namespace NS --model NAME --version V --to-pool POOL
                               [--to-model NAME] [--to-version V] [--set-default] [--dedup]
  modeldock-publish export      --out DIR [--pool POOL] [--model NAME]
  modeldock-publish warmup      --dir DIR [--concurrency N]

--root is the pool storage root that contains staging/, published/ and blobs/.
The kube context comes from KUBECONFIG or the in-cluster service account.
Credentials: --token, HF_TOKEN, MODELSCOPE_API_TOKEN, AWS_ACCESS_KEY_ID/SECRET, OCI_USERNAME/PASSWORD.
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

type options struct {
	root, name, version   string
	register, setDefault  bool
	skipAPI               bool
	dedup                 bool
	allowUnsafe           bool
	includeTrainingStates bool
	artifactType          string
	concurrency           int

	// download
	out, provider, repoID, revision, endpoint, token string
	bucket, prefix, region                           string
	include, exclude                                 string

	// inspect / warmup
	dir    string
	digest bool

	// gc
	dryRun            bool
	stagingTTL        time.Duration
	blobGrace         time.Duration
	pruneUnregistered bool

	// verify / export
	pool string

	// promote
	fromRoot, toRoot, namespace, toPool, toModel, toVersion string
}

func run(ctx context.Context, cmd string, args []string) error {
	o := options{}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.StringVar(&o.root, "root", "", "pool storage root containing staging/, published/ and blobs/")
	fs.StringVar(&o.name, "model", "", "ClusterModel name")
	fs.StringVar(&o.version, "version", "", "model version")
	fs.BoolVar(&o.register, "register", false, "add the version to the ClusterModel if it is missing")
	fs.BoolVar(&o.setDefault, "set-default", false, "also make this version the default")
	fs.BoolVar(&o.skipAPI, "skip-api", false, "only touch the filesystem, do not read or update the ClusterModel")
	fs.BoolVar(&o.dedup, "dedup", false, "hard link weight files into blobs/sha256 to share identical shards")
	fs.BoolVar(&o.allowUnsafe, "allow-unsafe-formats", false, "allow pickle weights (.bin/.pt/.pth/.ckpt/.pkl)")
	fs.BoolVar(&o.includeTrainingStates, "include-training-states", false, "allow optimizer/scheduler/rng state files")
	fs.StringVar(&o.artifactType, "artifact-type", "",
		"FullWeight, LoRAAdapter or DraftModel (default: from the ClusterModel)")
	fs.IntVar(&o.concurrency, "concurrency", 4, "parallel downloads / hashes")
	fs.StringVar(&o.out, "out", "", "download target directory (default: <root>/staging/<model>/<version>)")
	fs.StringVar(&o.provider, "provider", string(hub.ProviderHuggingFace), "HuggingFace or ModelScope")
	fs.StringVar(&o.repoID, "repo-id", "", "hub repository, e.g. Qwen/Qwen3-32B")
	fs.StringVar(&o.revision, "revision", "", "hub branch, tag or commit")
	fs.StringVar(&o.endpoint, "endpoint", "", "hub or S3/OCI endpoint URL (HuggingFace also honours HF_ENDPOINT)")
	fs.StringVar(&o.token, "token", "", "hub access token")
	fs.StringVar(&o.bucket, "bucket", "", "S3 bucket name (provider=S3)")
	fs.StringVar(&o.prefix, "prefix", "", "S3 key prefix (provider=S3)")
	fs.StringVar(&o.region, "region", "us-east-1", "S3 region (provider=S3)")
	fs.StringVar(&o.include, "include", "", "comma separated globs to download")
	fs.StringVar(&o.exclude, "exclude", "", "comma separated globs to skip")
	fs.StringVar(&o.dir, "dir", "", "directory to inspect or warm up")
	fs.BoolVar(&o.digest, "digest", true, "inspect: also compute the content digest (reads every byte)")
	fs.BoolVar(&o.dryRun, "dry-run", true, "gc: report candidates without deleting")
	fs.DurationVar(&o.stagingTTL, "staging-ttl", 24*time.Hour, "gc: minimum age of staging directories before cleanup")
	fs.DurationVar(&o.blobGrace, "blob-grace", time.Hour, "gc: minimum age of orphan blobs before cleanup")
	fs.BoolVar(&o.pruneUnregistered, "prune-unregistered", false,
		"gc: remove published directories not registered on any ClusterModel")
	fs.StringVar(&o.pool, "pool", "", "verify/export: filter by ClusterModelPool name")
	fs.StringVar(&o.fromRoot, "from-root", "", "promote: source tenant pool root")
	fs.StringVar(&o.toRoot, "to-root", "", "promote: destination public pool root")
	fs.StringVar(&o.namespace, "namespace", "", "promote: source Model namespace")
	fs.StringVar(&o.toPool, "to-pool", "", "promote: destination ClusterModelPool name")
	fs.StringVar(&o.toModel, "to-model", "", "promote: destination ClusterModel name (defaults to --model)")
	fs.StringVar(&o.toVersion, "to-version", "", "promote: destination version (defaults to --version)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	switch cmd {
	case "download":
		return runDownload(ctx, o)
	case "inspect":
		return runInspect(o)
	case "gc":
		return runGC(ctx, o)
	case "verify":
		return runVerify(ctx, o)
	case "promote":
		return runPromote(ctx, o)
	case "export":
		return runExport(ctx, o)
	case "warmup":
		return runWarmup(ctx, o)
	case cmdPublish, cmdSetDefault, cmdDeprecate:
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}

	if err := publish.Validate(o.name, o.version); err != nil {
		return err
	}
	if cmd != cmdDeprecate && o.root == "" {
		return errors.New("--root is required")
	}
	var c client.Client
	if !o.skipAPI {
		var err error
		if c, err = newClient(); err != nil {
			return err
		}
	} else if cmd == cmdDeprecate {
		return errors.New("deprecate only updates the ClusterModel and cannot run with --skip-api")
	}
	update := func(mutate func(*modeldockv1alpha1.ClusterModel) error) error {
		if c == nil {
			return nil
		}
		return publish.UpdateModel(ctx, c, o.name, mutate)
	}
	layout := publish.Layout{Root: o.root}

	switch cmd {
	case cmdPublish:
		return runPublish(ctx, o, c, layout, update)
	case cmdSetDefault:
		if err := layout.SetCurrent(o.name, o.version); err != nil {
			return err
		}
		return update(func(m *modeldockv1alpha1.ClusterModel) error {
			v, ok := m.FindVersion(o.version)
			if !ok || !v.Mountable() {
				return fmt.Errorf("ClusterModel %s version %q is not Ready", m.Name, o.version)
			}
			m.Spec.DefaultVersion = o.version
			return nil
		})
	default: // deprecate
		return update(publish.SetState(o.version, modeldockv1alpha1.VersionStateDeprecated, false))
	}
}

func runPublish(
	ctx context.Context, o options, c client.Client, layout publish.Layout,
	update func(func(*modeldockv1alpha1.ClusterModel) error) error,
) error {
	artifactType := modeldockv1alpha1.ArtifactType(o.artifactType)
	if c != nil {
		m := &modeldockv1alpha1.ClusterModel{}
		if err := c.Get(ctx, types.NamespacedName{Name: o.name}, m); err != nil {
			return fmt.Errorf("get ClusterModel %s: %w", o.name, err)
		}
		if artifactType != "" && artifactType != m.EffectiveArtifactType() {
			return fmt.Errorf("--artifact-type %s does not match ClusterModel %s (%s)",
				artifactType, o.name, m.EffectiveArtifactType())
		}
		artifactType = m.EffectiveArtifactType()
		if _, ok := m.FindVersion(o.version); !ok && !o.register {
			return fmt.Errorf("ClusterModel %s has no version %q (use --register)", o.name, o.version)
		}
	}
	if artifactType == "" {
		artifactType = modeldockv1alpha1.ArtifactTypeFullWeight
	}

	staging := layout.Staging(o.name, o.version)
	insp, err := modelmeta.InspectDir(staging, artifactType, modelmeta.InspectOptions{
		AllowUnsafeFormats:    o.allowUnsafe,
		IncludeTrainingStates: o.includeTrainingStates,
		Strict:                true,
	})
	if err != nil {
		return fmt.Errorf("inspect %s: %w", staging, err)
	}
	fmt.Printf("inspected %s: %d weight files, %s\n",
		staging, len(insp.WeightFiles), publish.HumanSize(insp.TotalSizeBytes))

	manifest, err := publish.Hash(staging, o.concurrency)
	if err != nil {
		return fmt.Errorf("hash %s: %w", staging, err)
	}
	fmt.Printf("digest %s\n", manifest.Digest)

	if o.dedup {
		res, err := layout.Dedup(staging, manifest)
		if err != nil {
			return fmt.Errorf("dedup: %w", err)
		}
		if res.Unsupported {
			fmt.Println("warning: backend does not support hard links into blobs/; publishing remaining files as plain copies")
		}
		fmt.Printf("dedup: %d shards shared with existing blobs (%s saved), %d new blobs\n",
			res.Linked, publish.HumanSize(res.SavedBytes), res.New)
	}

	if err := layout.Publish(o.name, o.version); err != nil {
		return err
	}
	fmt.Printf("published %s/%s\n", o.name, o.version)
	if o.setDefault {
		if err := layout.SetCurrent(o.name, o.version); err != nil {
			return err
		}
	}

	md := publish.NewVersionMetadata(insp, manifest)
	return update(func(m *modeldockv1alpha1.ClusterModel) error {
		if err := publish.SetState(o.version, modeldockv1alpha1.VersionStateReady, o.register)(m); err != nil {
			return err
		}
		for i := range m.Spec.Versions {
			if m.Spec.Versions[i].Version == o.version {
				md.Apply(&m.Spec.Versions[i])
			}
		}
		if o.setDefault {
			m.Spec.DefaultVersion = o.version
		}
		return nil
	})
}

func runDownload(ctx context.Context, o options) error {
	out := o.out
	if out == "" {
		if o.root == "" {
			return errors.New("either --out or --root with --model and --version is required")
		}
		if err := publish.Validate(o.name, o.version); err != nil {
			return err
		}
		out = publish.Layout{Root: o.root}.Staging(o.name, o.version)
	}
	token := o.token
	provider := hub.Provider(o.provider)
	if token == "" {
		if provider == hub.ProviderModelScope {
			token = os.Getenv("MODELSCOPE_API_TOKEN")
		} else {
			token = os.Getenv("HF_TOKEN")
		}
	}
	res, err := hub.Download(ctx, hub.Options{
		Provider:              provider,
		RepoID:                o.repoID,
		Revision:              o.revision,
		Endpoint:              o.endpoint,
		Token:                 token,
		Bucket:                o.bucket,
		Prefix:                o.prefix,
		Region:                o.region,
		AccessKeyID:           os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey:       os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:          os.Getenv("AWS_SESSION_TOKEN"),
		Username:              os.Getenv("OCI_USERNAME"),
		Password:              os.Getenv("OCI_PASSWORD"),
		OutDir:                out,
		Concurrency:           o.concurrency,
		Include:               splitList(o.include),
		Exclude:               splitList(o.exclude),
		IncludeTrainingStates: o.includeTrainingStates,
		ProgressWriter:        os.Stdout,
	})
	if err != nil {
		return err
	}
	src := o.repoID
	if provider == hub.ProviderS3 {
		src = "s3://" + o.bucket + "/" + o.prefix
	}
	fmt.Printf("downloaded %s@%s to %s: %d files (%d new, %d already present), %s\n",
		src, res.Revision, out, res.Files, res.Downloaded, res.Skipped, publish.HumanSize(res.Bytes))
	return nil
}

func runGC(ctx context.Context, o options) error {
	var c client.Reader
	if o.pruneUnregistered && !o.skipAPI {
		cl, err := newClient()
		if err != nil {
			return err
		}
		c = cl
	}
	res, err := publish.GC(ctx, publish.GCOptions{
		Root:              o.root,
		Namespace:         o.namespace,
		DryRun:            o.dryRun,
		StagingTTL:        o.stagingTTL,
		BlobGracePeriod:   o.blobGrace,
		PruneUnregistered: o.pruneUnregistered,
		Client:            c,
	})
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runVerify(ctx context.Context, o options) error {
	c, err := newClient()
	if err != nil {
		return err
	}
	rep, err := publish.Verify(ctx, publish.VerifyOptions{
		Root:        o.root,
		Model:       o.name,
		Version:     o.version,
		Pool:        o.pool,
		Concurrency: o.concurrency,
		Client:      c,
	})
	if err != nil {
		return err
	}
	if err := printJSON(rep); err != nil {
		return err
	}
	if rep.Failed > 0 {
		return fmt.Errorf("verification failed for %d item(s)", rep.Failed)
	}
	return nil
}

func runPromote(ctx context.Context, o options) error {
	var c client.Client
	if !o.skipAPI {
		var err error
		if c, err = newClient(); err != nil {
			return err
		}
	}
	res, err := publish.Promote(ctx, publish.PromoteOptions{
		FromRoot:    o.fromRoot,
		ToRoot:      o.toRoot,
		Namespace:   o.namespace,
		FromModel:   o.name,
		FromVersion: o.version,
		ToPool:      o.toPool,
		ToModel:     o.toModel,
		ToVersion:   o.toVersion,
		SetDefault:  o.setDefault,
		Dedup:       o.dedup,
		AllowUnsafe: o.allowUnsafe,
		Concurrency: o.concurrency,
		Client:      c,
	})
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runExport(ctx context.Context, o options) error {
	c, err := newClient()
	if err != nil {
		return err
	}
	res, err := publish.Export(ctx, publish.ExportOptions{
		OutDir: o.out,
		Pool:   o.pool,
		Model:  o.name,
		Client: c,
	})
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runWarmup(ctx context.Context, o options) error {
	res, err := publish.Warmup(ctx, o.dir, o.concurrency)
	if err != nil {
		return err
	}
	return printJSON(res)
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

type inspectReport struct {
	Dir                 string                            `json:"dir"`
	ArtifactType        modeldockv1alpha1.ArtifactType    `json:"artifactType"`
	Digest              string                            `json:"digest,omitempty"`
	TotalBytes          int64                             `json:"totalBytes"`
	Size                string                            `json:"size"`
	FileCount           int                               `json:"fileCount"`
	ShardCount          int                               `json:"shardCount"`
	UnsafeSerialization bool                              `json:"unsafeSerialization"`
	ServingProfile      *modeldockv1alpha1.ServingProfile `json:"servingProfile,omitempty"`
	LoRASpec            *modeldockv1alpha1.LoRASpec       `json:"loraSpec,omitempty"`
}

func runInspect(o options) error {
	if o.dir == "" {
		return errors.New("--dir is required")
	}
	at := modeldockv1alpha1.ArtifactType(o.artifactType)
	if at == "" {
		at = modeldockv1alpha1.ArtifactTypeFullWeight
	}
	insp, err := modelmeta.InspectDir(o.dir, at, modelmeta.InspectOptions{
		AllowUnsafeFormats:    o.allowUnsafe,
		IncludeTrainingStates: o.includeTrainingStates,
		Strict:                true,
	})
	if err != nil {
		return err
	}
	rep := inspectReport{
		Dir:                 o.dir,
		ArtifactType:        at,
		TotalBytes:          insp.TotalSizeBytes,
		Size:                publish.HumanSize(insp.TotalSizeBytes),
		FileCount:           len(insp.ConfigFiles) + len(insp.WeightFiles),
		ShardCount:          len(insp.WeightFiles),
		UnsafeSerialization: insp.UnsafeSerialization,
		ServingProfile:      insp.ServingProfile,
		LoRASpec:            insp.LoRASpec,
	}
	if o.digest {
		m, err := publish.Hash(o.dir, o.concurrency)
		if err != nil {
			return err
		}
		rep.Digest = m.Digest
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

func newClient() (client.Client, error) {
	scheme := runtime.NewScheme()
	utilruntime.Must(modeldockv1alpha1.AddToScheme(scheme))
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, err
	}
	return client.New(cfg, client.Options{Scheme: scheme})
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
