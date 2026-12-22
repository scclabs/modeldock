#!/usr/bin/env bash
# End-to-end verification of recommended features F1–F8 against a real cluster.
set -euo pipefail

P="${E2E_PREFIX:-mdf}"
RELEASE_NS="${MODELDOCK_NAMESPACE:-modeldock-system}"
STORAGE_CLASS="${E2E_STORAGE_CLASS:-shared-nfs}"
BUSYBOX="${E2E_BUSYBOX_IMAGE:-busybox:1.36}"
TIMEOUT="${E2E_TIMEOUT:-180}"

DATA_NS="${P}-data"
T1="${P}-t1"
T2="${P}-t2"
SEL_KEY="modeldock.scclabs.dev/e2e-feat"
PUB_POOL="${P}-pub"
TM_POOL="${P}-tm"
GATED_MODEL="${P}-gated"
SYNC_MODEL="${P}-synced"
TENANT_MODEL="${P}-priv"
PROMO_MODEL="${P}-promoted"
WARMUP_NAME="${P}-wu"
SAFETENSORS_B64="NwAAAAAAAAB7InciOnsiZHR5cGUiOiJCRjE2Iiwic2hhcGUiOls0XSwiZGF0YV9vZmZzZXRzIjpbMCw4XX19QkJCQkJCQkI="

failures=0
WARMED_NODE=""
WARMED_LABEL=""

log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; failures=$((failures + 1)); }
jp() { local want="$1"; shift; [[ "$(kubectl "$@" 2>/dev/null)" == "${want}" ]]; }
eventually() {
  local desc="$1"; shift
  local deadline=$((SECONDS + TIMEOUT))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS > deadline)); then fail "${desc} (timed out)"; return 1; fi
    sleep 3
  done
  pass "${desc}"
}
denied() {
  local desc="$1" want="$2"; shift 2
  local out
  if out="$("$@" 2>&1)"; then fail "${desc}: request was allowed"; return; fi
  if grep -qF -- "${want}" <<<"${out}"; then pass "${desc}"; else fail "${desc}: unexpected error: ${out}"; fi
}

cleanup() {
  if [[ "${E2E_KEEP:-0}" == "1" ]]; then echo "E2E_KEEP=1: leaving test resources"; return; fi
  log "Cleaning up feature e2e resources"
  kubectl delete modelwarmup "${WARMUP_NAME}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  if [[ -n "${WARMED_NODE}" && -n "${WARMED_LABEL}" ]]; then
    kubectl label node "${WARMED_NODE}" "${WARMED_LABEL}-" >/dev/null 2>&1 || true
  fi
  kubectl delete modelsyncjob "${P}-sync-job" -n "${RELEASE_NS}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete ns "${T1}" "${T2}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clustermodel "${GATED_MODEL}" "${SYNC_MODEL}" "${PROMO_MODEL}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clustermodelpool "${PUB_POOL}" "${TM_POOL}" --ignore-not-found --timeout=90s >/dev/null 2>&1 || true
  kubectl delete clusterrolebinding "${P}-admin-bind" "${P}-metrics-bind" --ignore-not-found >/dev/null 2>&1 || true
  kubectl delete ns "${DATA_NS}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

log "Preflight"
IMAGE="${MODELDOCK_IMAGE:-$(kubectl -n "${RELEASE_NS}" get deploy -l app.kubernetes.io/name=modeldock -o jsonpath='{.items[0].spec.template.spec.containers[0].image}')}"
ADMIN_ROLE="$(kubectl get clusterrole -l app.kubernetes.io/name=modeldock -o name | grep -- '-admin$' | head -1)"
echo "image=${IMAGE} adminRole=${ADMIN_ROLE}"

# Pick one schedulable Ready node for F8 ModelWarmup test.
WARMED_NODE="$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{.spec.unschedulable}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}{"\n"}{end}' | awk -F'|' '$2 != "true" && $3 == "True" {print $1; exit}')"
echo "warmupTargetNode=${WARMED_NODE}"

# --- Provision scratch NFS storage & namespaces ---
log "Provisioning scratch storage & namespaces"
kubectl create ns "${DATA_NS}" >/dev/null
kubectl create ns "${T1}" >/dev/null
kubectl label ns "${T1}" "${SEL_KEY}=true" "compliance.scclabs.dev/approved=true" >/dev/null
kubectl create ns "${T2}" >/dev/null
kubectl label ns "${T2}" "${SEL_KEY}=true" >/dev/null

kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: store
  namespace: ${DATA_NS}
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${STORAGE_CLASS}
  resources:
    requests:
      storage: 1Gi
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: ${P}-admin-bind
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: ${ADMIN_ROLE#clusterrole.rbac.authorization.k8s.io/}
subjects:
  - kind: ServiceAccount
    name: default
    namespace: ${DATA_NS}
YAML

eventually "scratch PVC is Bound" jp "Bound" -n "${DATA_NS}" get pvc store -o jsonpath='{.status.phase}'
PV_NAME="$(kubectl -n "${DATA_NS}" get pvc store -o jsonpath='{.spec.volumeName}')"
NFS_SERVER="$(kubectl get pv "${PV_NAME}" -o jsonpath='{.spec.csi.volumeAttributes.server}')"
NFS_SHARE="$(kubectl get pv "${PV_NAME}" -o jsonpath='{.spec.csi.volumeAttributes.share}')"
NFS_SUBDIR="$(kubectl get pv "${PV_NAME}" -o jsonpath='{.spec.csi.volumeAttributes.subdir}')"
NFS_ROOT="${NFS_SHARE%/}/${NFS_SUBDIR#/}"

# Create Public pool + TenantManaged pool (F4)
kubectl apply -f - >/dev/null <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: ${PUB_POOL}
spec:
  capacity: 1Gi
  namespaceSelector:
    matchLabels:
      ${SEL_KEY}: "true"
  mountOptions: [vers=3]
  source:
    csi:
      driver: nfs.csi.k8s.io
      volumeAttributes:
        server: "${NFS_SERVER}"
        share: "${NFS_ROOT}/pub/published"
---
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: ${TM_POOL}
spec:
  purpose: TenantManaged
  capacity: 1Gi
  namespaceSelector:
    matchLabels:
      ${SEL_KEY}: "true"
  mountOptions: [vers=3]
  source:
    csi:
      driver: nfs.csi.k8s.io
      volumeAttributes:
        server: "${NFS_SERVER}"
        share: "${NFS_ROOT}/tenants/{namespace}/published"
YAML

eventually "Public pool projected into T1" jp "Bound" -n "${T1}" get pvc "modeldock-pool-${PUB_POOL}" -o jsonpath='{.status.phase}'
eventually "TenantManaged pool projected into T1" jp "Bound" -n "${T1}" get pvc "modeldock-pool-${TM_POOL}" -o jsonpath='{.status.phase}'

# Verify TenantManaged PV actually rendered {namespace}
TM_PV_SHARE="$(kubectl get pv "pv-modeldock-${TM_POOL}-${T1}" -o jsonpath='{.spec.csi.volumeAttributes.share}')"
if [[ "${TM_PV_SHARE}" == "${NFS_ROOT}/tenants/${T1}/published" ]]; then
  pass "F4: TenantManaged PV renders per-namespace isolated share (${TM_PV_SHARE})"
else
  fail "F4: TenantManaged PV share mismatch: ${TM_PV_SHARE}"
fi

# --- Prepare files & publish gated model + tenant model ---
log "Publishing gated ClusterModel (F6) and tenant Model (F4) + testing verify/gc/promote (F2/F4)"
kubectl apply -f - >/dev/null <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: ${GATED_MODEL}
spec:
  displayName: Gated LLM
  poolRef: ${PUB_POOL}
  accessPolicy:
    namespaceSelector:
      matchLabels:
        compliance.scclabs.dev/approved: "true"
    requireLicenseAcceptance: true
  versions:
    - version: v1
      state: Preparing
---
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: Model
metadata:
  name: ${TENANT_MODEL}
  namespace: ${T1}
spec:
  displayName: Tenant Private Model
  poolRef: ${TM_POOL}
  defaultVersion: v1
  versions:
    - version: v1
      state: Ready
YAML

kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: prep
  namespace: ${DATA_NS}
spec:
  restartPolicy: Never
  volumes:
    - name: store
      persistentVolumeClaim:
        claimName: store
  initContainers:
    - name: stage
      image: ${BUSYBOX}
      command: [sh, -c]
      args:
        - |
          set -e
          mkdir -p /store/pub/staging/${GATED_MODEL}/v1 /store/pub/published /store/pub/blobs/sha256
          mkdir -p /store/tenants/${T1}/published/${TENANT_MODEL}/v1
          mkdir -p /store/tenants/${T2}/published
          echo '${SAFETENSORS_B64}' | base64 -d > /store/pub/staging/${GATED_MODEL}/v1/model.safetensors
          printf '{"architectures":["Qwen3ForCausalLM"],"max_position_embeddings":32768}\n' > /store/pub/staging/${GATED_MODEL}/v1/config.json
          cp /store/pub/staging/${GATED_MODEL}/v1/* /store/tenants/${T1}/published/${TENANT_MODEL}/v1/
          # Plant an orphan blob for GC test
          printf 'orphan-blob' > /store/pub/blobs/sha256/0000orphan
          touch -d '2020-01-01 00:00:00' /store/pub/blobs/sha256/0000orphan
          chown -R 65532:65532 /store/pub /store/tenants || chmod -R a+rwx /store/pub /store/tenants
          chmod a+rwx /store && chmod -R a+rwx /store/pub /store/tenants
      volumeMounts: [{name: store, mountPath: /store}]
  containers:
    - name: run-publish
      image: ${IMAGE}
      command: [/modeldock-publish]
      args: [publish, --root=/store/pub, --model=${GATED_MODEL}, --version=v1, --set-default, --dedup]
      volumeMounts: [{name: store, mountPath: /store}]
YAML

eventually "prep publish pod succeeded" jp "Succeeded" -n "${DATA_NS}" get pod prep -o jsonpath='{.status.phase}'

# Test verify, gc, and promote in one batch Job
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: ops-check
  namespace: ${DATA_NS}
spec:
  restartPolicy: Never
  volumes:
    - name: store
      persistentVolumeClaim:
        claimName: store
  initContainers:
    - name: verify
      image: ${IMAGE}
      command: [/modeldock-publish]
      args: [verify, --root=/store/pub, --model=${GATED_MODEL}]
      volumeMounts: [{name: store, mountPath: /store}]
    - name: gc
      image: ${IMAGE}
      command: [/modeldock-publish]
      args: [gc, --root=/store/pub, --dry-run=false]
      volumeMounts: [{name: store, mountPath: /store}]
  containers:
    - name: promote
      image: ${IMAGE}
      command: [/modeldock-publish]
      args:
        - promote
        - --from-root=/store/tenants/${T1}
        - --to-root=/store/pub
        - --namespace=${T1}
        - --model=${TENANT_MODEL}
        - --version=v1
        - --to-pool=${PUB_POOL}
        - --to-model=${PROMO_MODEL}
        - --set-default
      volumeMounts: [{name: store, mountPath: /store}]
YAML

eventually "F2/F4: verify + gc + promote pod succeeded" jp "Succeeded" -n "${DATA_NS}" get pod ops-check -o jsonpath='{.status.phase}'
if kubectl -n "${DATA_NS}" logs ops-check -c gc | grep -q "0000orphan"; then
  pass "F2: modeldock-publish gc reclaimed orphan blob"
else
  fail "F2: gc output did not report orphan blob"
fi
if [[ "$(kubectl get clustermodel "${PROMO_MODEL}" -o jsonpath='{.spec.defaultVersion}')" == "v1" ]]; then
  pass "F4: modeldock-publish promote created public ClusterModel ${PROMO_MODEL}"
else
  fail "F4: promoted ClusterModel missing or not ready"
fi

# --- F6: AccessPolicy + F5: injectServingEnv + F4: Namespaced Model mount + F2: Usage Tracking ---
log "Testing F6 (AccessPolicy), F5 (injectServingEnv), F4 (Model mount), F2 (Usage tracking)"

denied "F6: pod in unapproved namespace T2 is denied" "accessPolicy forbids mounting" \
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: p-unapproved
  namespace: ${T2}
  annotations:
    modeldock.scclabs.dev/accept-license: "true"
    modeldock.scclabs.dev/mounts: '[{"name":"${GATED_MODEL}","mountPath":"/models/gated"}]'
spec:
  containers: [{name: c, image: "${BUSYBOX}", command: [sleep, "60"]}]
YAML

denied "F6: pod without accept-license annotation is denied" "requires license acceptance" \
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: p-nolic
  namespace: ${T1}
  annotations:
    modeldock.scclabs.dev/mounts: '[{"name":"${GATED_MODEL}","mountPath":"/models/gated"}]'
spec:
  containers: [{name: c, image: "${BUSYBOX}", command: [sleep, "60"]}]
YAML

denied "F4: T2 cannot mount T1's private Model" "not found in namespace" \
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: p-cross-ns
  namespace: ${T2}
  annotations:
    modeldock.scclabs.dev/mounts: '[{"kind":"Model","name":"${TENANT_MODEL}","mountPath":"/models/priv"}]'
spec:
  containers: [{name: c, image: "${BUSYBOX}", command: [sleep, "60"]}]
YAML

# Create valid pod in T1 mounting both gated ClusterModel (with injectServingEnv) and private Model!
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: p-serving
  namespace: ${T1}
  annotations:
    modeldock.scclabs.dev/accept-license: "${GATED_MODEL}"
    modeldock.scclabs.dev/mounts: '[{"name":"${GATED_MODEL}","mountPath":"/models/gated","injectServingEnv":true},{"kind":"Model","name":"${TENANT_MODEL}","mountPath":"/models/priv"}]'
spec:
  terminationGracePeriodSeconds: 1
  containers: [{name: c, image: "${BUSYBOX}", command: [sleep, "600"]}]
YAML

eventually "F4/F5/F6: serving pod in T1 is Ready" kubectl -n "${T1}" wait pod p-serving --for=condition=Ready --timeout=5s
ENV_PREFIX="MODEL_$(echo "${GATED_MODEL}" | tr 'a-z-' 'A-Z_')"
GOT_MAX_LEN="$(kubectl -n "${T1}" exec p-serving -- sh -c "echo \$${ENV_PREFIX}_MAX_MODEL_LEN")"
if [[ "${GOT_MAX_LEN}" == "32768" ]]; then
  pass "F5: injectServingEnv injected ${ENV_PREFIX}_MAX_MODEL_LEN=32768"
else
  fail "F5: expected MAX_MODEL_LEN=32768, got '${GOT_MAX_LEN}'"
fi
if kubectl -n "${T1}" exec p-serving -- test -f /models/priv/model.safetensors; then
  pass "F4: pod reads private namespaced Model weights from isolated TenantManaged pool"
else
  fail "F4: private Model weight file unreadable"
fi

eventually "F2: ClusterModel.status.versionUsage tracks activePods=1" \
  jp "1" get clustermodel "${GATED_MODEL}" -o jsonpath='{.status.versionUsage[0].activePods}'

# --- F8: ModelWarmup + Soft Node Affinity ---
log "Testing F8 (ModelWarmup + Soft Node Affinity)"
kubectl apply -f - >/dev/null <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ModelWarmup
metadata:
  name: ${WARMUP_NAME}
spec:
  modelRef:
    name: ${GATED_MODEL}
    version: v1
  nodeSelector:
    kubernetes.io/hostname: "${WARMED_NODE}"
  namespace: ${T1}
YAML

eventually "F8: ModelWarmup reached Completed" jp "Completed" get modelwarmup "${WARMUP_NAME}" -o jsonpath='{.status.phase}'
WARMED_LABEL="$(kubectl get modelwarmup "${WARMUP_NAME}" -o jsonpath='{.status.nodeLabelKey}')"
if [[ "$(kubectl get node "${WARMED_NODE}" -o jsonpath="{.metadata.labels['${WARMED_LABEL//./\\.}']}")" == "true" ]]; then
  pass "F8: target node ${WARMED_NODE} labeled with ${WARMED_LABEL}=true"
else
  fail "F8: target node missing warmup label ${WARMED_LABEL}"
fi

kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: p-warm-aff
  namespace: ${T1}
  annotations:
    modeldock.scclabs.dev/accept-license: "true"
    modeldock.scclabs.dev/mounts: '[{"name":"${GATED_MODEL}","mountPath":"/models/gated"}]'
spec:
  terminationGracePeriodSeconds: 1
  containers: [{name: c, image: "${BUSYBOX}", command: [sleep, "60"]}]
YAML

if kubectl -n "${T1}" get pod p-warm-aff -o jsonpath='{.spec.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].preference.matchExpressions[0].key}' | grep -qF "${WARMED_LABEL}"; then
  pass "F8: Pod webhook injected soft node affinity for warmed model"
else
  fail "F8: Pod webhook did not inject warmup soft affinity"
fi

# S2: ModelWarmup webhook rejects CustomCommand without command
denied "S2: ModelWarmup rejects CustomCommand without command" "spec.command is required" \
  kubectl apply -f - <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ModelWarmup
metadata:
  name: ${P}-wu-bad
spec:
  modelRef:
    name: ${GATED_MODEL}
    version: v1
  mode: CustomCommand
  namespace: ${T1}
YAML

# B1: Deleting ModelWarmup automatically cleans up node label via finalizer
kubectl delete modelwarmup "${WARMUP_NAME}" --timeout=60s >/dev/null
if [[ -z "$(kubectl get node "${WARMED_NODE}" -o jsonpath="{.metadata.labels['${WARMED_LABEL//./\\.}']}")" ]]; then
  pass "B1: deleting ModelWarmup automatically cleaned node warmup label"
else
  fail "B1: node warmup label remained after ModelWarmup deletion"
fi

# --- F3 & S1: ModelSyncJob with S3 provider + Security Enforcement ---
log "Testing F3 & S1 (ModelSyncJob CRD + S3 download backend + namespace/hostPath security)"
denied "S1: ModelSyncJob in non-admin namespace is denied" "only allowed in namespace" \
  kubectl apply -f - <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ModelSyncJob
metadata:
  name: ${P}-sync-bad-ns
  namespace: ${DATA_NS}
spec:
  poolRef: ${PUB_POOL}
  modelName: ${SYNC_MODEL}
  version: v1
  source: {provider: S3, bucket: bucket, prefix: qwen}
  rwVolumeSource: {persistentVolumeClaim: {claimName: store}}
YAML

denied "S1: ModelSyncJob with hostPath is denied" "hostPath and other sources are forbidden" \
  kubectl apply -f - <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ModelSyncJob
metadata:
  name: ${P}-sync-hostpath
  namespace: ${RELEASE_NS}
spec:
  poolRef: ${PUB_POOL}
  modelName: ${SYNC_MODEL}
  version: v1
  source: {provider: S3, bucket: bucket, prefix: qwen}
  rwVolumeSource: {hostPath: {path: /}}
YAML
# Deploy a tiny in-cluster static HTTP S3 mock using busybox httpd serving ListBucketResult XML & files.
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: mock-s3
  namespace: ${DATA_NS}
  labels:
    app: mock-s3
spec:
  containers:
    - name: httpd
      image: ${BUSYBOX}
      command: [sh, -c]
      args:
        - |
          set -e
          mkdir -p /www/bucket/qwen
          echo '${SAFETENSORS_B64}' | base64 -d > /www/bucket/qwen/model.safetensors
          printf '{"architectures":["Qwen3ForCausalLM"]}\n' > /www/bucket/qwen/config.json
          WLEN=\$(wc -c < /www/bucket/qwen/model.safetensors | tr -d ' ')
          CLEN=\$(wc -c < /www/bucket/qwen/config.json | tr -d ' ')
          cat > /www/bucket/index.html <<XML
          <?xml version="1.0" encoding="UTF-8"?>
          <ListBucketResult><IsTruncated>false</IsTruncated>
          <Contents><Key>qwen/model.safetensors</Key><Size>\${WLEN}</Size></Contents>
          <Contents><Key>qwen/config.json</Key><Size>\${CLEN}</Size></Contents>
          </ListBucketResult>
          XML
          exec httpd -f -p 9000 -h /www
      ports: [{containerPort: 9000}]
---
apiVersion: v1
kind: Service
metadata:
  name: mock-s3
  namespace: ${DATA_NS}
spec:
  selector: {app: mock-s3}
  ports: [{port: 9000, targetPort: 9000}]
YAML
eventually "mock S3 pod is Ready" kubectl -n "${DATA_NS}" wait pod mock-s3 --for=condition=Ready --timeout=5s

kubectl apply -f - >/dev/null <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ModelSyncJob
metadata:
  name: ${P}-sync-job
  namespace: ${RELEASE_NS}
spec:
  poolRef: ${PUB_POOL}
  modelName: ${SYNC_MODEL}
  version: v1
  setDefault: true
  serviceAccountName: modeldock
  source:
    provider: S3
    endpoint: "http://mock-s3.${DATA_NS}.svc.cluster.local:9000"
    bucket: bucket
    prefix: qwen
  rwVolumeSource:
    nfs:
      server: "${NFS_SERVER}"
      path: "${NFS_ROOT}"
  options:
    dedup: true
YAML
eventually "F3: ModelSyncJob reached Succeeded" jp "Succeeded" -n "${RELEASE_NS}" get modelsyncjob "${P}-sync-job" -o jsonpath='{.status.phase}'
if [[ -n "$(kubectl -n "${RELEASE_NS}" get modelsyncjob "${P}-sync-job" -o jsonpath='{.status.digest}')" ]]; then
  pass "F3: ModelSyncJob recorded published digest on status"
else
  fail "F3: ModelSyncJob status.digest is empty"
fi

# --- F5 & F7: CLI tools (kubectl-modeldock + modeldock-publish export) ---
log "Testing F5 (kubectl-modeldock) and F7 (modeldock-publish export)"
LIST_OUT="$(./bin/kubectl-modeldock list)"
if grep -q "${GATED_MODEL}" <<<"${LIST_OUT}"; then
  pass "F5: kubectl-modeldock list shows ${GATED_MODEL}"
else
  fail "F5: kubectl-modeldock list failed"
fi
# Test B8: flag after positional arg works naturally like kubectl
USAGE_OUT="$(./bin/kubectl-modeldock usage "${GATED_MODEL}" -n "${T1}")"
if grep -q "p-serving" <<<"${USAGE_OUT}"; then
  pass "F5: kubectl-modeldock usage found p-serving"
else
  fail "F5: kubectl-modeldock usage failed: ${USAGE_OUT}"
fi
DOC_OUT="$(./bin/kubectl-modeldock doctor "${PUB_POOL}")"
if grep -q "${PUB_POOL}" <<<"${DOC_OUT}"; then
  pass "F5: kubectl-modeldock doctor reported pool health"
else
  fail "F5: kubectl-modeldock doctor failed: ${DOC_OUT}"
fi
EXP_TMP="$(mktemp -d)"
EXP_OUT="$(./bin/modeldock-publish export --out="${EXP_TMP}" --pool="${PUB_POOL}")"
if grep -q "${GATED_MODEL}.yaml" <<<"${EXP_OUT}"; then
  pass "F7: modeldock-publish export generated GitOps catalog YAML"
else
  fail "F7: modeldock-publish export failed"
fi
rm -rf "${EXP_TMP}"

# --- F1: Prometheus Metrics Endpoint ---
log "Testing F1 (Prometheus business metrics)"
kubectl create clusterrolebinding "${P}-metrics-bind" \
  --clusterrole=modeldock-metrics-reader \
  --serviceaccount="${DATA_NS}:default" >/dev/null
TOKEN="$(kubectl -n "${DATA_NS}" create token default --duration=10m)"
# Scrape all manager pods (leader holds pool/model metrics; both serve webhooks)
METRICS_OUT=""
for pod in $(kubectl -n "${RELEASE_NS}" get pods -l app.kubernetes.io/name=modeldock -o jsonpath='{.items[*].metadata.name}'); do
  kubectl -n "${RELEASE_NS}" port-forward "pod/${pod}" 18443:8443 >/dev/null 2>&1 &
  PF_PID=$!
  sleep 2
  POD_METRICS="$(curl -sk -H "Authorization: Bearer ${TOKEN}" https://127.0.0.1:18443/metrics 2>/dev/null || true)"
  kill "${PF_PID}" >/dev/null 2>&1 || true
  wait "${PF_PID}" 2>/dev/null || true
  METRICS_OUT="${METRICS_OUT}
${POD_METRICS}"
done
for metric in modeldock_pool_projected_namespaces modeldock_pool_ready modeldock_model_versions modeldock_webhook_requests_total modeldock_model_mount_injections_total modeldock_cert_expiry_timestamp_seconds; do
  if grep -q "^${metric}" <<<"${METRICS_OUT}"; then
    pass "F1: metric ${metric} exported"
  else
    fail "F1: metric ${metric} missing from /metrics"
  fi
done

echo ""
if ((failures > 0)); then
  printf '\033[31m%d feature check(s) failed\033[0m\n' "${failures}"
  exit 1
fi
printf '\033[32mAll F1-F8 feature checks passed!\033[0m\n'
