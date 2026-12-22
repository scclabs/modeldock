#!/usr/bin/env bash
# End-to-end test against a real cluster with modeldock installed.
#
# It provisions a scratch directory from an NFS StorageClass (csi-driver-nfs),
# publishes a base model and a LoRA adapter into it with modeldock-publish
# (and checks that unsafe directories are refused), projects the directory as
# a ClusterModelPool into labelled test namespaces and checks mounting,
# read-only enforcement, admission denials, the ValidatingAdmissionPolicy,
# Released re-arm and cleanup. Everything it creates is prefixed with
# $E2E_PREFIX and removed on exit unless E2E_KEEP=1.
set -euo pipefail

P="${E2E_PREFIX:-mde2e}"
RELEASE_NS="${MODELDOCK_NAMESPACE:-modeldock-system}"
STORAGE_CLASS="${E2E_STORAGE_CLASS:-shared-nfs}"
BUSYBOX="${E2E_BUSYBOX_IMAGE:-busybox:1.36}"
TIMEOUT="${E2E_TIMEOUT:-180}"

DATA_NS="${P}-data"   # holds the read-write scratch volume and the publisher
T1="${P}-t1"          # selected tenant
T2="${P}-t2"          # unselected tenant
T3="${P}-t3"          # selected tenant that gets deleted
SEL_KEY="modeldock.scclabs.dev/e2e"
POOL="${P}-csi"
BASE="${P}-base"      # FullWeight, v1 (default) + v2 Ready, v3 Preparing
LORA="${P}-lora"      # LoRAAdapter on ${BASE} v1
BAD="${P}-bad"        # FullWeight whose staging directories must be refused
CLAIM="modeldock-pool-${POOL}"
ENV_BASE="MODEL_$(echo "${BASE}" | tr 'a-z-' 'A-Z_')_DIR"
ENV_LORA="MODEL_$(echo "${LORA}" | tr 'a-z-' 'A-Z_')_DIR"
# A minimal valid safetensors file: one BF16 tensor "w" of shape [4].
SAFETENSORS_B64="NwAAAAAAAAB7InciOnsiZHR5cGUiOiJCRjE2Iiwic2hhcGUiOls0XSwiZGF0YV9vZmZzZXRzIjpbMCw4XX19QkJCQkJCQkI="

failures=0
log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; failures=$((failures + 1)); }
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@" >/dev/null 2>&1; then pass "${desc}"; else fail "${desc}"; fi
}
eventually() { # eventually <description> <command...>; retries until TIMEOUT
  local desc="$1"; shift
  local deadline=$((SECONDS + TIMEOUT))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS > deadline)); then fail "${desc} (timed out after ${TIMEOUT}s)"; return 1; fi
    sleep 3
  done
  pass "${desc}"
}
denied() { # denied <description> <expected substring> <command...>
  local desc="$1" want="$2"; shift 2
  local out
  if out="$("$@" 2>&1)"; then fail "${desc}: request was allowed"; return; fi
  if grep -qF -- "${want}" <<<"${out}"; then pass "${desc}"; else fail "${desc}: unexpected error: ${out}"; fi
}

cleanup() {
  if [[ "${E2E_KEEP:-0}" == "1" ]]; then echo "E2E_KEEP=1: leaving test resources in place"; return; fi
  log "Cleaning up"
  kubectl delete ns "${T1}" "${T2}" "${T3}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clustermodel "${LORA}" "${BASE}" "${BAD}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clustermodelpool "${POOL}" --ignore-not-found --timeout=120s >/dev/null 2>&1 || true
  kubectl delete clusterrolebinding "${P}-publisher" --ignore-not-found >/dev/null 2>&1 || true
  kubectl delete ns "${DATA_NS}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# jp <want> <kubectl args...>: true when the kubectl output equals want.
# Polling helpers must re-run kubectl on every attempt, so never pass a "$(...)"
# to eventually.
jp() { local want="$1"; shift; [[ "$(kubectl "$@" 2>/dev/null)" == "${want}" ]]; }
pvc_phase() { kubectl -n "$1" get pvc "${CLAIM}" -o jsonpath='{.status.phase}' 2>/dev/null; }
pvc_bound() { [[ "$(pvc_phase "$1")" == "Bound" ]]; }
pvc_gone() { ! kubectl -n "$1" get pvc "${CLAIM}" >/dev/null 2>&1; }
pvc_terminating() { [[ -n "$(kubectl -n "$1" get pvc "${CLAIM}" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null)" ]]; }
pv_gone() { ! kubectl get pv "pv-modeldock-${POOL}-$1" >/dev/null 2>&1; }
pod_ready() { kubectl -n "$1" wait pod "$2" --for=condition=Ready --timeout=5s; }
in_pod() { local ns="$1" pod="$2"; shift 2; kubectl -n "${ns}" exec "${pod}" -- sh -c "$*"; }

mount_pod() { # mount_pod <ns> <name> <mounts-json>
  cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $2
  namespace: $1
  annotations:
    modeldock.scclabs.dev/mounts: '$3'
spec:
  terminationGracePeriodSeconds: 1
  containers:
    - name: main
      image: ${BUSYBOX}
      command: [sleep, "3600"]
YAML
}

log "Preflight"
kubectl -n "${RELEASE_NS}" rollout status deploy -l app.kubernetes.io/name=modeldock --timeout=60s >/dev/null 2>&1 ||
  kubectl -n "${RELEASE_NS}" wait deploy -l app.kubernetes.io/name=modeldock --for=condition=Available --timeout=60s
IMAGE="${MODELDOCK_IMAGE:-$(kubectl -n "${RELEASE_NS}" get deploy -l app.kubernetes.io/name=modeldock \
  -o jsonpath='{.items[0].spec.template.spec.containers[0].image}')}"
ADMIN_ROLE="$(kubectl get clusterrole -l app.kubernetes.io/name=modeldock -o name | grep -- '-admin$' | head -1)"
echo "image=${IMAGE} adminRole=${ADMIN_ROLE} storageClass=${STORAGE_CLASS}"

log "Provisioning scratch storage"
kubectl create ns "${DATA_NS}" >/dev/null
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
YAML
kubectl -n "${DATA_NS}" wait pvc store --for=jsonpath='{.status.phase}'=Bound --timeout="${TIMEOUT}s" >/dev/null
PV="$(kubectl -n "${DATA_NS}" get pvc store -o jsonpath='{.spec.volumeName}')"
SERVER="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.server}')"
SHARE="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.share}')"
SUBDIR="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.subdir}')"
ROOT="${SHARE%/}/${SUBDIR}"
echo "scratch=${SERVER}:${ROOT}"

log "Creating pool and models"
kubectl apply -f - >/dev/null <<YAML
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModelPool
metadata:
  name: ${POOL}
spec:
  displayName: modeldock e2e
  capacity: 1Gi
  namespaceSelector:
    matchLabels:
      ${SEL_KEY}: "${P}"
  mountOptions: [vers=3]
  source:
    csi:
      driver: nfs.csi.k8s.io
      volumeAttributes:
        server: ${SERVER}
        share: ${ROOT}/published
---
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: ${BASE}
spec:
  displayName: e2e base model
  poolRef: ${POOL}
  versions:
    - version: v1
    - version: v2
    - version: v3
---
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: ${LORA}
spec:
  displayName: e2e LoRA adapter
  poolRef: ${POOL}
  artifactType: LoRAAdapter
  baseModelRef:
    name: ${BASE}
    version: v1
  versions:
    - version: v1
---
apiVersion: modeldock.scclabs.dev/v1alpha1
kind: ClusterModel
metadata:
  name: ${BAD}
spec:
  displayName: e2e unsafe model
  poolRef: ${POOL}
  versions:
    - version: pickle
    - version: symlink
YAML
check "versions start as Preparing" \
  test "$(kubectl get clustermodel "${BASE}" -o jsonpath='{.spec.versions[0].state}')" = Preparing

kubectl -n "${DATA_NS}" create sa publisher >/dev/null
kubectl create clusterrolebinding "${P}-publisher" --clusterrole="${ADMIN_ROLE#clusterrole.rbac.authorization.k8s.io/}" \
  --serviceaccount="${DATA_NS}:publisher" >/dev/null
publish_step() { # publish_step <container> <args...>
  local name="$1"; shift
  printf '    - name: %s\n      image: %s\n      securityContext: {runAsUser: 0}\n      args: [' "${name}" "${IMAGE}"
  local first=1; for a in "$@"; do ((first)) || printf ', '; printf '"%s"' "${a}"; first=0; done
  printf ']\n      command: [/modeldock-publish]\n      volumeMounts: [{name: store, mountPath: /store}]\n'
}
publisher_pod() { # publisher_pod <name> <stage script>; containers follow on stdin
  cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $1
  namespace: ${DATA_NS}
spec:
  serviceAccountName: publisher
  restartPolicy: Never
  volumes:
    - name: store
      persistentVolumeClaim: {claimName: store}
  initContainers:
    - name: stage
      image: ${BUSYBOX}
      volumeMounts: [{name: store, mountPath: /store}]
      command:
        - sh
        - -ec
        - |
$(sed 's/^/          /' <<<"$2")
YAML
}

log "Scenario 8: modeldock-publish refuses unsafe directories"
{
  publisher_pod bad-publisher "
st=/store/staging/${BAD}
mkdir -p \$st/pickle \$st/symlink /store/outside
echo ${SAFETENSORS_B64} | base64 -d > \$st/pickle/model.safetensors
echo pickle > \$st/pickle/pytorch_model.bin
echo ${SAFETENSORS_B64} | base64 -d > \$st/symlink/model.safetensors
echo secret > /store/outside/secret.json
ln -s /store/outside/secret.json \$st/symlink/escape.json"
  echo '  containers:'
  publish_step pickle publish --root /store --model "${BAD}" --version pickle
  publish_step symlink publish --root /store --model "${BAD}" --version symlink
} | kubectl apply -f - >/dev/null
eventually "unsafe publisher pod failed" \
  jp Failed -n "${DATA_NS}" get pod bad-publisher -o jsonpath='{.status.phase}'
check "pickle weights are refused" bash -c \
  "kubectl -n ${DATA_NS} logs bad-publisher -c pickle | grep -q 'unsafe pickle weight'"
check "symlink escape is refused" bash -c \
  "kubectl -n ${DATA_NS} logs bad-publisher -c symlink | grep -q 'escapes model root'"
check "refused versions stay Preparing" \
  jp "Preparing Preparing" get clustermodel "${BAD}" -o jsonpath='{.spec.versions[*].state}'

log "Publishing the base model and the LoRA adapter"
{
  publisher_pod publisher "
for v in v1 v2; do
  d=/store/staging/${BASE}/\$v
  mkdir -p \$d
  echo ${SAFETENSORS_B64} | base64 -d > \$d/model.safetensors
  echo '{\"architectures\":[\"Qwen3ForCausalLM\"],\"torch_dtype\":\"bfloat16\",\"max_position_embeddings\":32768}' > \$d/config.json
  echo '{\"chat_template\":\"{{ messages }}\"}' > \$d/tokenizer_config.json
  echo base-\$v > \$d/version.txt
done
d=/store/staging/${LORA}/v1
mkdir -p \$d
echo ${SAFETENSORS_B64} | base64 -d > \$d/adapter_model.safetensors
echo '{\"r\":8,\"lora_alpha\":16,\"target_modules\":[\"q_proj\",\"v_proj\"],\"base_model_name_or_path\":\"${BASE}\"}' > \$d/adapter_config.json
echo lora-v1 > \$d/version.txt
mkdir -p /store/published"
  echo '  containers:'
  publish_step base-v1 publish --root /store --model "${BASE}" --version v1 --set-default --dedup
  publish_step base-v2 publish --root /store --model "${BASE}" --version v2 --dedup
  publish_step lora-v1 publish --root /store --model "${LORA}" --version v1 --set-default
} | kubectl apply -f - >/dev/null
eventually "publisher pod succeeded" \
  jp Succeeded -n "${DATA_NS}" get pod publisher -o jsonpath='{.status.phase}' || {
  kubectl -n "${DATA_NS}" logs publisher --all-containers || true
  exit 1
}
check "${BASE} v1 and v2 are Ready, v3 stays Preparing" \
  jp "Ready Ready Preparing" get clustermodel "${BASE}" -o jsonpath='{.spec.versions[*].state}'
check "${BASE} defaultVersion is v1" jp v1 get clustermodel "${BASE}" -o jsonpath='{.spec.defaultVersion}'
check "base v2 shares its weights with v1 through blobs/" bash -c \
  "kubectl -n ${DATA_NS} logs publisher -c base-v2 | grep -q 'dedup: 1 shards shared'"
MODELS="$(kubectl get clustermodel "${BASE}" "${LORA}" -o json)"
check "publish records digest, ServingProfile and LoRASpec" python3 -c '
import json, sys
items = {m["metadata"]["name"]: m for m in json.loads(sys.argv[1])["items"]}
base = items[sys.argv[2]]["spec"]["versions"][0]
assert base["digest"].startswith("sha256:"), base
sp = base["servingProfile"]
assert sp["architecture"] == "Qwen3ForCausalLM" and sp["precision"] == "BF16" and sp["hasChatTemplate"], sp
assert sp["serializationFormat"] == "safetensors" and base["shardCount"] == 1, base
lora = items[sys.argv[3]]["spec"]["versions"][0]
assert lora["loraSpec"]["rank"] == 8 and lora["loraSpec"]["alpha"] == 16, lora
' "${MODELS}" "${BASE}" "${LORA}"
eventually "${LORA} resolves its base model" \
  jp True get clustermodel "${LORA}" -o jsonpath='{.status.conditions[?(@.type=="BaseModelResolved")].status}'
eventually "${BASE} reports two ready versions" \
  jp 2 get clustermodel "${BASE}" -o jsonpath='{.status.readyVersions}'

log "Projecting the pool into tenant namespaces"
kubectl create ns "${T1}" >/dev/null
kubectl create ns "${T2}" >/dev/null
kubectl label ns "${T1}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T1} is Bound" pvc_bound "${T1}"
check "no shadow PVC in unselected ${T2}" pvc_gone "${T2}"
PVJSON="$(kubectl get pv "pv-modeldock-${POOL}-${T1}" -o json)"
check "shadow PV is Retain/ReadOnlyMany/read-only with ro option" python3 -c '
import json, sys
pv = json.loads(sys.argv[1])["spec"]
assert pv["persistentVolumeReclaimPolicy"] == "Retain", pv
assert pv["accessModes"] == ["ReadOnlyMany"], pv
assert pv["csi"]["readOnly"] is True, pv
assert "ro" in pv["mountOptions"] and "vers=3" in pv["mountOptions"], pv
assert pv["csi"]["volumeHandle"].endswith(sys.argv[2]), pv
' "${PVJSON}" "${T1}"
eventually "pool reports a projected namespace" \
  jp 1 get clustermodelpool "${POOL}" -o jsonpath='{.status.projectedNamespaces}'

log "Scenario 1: base model and LoRA adapter from one pool"
mount_pod "${T1}" m-pod "[{\"name\":\"${BASE}\",\"mountPath\":\"/models/base\"},{\"name\":\"${LORA}\",\"mountPath\":\"/models/lora\"}]" |
  kubectl apply -f - >/dev/null
eventually "model pod is Ready" pod_ready "${T1}" m-pod
POD="$(kubectl -n "${T1}" get pod m-pod -o json)"
check "one volume, two read-only subPath mounts, two env vars" python3 -c '
import json, sys
pod, claim, base, lora, env_base, env_lora = json.loads(sys.argv[1]), *sys.argv[2:]
vols = [v for v in pod["spec"]["volumes"] if v.get("persistentVolumeClaim", {}).get("claimName") == claim]
assert len(vols) == 1 and vols[0]["persistentVolumeClaim"]["readOnly"], vols
c = pod["spec"]["containers"][0]
mounts = {m["mountPath"]: m for m in c["volumeMounts"] if m["name"] == vols[0]["name"]}
assert mounts["/models/base"]["subPath"] == base + "/v1" and mounts["/models/base"]["readOnly"], mounts
assert mounts["/models/lora"]["subPath"] == lora + "/v1" and mounts["/models/lora"]["readOnly"], mounts
env = {e["name"]: e.get("value") for e in c.get("env", [])}
assert env[env_base] == "/models/base" and env[env_lora] == "/models/lora", env
assert pod["metadata"]["annotations"]["modeldock.scclabs.dev/injected"] == "true"
' "${POD}" "${CLAIM}" "${BASE}" "${LORA}" "${ENV_BASE}" "${ENV_LORA}"
check "reads ${BASE}/v1" jp base-v1 -n "${T1}" exec m-pod -- sh -c "cat \$${ENV_BASE}/version.txt"
check "reads ${LORA}/v1" jp lora-v1 -n "${T1}" exec m-pod -- cat /models/lora/version.txt
check "model mount is read-only" \
  jp denied -n "${T1}" exec m-pod -- sh -c 'touch /models/base/x 2>/dev/null && echo wrote || echo denied'

log "Scenario 2: wildcard pool mount"
mount_pod "${T1}" pool-pod '[{"pool":"*","mountPath":"/models"}]' | kubectl apply -f - >/dev/null
eventually "pool pod is Ready" pod_ready "${T1}" pool-pod
check "sees ${BASE}/current" jp base-v1 -n "${T1}" exec pool-pod -- cat "/models/${POOL}/${BASE}/current/version.txt"
check "sees ${BASE}/v2" jp base-v2 -n "${T1}" exec pool-pod -- cat "/models/${POOL}/${BASE}/v2/version.txt"
check "MODELDOCK_MODELS_DIR is /models" jp /models -n "${T1}" exec pool-pod -- sh -c 'echo $MODELDOCK_MODELS_DIR'
check "cannot see staging/ or blobs/" \
  jp 0 -n "${T1}" exec pool-pod -- sh -c "ls -a /models/${POOL}/ | grep -c -e staging -e blobs -e outside || true"
check "unpublished versions are absent" \
  jp absent -n "${T1}" exec pool-pod -- sh -c "test -e /models/${POOL}/${BAD} && echo present || echo absent"
check "pool mount is read-only" \
  jp denied -n "${T1}" exec pool-pod -- sh -c "touch /models/${POOL}/x 2>/dev/null && echo wrote || echo denied"

log "Scenario 3: admission denials"
denied "Preparing version is refused" "Preparing" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny "[{\"name\":\"${BASE}\",\"version\":\"v3\",\"mountPath\":\"/d\"}]")
denied "unknown model is refused" "not found" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny '[{"name":"no-such-model","mountPath":"/d"}]')
denied "unknown version is refused" "has no version" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny "[{\"name\":\"${BASE}\",\"version\":\"v9\",\"mountPath\":\"/d\"}]")
denied "unselected namespace is refused" "${T2}" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T2}" deny "[{\"name\":\"${BASE}\",\"mountPath\":\"/d\"}]")
denied "LoRA on a different base version is refused" "requires base model" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny \
    "[{\"name\":\"${BASE}\",\"version\":\"v2\",\"mountPath\":\"/b\"},{\"name\":\"${LORA}\",\"mountPath\":\"/l\"}]")
denied "system mountPath is refused" "/etc" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny "[{\"name\":\"${BASE}\",\"mountPath\":\"/etc\"}]")
denied "malformed annotation is refused" "modeldock.scclabs.dev/mounts" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny '[{"name":1}]')

log "Scenario 4: managed volumes are protected"
kubectl -n "${T1}" create rolebinding tenant-edit --clusterrole=edit --serviceaccount="${T1}:default" >/dev/null
TENANT=(--as="system:serviceaccount:${T1}:default")
denied "tenant cannot delete the shadow PVC" "modeldock manages" \
  kubectl "${TENANT[@]}" -n "${T1}" delete pvc "${CLAIM}" --dry-run=server
denied "tenant cannot squat a modeldock-pool-* name" "modeldock manages" \
  kubectl "${TENANT[@]}" -n "${T1}" create --dry-run=server -f - < <(cat <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: modeldock-pool-squat
spec:
  accessModes: [ReadOnlyMany]
  resources: {requests: {storage: 1Gi}}
YAML
)
kubectl -n "${T1}" delete pod m-pod pool-pod --wait=true >/dev/null
OLD_UID="$(kubectl -n "${T1}" get pvc "${CLAIM}" -o jsonpath='{.metadata.uid}')"
check "an exempt admin can delete the shadow PVC" \
  kubectl --as=modeldock-e2e-admin --as-group=system:masters -n "${T1}" delete pvc "${CLAIM}" --wait=true
eventually "controller recreates the PVC and re-arms the Released PV" bash -c "
  uid=\$(kubectl -n ${T1} get pvc ${CLAIM} -o jsonpath='{.metadata.uid}') &&
  [ -n \"\$uid\" ] && [ \"\$uid\" != ${OLD_UID} ] &&
  [ \"\$(kubectl -n ${T1} get pvc ${CLAIM} -o jsonpath='{.status.phase}')\" = Bound ]"

log "Scenario 5: removing the namespace label"
mount_pod "${T1}" holder '[{"pool":"*","mountPath":"/models"}]' | kubectl apply -f - >/dev/null
eventually "holder pod is Ready" pod_ready "${T1}" holder
kubectl label ns "${T1}" "${SEL_KEY}-" >/dev/null
eventually "PVC is Terminating while the pod still uses it" pvc_terminating "${T1}"
check "running pod still reads data" test "$(in_pod "${T1}" holder "cat /models/${POOL}/${BASE}/v1/version.txt")" = base-v1
kubectl -n "${T1}" delete pod holder --wait=true >/dev/null
eventually "PVC is removed after the pod exits" pvc_gone "${T1}"
eventually "PV is removed" pv_gone "${T1}"

log "Scenario 6: deleting a namespace"
kubectl create ns "${T3}" >/dev/null
kubectl label ns "${T3}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T3} is Bound" pvc_bound "${T3}"
kubectl delete ns "${T3}" --wait=false >/dev/null
eventually "PV of the deleted namespace is removed" pv_gone "${T3}"

log "Scenario 7: pool deletion is blocked by models"
kubectl label ns "${T1}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T1} is Bound again" pvc_bound "${T1}"
kubectl delete clustermodelpool "${POOL}" --wait=false >/dev/null
eventually "pool reports DeletionBlocked" \
  jp True get clustermodelpool "${POOL}" -o jsonpath='{.status.conditions[?(@.type=="DeletionBlocked")].status}'
check "shadow PVC survives while models exist" pvc_bound "${T1}"
kubectl delete clustermodel "${LORA}" "${BASE}" "${BAD}" >/dev/null
eventually "pool is deleted after its models" bash -c "! kubectl get clustermodelpool ${POOL}"
check "shadow PVC is removed with the pool" pvc_gone "${T1}"
eventually "shadow PV is removed with the pool" pv_gone "${T1}"

echo
if ((failures > 0)); then
  printf '\033[31m%d check(s) failed\033[0m\n' "${failures}"
  exit 1
fi
printf '\033[32mAll checks passed\033[0m\n'
