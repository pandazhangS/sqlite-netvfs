#!/usr/bin/env bash
# Cost-effective k3s S3 verification lab for docs/s3-object-store.md.
#
# Requires: kubectl pointing at k3s, a sidecar image built with --features s3
# (SIDECAR_IMAGE, default netvfs-sidecar:s3) already imported into the node's
# container runtime, and internet access or pre-pulled MinIO / Python images.
#
# Environment overrides:
#   NS=netvfs-s3-lab  SIDECAR_IMAGE=netvfs-sidecar:s3  RUN_ID=<timestamp-pid>
#   WRITE_INTERVAL_MS is fixed in the manifest at 200 ms.
#   CLEANUP=1 deletes the lab namespace at the end.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NS="${NS:-netvfs-s3-lab}"
SIDECAR_IMAGE="${SIDECAR_IMAGE:-netvfs-sidecar:s3}"
MANIFEST="${MANIFEST:-$ROOT/examples/k8s/s3-minio-k3s.yaml}"
RUN_ID="${RUN_ID:-$(date +%s)-$$}"
S3_URL="s3://netvfs-s3-lab/verify-${RUN_ID}"
JOB_NAME="minio-bucket-init-${RUN_ID}"
RESTORE_POD="s3-lab-restore-check-${RUN_ID}"
TMP_MANIFEST="$(mktemp)"
trap 'rm -f "$TMP_MANIFEST"' EXIT

sed \
  -e "s#namespace: netvfs-s3-lab#namespace: ${NS}#g" \
  -e "s#^  name: netvfs-s3-lab\$#  name: ${NS}#" \
  -e "s#minio-bucket-init#${JOB_NAME}#g" \
  -e "s|netvfs-sidecar:s3|${SIDECAR_IMAGE}|g" \
  -e "s#s3://netvfs-s3-lab/verify#${S3_URL}#g" \
  "$MANIFEST" > "$TMP_MANIFEST"

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

gate_code() {
  kubectl -n "$NS" exec pod/s3-lab -c app -- \
    python3 /opt/lab/gate_check.py http://127.0.0.1:9464/ready \
    2>/dev/null | tail -n 1 || true
}

wait_gate() {
  local want="$1"
  local timeout="${2:-60}"
  local code=""
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    code="$(gate_code)"
    if [ "$code" = "$want" ]; then
      echo "$code"
      return 0
    fi
    sleep 1
  done
  echo "gate expected ${want}, last='${code}'" >&2
  return 1
}

ctl_cmd() {
  kubectl -n "$NS" exec pod/s3-lab -c sidecar -- \
    /usr/local/bin/netvfs-sidecar ctl \
    --control tcp:127.0.0.1:9100 --timeout-ms 90000 "$@"
}

count_rows() {
  kubectl -n "$NS" exec pod/s3-lab -c app -- \
    python3 /opt/lab/count_rows.py | tr -d '\r' | tail -n 1
}

echo "== apply lab manifest (namespace=${NS}, image=${SIDECAR_IMAGE}, s3_url=${S3_URL}) =="
kubectl delete pod -n "$NS" s3-lab --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl apply -f "$TMP_MANIFEST"

echo "== wait for MinIO, bucket, and lab pod readiness =="
kubectl -n "$NS" rollout status deployment/minio --timeout=180s
kubectl -n "$NS" wait --for=condition=complete "job/${JOB_NAME}" --timeout=180s
if ! kubectl -n "$NS" wait --for=condition=Ready pod/s3-lab --timeout=180s; then
  kubectl -n "$NS" describe pod s3-lab || true
  kubectl -n "$NS" logs s3-lab -c sidecar --tail=100 || true
  kubectl -n "$NS" logs s3-lab -c app --tail=50 || true
  fail "lab pod did not become ready"
fi

wait_gate 200 60 >/dev/null || fail "initial gate is not open"
echo "== initial flush and S3 status =="
ctl_cmd flush
STATUS="$(ctl_cmd status)"
echo "$STATUS"
echo "$STATUS" | grep -q '"backend":"s3"' || fail "status does not report backend=s3"
echo "$STATUS" | grep -q '"ok":true' || fail "status did not return ok=true"

echo "== fault injection: scale MinIO to 0, keep writing, expect gate 503 =="
kubectl -n "$NS" scale deployment/minio --replicas=0
kubectl -n "$NS" wait --for=delete pod -l app=minio --timeout=60s >/dev/null 2>&1 || true
if ! wait_gate 503 45; then
  ctl_cmd gate || true
  fail "gate did not close while MinIO was unavailable"
fi
ctl_cmd gate || true

echo "== restore MinIO and wait for gate/flush recovery =="
kubectl -n "$NS" scale deployment/minio --replicas=1
kubectl -n "$NS" rollout status deployment/minio --timeout=180s
wait_gate 200 120 >/dev/null || fail "gate did not reopen after MinIO recovery"
ctl_cmd flush
RECOVERED="$(ctl_cmd status)"
echo "$RECOVERED"
echo "$RECOVERED" | grep -q '"ok":true' || fail "status after recovery was not ok"

echo "== flush, then force-delete the lab pod (ephemeral /hot and /cache are lost) =="
EXPECTED_MIN="$(count_rows)"
echo "rows before final flush=${EXPECTED_MIN}"
ctl_cmd flush
kubectl -n "$NS" delete pod s3-lab --grace-period=0 --force --wait=false
for _ in $(seq 1 60); do
  if ! kubectl -n "$NS" get pod s3-lab >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
kubectl -n "$NS" get pod s3-lab >/dev/null 2>&1 && fail "lab pod was not deleted"
sleep 3

echo "== restore from S3 into a fresh Pod and run integrity_check =="
kubectl -n "$NS" delete pod "$RESTORE_POD" --ignore-not-found --wait=true >/dev/null 2>&1 || true
kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${RESTORE_POD}
  namespace: ${NS}
  labels:
    app: s3-lab-restore-check
spec:
  restartPolicy: Never
  initContainers:
    - name: restore
      image: ${SIDECAR_IMAGE}
      imagePullPolicy: IfNotPresent
      args:
        - restore
        - --s3-url
        - ${S3_URL}
        - --s3-endpoint
        - http://minio:9000
        - --s3-region
        - us-east-1
        - --s3-force-path-style
        - --s3-connect-timeout-ms
        - "1000"
        - --s3-request-timeout-ms
        - "10000"
        - --takeover
        - --target
        - /restore/app.db
        - --integrity-check
        - quick
      env:
        - name: AWS_ACCESS_KEY_ID
          valueFrom:
            secretKeyRef:
              name: s3-lab-creds
              key: access-key
        - name: AWS_SECRET_ACCESS_KEY
          valueFrom:
            secretKeyRef:
              name: s3-lab-creds
              key: secret-key
      volumeMounts:
        - name: restore
          mountPath: /restore
  containers:
    - name: verify
      image: python:3.12-alpine
      command:
        - python3
        - /opt/lab/verify_db.py
        - /restore/app.db
        - "${EXPECTED_MIN}"
      volumeMounts:
        - name: restore
          mountPath: /restore
        - name: scripts
          mountPath: /opt/lab
  volumes:
    - name: restore
      emptyDir: {}
    - name: scripts
      configMap:
        name: s3-lab-scripts
EOF

PHASE=""
for _ in $(seq 1 180); do
  PHASE="$(kubectl -n "$NS" get pod "$RESTORE_POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  case "$PHASE" in
    Succeeded|Failed) break ;;
  esac
  sleep 1
done
echo "restore pod phase=${PHASE}"
kubectl -n "$NS" logs "$RESTORE_POD" -c restore || true
VERIFY_LOG="$(kubectl -n "$NS" logs "$RESTORE_POD" -c verify 2>/dev/null || true)"
echo "$VERIFY_LOG"
if [ "$PHASE" != "Succeeded" ]; then
  kubectl -n "$NS" describe pod "$RESTORE_POD" || true
  fail "restore verification pod did not succeed"
fi
echo "$VERIFY_LOG" | grep -q 'integrity=ok' || fail "restored database failed integrity=ok check"

if [ "${CLEANUP:-0}" = "1" ]; then
  echo "== cleanup namespace ${NS} =="
  kubectl delete namespace "$NS" --ignore-not-found
fi

echo "S3 k3s verification PASSED (s3_url=${S3_URL}, rows>=${EXPECTED_MIN})"
