#!/usr/bin/env bash
# 소비자 파드 매니페스트를 낸다. 사용: consumer-pod.sh <구성 unbounded|c1|c2|c3> <회차 이름> <토픽>
set -euo pipefail
CFG=$1; RUN=$2; TOPIC=$3
NODE_IP=${KEXP_NODE_IP:-192.168.5.15}
case "$CFG" in
  unbounded) RES='requests: {memory: 128Mi}'; OPTS='' ;;
  c1) RES='requests: {memory: 384Mi}
        limits: {memory: 384Mi}'; OPTS='' ;;
  c2) RES='requests: {memory: 384Mi}
        limits: {memory: 384Mi}'; OPTS='-XX:MaxRAMPercentage=75' ;;
  c3) RES='requests: {memory: 384Mi}
        limits: {memory: 384Mi}'; OPTS='-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError' ;;
  *) echo "unknown cfg $CFG" >&2; exit 2 ;;
esac
cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: kexp-consumer
  namespace: kexp
  labels: {app: kexp-consumer, cfg: $CFG}
spec:
  restartPolicy: Always
  terminationGracePeriodSeconds: 5
  containers:
    - name: consumer
      image: kexp-app:local
      imagePullPolicy: Never
      args: ["consumer", "--spring.kafka.bootstrap-servers=$NODE_IP:29092", "--app.topic=$TOPIC", "--app.out=/out"]
      env:
        - {name: JAVA_OPTS, value: "$OPTS"}
      volumeMounts: [{name: out, mountPath: /out}]
      resources:
        $RES
  volumes:
    - name: out
      hostPath: {path: /tmp/kexp-runs/$RUN, type: DirectoryOrCreate}
YAML
