#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-kafka-dev}"
CLUSTER="${CLUSTER:-my-cluster}"
POOL="${POOL:-dual-role}"
TOPIC="${TOPIC:-orders.created}"
REPLICAS="${1:-}"

if [[ -z "$REPLICAS" || ! "$REPLICAS" =~ ^[0-9]+$ || "$REPLICAS" -lt 1 ]]; then
  echo "Usage: $0 <replica-count>"
  echo "Example: $0 3"
  exit 1
fi

# Calculate safe replication factor and min.insync.replicas
if [[ "$REPLICAS" -ge 3 ]]; then
  RF=3
  MIN_ISR=2
elif [[ "$REPLICAS" -eq 2 ]]; then
  RF=2
  MIN_ISR=1
else
  RF=1
  MIN_ISR=1
fi

echo "Scaling $CLUSTER ($POOL pool) in $NAMESPACE to $REPLICAS node(s)..."
echo "Setting default/internal replication factor=$RF, min.insync.replicas=$MIN_ISR"

# 1. Scale the KafkaNodePool if it exists, otherwise patch the Kafka CR directly
if oc get kafkanodepool "$POOL" -n "$NAMESPACE" >/dev/null 2>&1; then
  oc patch kafkanodepool "$POOL" -n "$NAMESPACE" --type=merge \
    -p "{\"spec\":{\"replicas\":${REPLICAS}}}"
else
  oc patch kafka "$CLUSTER" -n "$NAMESPACE" --type=merge \
    -p "{\"spec\":{\"kafka\":{\"replicas\":${REPLICAS}}}}"
fi

# 2. Adjust Kafka broker replication config to match the new cluster size
oc patch kafka "$CLUSTER" -n "$NAMESPACE" --type=merge -p "{
  \"spec\": {
    \"kafka\": {
      \"config\": {
        \"offsets.topic.replication.factor\": ${RF},
        \"transaction.state.log.replication.factor\": ${RF},
        \"transaction.state.log.min.isr\": ${MIN_ISR},
        \"default.replication.factor\": ${RF},
        \"min.insync.replicas\": ${MIN_ISR}
      }
    }
  }
}"

echo "Waiting for Kafka node pods to roll out..."
oc rollout status statefulset/"${CLUSTER}-${POOL}" -n "$NAMESPACE" --timeout=5m 2>/dev/null || \
  oc wait kafka/"$CLUSTER" -n "$NAMESPACE" --for=condition=Ready --timeout=5m

# 3. Reassign existing topic partitions to match the new RF and balance leaders
if oc get kafkatopic "$TOPIC" -n "$NAMESPACE" >/dev/null 2>&1; then
  echo "Reassigning partitions for topic '$TOPIC' to replication factor $RF..."
  oc exec -i -n "$NAMESPACE" "${CLUSTER}-${POOL}-0" -- bash -c "
    cat <<EOF > /tmp/reassign.json
{
  \"version\": 1,
  \"partitions\": [
    {\"topic\": \"${TOPIC}\", \"partition\": 0, \"replicas\": $(seq 0 $((RF - 1)) | paste -sd, | sed 's/.*/[&]/')},
    {\"topic\": \"${TOPIC}\", \"partition\": 1, \"replicas\": $(for i in $(seq 0 $((RF - 1))); do echo $(( (i + 1) % RF )); done | paste -sd, | sed 's/.*/[&]/')},
    {\"topic\": \"${TOPIC}\", \"partition\": 2, \"replicas\": $(for i in $(seq 0 $((RF - 1))); do echo $(( (i + 2) % RF )); done | paste -sd, | sed 's/.*/[&]/')}
  ]
}
EOF
    bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
      --reassignment-json-file /tmp/reassign.json --execute >/dev/null
    sleep 3
    bin/kafka-leader-election.sh --bootstrap-server localhost:9092 \
      --election-type preferred --all-topic-partitions >/dev/null 2>&1 || true
  "
  echo "Current topic state for '$TOPIC':"
  oc exec -n "$NAMESPACE" "${CLUSTER}-${POOL}-0" -- \
    bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
fi

echo "Current pods in $NAMESPACE:"
oc get pods -n "$NAMESPACE" -l strimzi.io/cluster="$CLUSTER"
