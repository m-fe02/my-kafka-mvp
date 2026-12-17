# My Kafka MVP

A minimal Kafka producer/consumer MVP running on OpenShift in the `kafka-dev` namespace, using Red Hat AMQ Streams (`registry.redhat.io/amq-streams/kafka-42-rhel9`).

Designed as both a **learning environment** and a **lightweight reproducer lab** for simulating customer Kafka issues (replication misconfigurations, leader election, consumer rebalances, and KRaft quorum loss).

## Repository Contents

| File | Description |
|---|---|
| `01-kafka-cluster.yaml` | Kafka cluster (`my-cluster`) managed by the Red Hat AMQ Streams Operator |
| `02-kafka-topic.yaml` | Kafka topic (`orders.created`, 3 partitions, `replicas: 1` by default) |
| `producer.yaml` | `order-producer` Deployment emitting a JSON order event every 2 seconds |
| `consumer.yaml` | `inventory-consumer` Deployment reading from `orders.created` (`group: inventory-group`) |
| `scale-cluster.sh` | Helper script to scale Kafka nodes, update replication/ISR settings, reassign partitions, and balance leaders |

---

## Architecture Notes: Single-Node vs. Multi-Node

Even at **1 replica**, this setup is technically a **single-node Kafka cluster**:
- **`my-cluster-dual-role-0`**: A single Kafka pod acting as both the **controller** (managing metadata and cluster state via KRaft) and the **broker** (storing partitions and serving clients).
- **`my-cluster-entity-operator`**: Reconciles `KafkaTopic` and user custom resources.

This keeps local resource usage low while providing the exact same Kafka API, topics, partitions, and consumer groups as a production multi-broker cluster.

---

## Quick Start

1. Apply all manifests in the directory:
   ```bash
   oc apply -f .
   ```
   *(Note: `oc apply -f` only accepts one path per `-f` flag. Use `-f .` for the whole directory, or repeat `-f` for each file.)*
2. Check pod status:
   ```bash
   oc get pods -n kafka-dev
   ```
3. Describe the topic:
   ```bash
   oc exec -n kafka-dev my-cluster-dual-role-0 -- \
     bin/kafka-topics.sh --bootstrap-server localhost:9092 \
     --describe --topic orders.created
   ```
4. Tail live consumer logs:
   ```bash
   oc logs -f deployment/inventory-consumer -n kafka-dev
   ```

---

## Scaling the Cluster

The repository defaults to a **1-node cluster** to keep resource usage low. Use `scale-cluster.sh` whenever you need to scale up to a multi-broker cluster (for example, to reproduce leader election, ISR shrinking, or broker failover issues).

The script scales the `KafkaNodePool` (or `Kafka` resource), updates broker replication settings (`offsets.topic.replication.factor`, `transaction.state.log.replication.factor`, `transaction.state.log.min.isr`, `default.replication.factor`, and `min.insync.replicas`), reassigns partitions for `orders.created`, and triggers a preferred leader election:

| Nodes | Replication Factor (`RF`) | `min.insync.replicas` (`MIN_ISR`) |
|---|---|---|
| `1` | `1` | `1` |
| `2` | `2` | `1` |
| `3+` | `3` | `2` |

### Usage

Make the script executable once:
```bash
chmod +x scale-cluster.sh
```

Scale up to 3 nodes:
```bash
./scale-cluster.sh 3
```

Override defaults via environment variables if needed:
```bash
NAMESPACE=kafka-dev CLUSTER=my-cluster POOL=dual-role TOPIC=orders.created ./scale-cluster.sh 3
```

> **Important (Dual-Role Scaling Down):** Because `dual-role` pods act as **both** KRaft controllers and brokers, scaling down directly from `3` to `1` breaks the KRaft quorum. To return to a clean 1-node cluster, use the **Clean Reset** procedure under [Troubleshooting #2](#2-kraft-quorum-loss-when-scaling-dual-role-nodes-down-3--1) instead of `./scale-cluster.sh 1`.

---

### Why Partition Reassignment Is Necessary (Common Misconfiguration)
When a Kafka cluster scales from `1` node to `3` nodes, updating the broker config sets `min.insync.replicas=2`, **but existing topics created at 1 node remain pinned to `ReplicationFactor: 1`**. This creates a classic real-world misconfiguration:
- If a producer writes with `acks=all`, Kafka rejects writes with `NotEnoughReplicasException` because only 1 replica exists while 2 are required.
- Even after replicas are added to brokers `1` and `2`, all partitions often remain led by broker `0` until a preferred leader election runs.

`scale-cluster.sh` handles this automatically. If you ever need to fix it manually on a 3-node cluster:

1. Reassign `orders.created` partitions across brokers `0`, `1`, and `2`:
   ```bash
   oc exec -i -n kafka-dev my-cluster-dual-role-0 -- bash -c 'cat <<EOF> /tmp/reassign.json
   {
     "version": 1,
     "partitions": [
       {"topic": "orders.created", "partition": 0, "replicas": [0, 1, 2]},
       {"topic": "orders.created", "partition": 1, "replicas": [1, 2, 0]},
       {"topic": "orders.created", "partition": 2, "replicas": [2, 0, 1]}
     ]
   }
   EOF
   bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
     --reassignment-json-file /tmp/reassign.json --execute'
   ```
2. Trigger a preferred leader election to balance leadership across all brokers:
   ```bash
   oc exec -n kafka-dev my-cluster-dual-role-0 -- \
     bin/kafka-leader-election.sh --bootstrap-server localhost:9092 \
     --election-type preferred --all-topic-partitions
   ```
3. Verify `ReplicationFactor: 3`, `Isr: 0,1,2`, and distinct leaders (`0`, `1`, `2`):
   ```bash
   oc exec -n kafka-dev my-cluster-dual-role-0 -- \
     bin/kafka-topics.sh --bootstrap-server localhost:9092 \
     --describe --topic orders.created
   ```

---

## Troubleshooting

### 1. `ErrImagePull` / `ImagePullBackOff` on `:latest` tag
**Cause:** Red Hat disables the `:latest` tag on `registry.redhat.io/amq-streams/kafka-42-rhel9` by policy. Omitting the tag causes Kubernetes to append `:latest` automatically, which also fails.

**Fix:** Pin `producer.yaml` and `consumer.yaml` to an explicit `@sha256:...` digest (or explicit version tag). Because the AMQ Streams Operator already caches the broker digest on the node, reusing it starts pods immediately with no external pull.

Check the digest currently used by the broker pod:
```bash
oc get pod my-cluster-dual-role-0 -n kafka-dev -o jsonpath='{.spec.containers[0].image}'
```

Or check available tags/digests directly from the registry using `skopeo`:
```bash
skopeo login registry.redhat.io
skopeo list-tags docker://registry.redhat.io/amq-streams/kafka-42-rhel9
skopeo inspect docker://registry.redhat.io/amq-streams/kafka-42-rhel9:<TAG> | grep -E '"Digest"|"Name"'
```
*(You can also browse `catalog.redhat.com` and search for `amq-streams/kafka-42-rhel9`.)*

---

### 2. KRaft Quorum Loss When Scaling Dual-Role Nodes Down (`3 → 1`)
**Symptoms:**
- `kafka-topics.sh --describe` fails with `TimeoutException` or `DisconnectException: Cancelled listPartitionReassignments request ... due to node 0 being disconnected`.
- `oc logs my-cluster-dual-role-0 -n kafka-dev --tail=40` shows:
  ```text
  [RaftManager id=0] Error connecting to node my-cluster-dual-role-1... UnknownHostException
  [RaftManager id=0] Error connecting to node my-cluster-dual-role-2... UnknownHostException
  ```

**Cause:** In a 3-node `dual-role` cluster, all 3 pods participate in the KRaft controller quorum (requiring at least **2 votes** to elect a leader). Scaling the pool directly from `3` to `1` removes pods `-1` and `-2`, leaving pod `-0` unable to reach a quorum even though it reports `1/1 Running`.

**Fix (Clean Reset to a 1-Node Cluster):**
Delete and re-apply the cluster resources so node `0` initializes a fresh single-node KRaft quorum:
```bash
oc delete kafka my-cluster -n kafka-dev
oc delete kafkanodepool dual-role -n kafka-dev
oc apply -f 01-kafka-cluster.yaml
oc apply -f 02-kafka-topic.yaml
```
*(Note: This deletes existing messages in `orders.created`. Your `order-producer` and `inventory-consumer` pods will automatically reconnect once the broker and entity operator are ready.)*

---

### 3. `WARN ... Offset commit failed ... This is not the correct coordinator`
**Cause:** Normal transient warning in consumer logs during broker restarts or cluster scaling. The consumer group coordinator moved while brokers rolled.

**Fix:** No action required—Kafka clients automatically re-discover the new coordinator and resume committing offsets. Verify with:
```bash
oc logs --tail=10 deployment/inventory-consumer -n kafka-dev
```

---

### 4. `oc apply -f file1.yaml file2.yaml` returns `Unexpected args`
**Cause:** `oc apply -f` accepts a single file or directory per `-f` flag.

**Fix:** Apply the entire directory (`oc apply -f .`) or repeat `-f` before each filename:
```bash
oc apply -f 01-kafka-cluster.yaml -f 02-kafka-topic.yaml -f consumer.yaml -f producer.yaml
```

---

### 5. Checking Image Pull or Pod Crash Errors
If a pod is stuck in `ImagePullBackOff`, `ErrImagePull`, or `CrashLoopBackOff`:
```bash
# View recent events (most reliable way to see exact registry pull errors)
oc get events -n kafka-dev --sort-by='.lastTimestamp' | tail -n 15

# View logs from a crashing container
oc logs deployment/order-producer -n kafka-dev
oc logs deployment/inventory-consumer -n kafka-dev

# Delete an orphaned ContainerStatusUnknown pod after a rollout
oc delete pod <pod-name> -n kafka-dev
```
