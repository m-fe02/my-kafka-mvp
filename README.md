# My Kafka MVP

A minimal Kafka producer/consumer MVP running on OpenShift in the `kafka-dev` namespace, using Red Hat AMQ Streams (`registry.redhat.io/amq-streams/kafka-42-rhel9`).

## Repository Contents

| File | Description |
|---|---|
| `01-kafka-cluster.yaml` | Kafka cluster (`my-cluster`) managed by the Red Hat AMQ Streams Operator |
| `02-kafka-topic.yaml` | Kafka topic (`orders.created`) |
| `producer.yaml` | `order-producer` Deployment emitting a JSON order event every 2 seconds |
| `consumer.yaml` | `inventory-consumer` Deployment reading from `orders.created` (`group: inventory-group`) |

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
3. Tail live consumer logs:
   ```bash
   oc logs -f deployment/inventory-consumer -n kafka-dev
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

### 2. `oc apply -f file1.yaml file2.yaml` returns `Unexpected args`
**Cause:** `oc apply -f` accepts a single file or directory per `-f` flag.

**Fix:** Apply the entire directory (`oc apply -f .`) or repeat `-f` before each filename:
```bash
oc apply -f 01-kafka-cluster.yaml -f 02-kafka-topic.yaml -f consumer.yaml -f producer.yaml
```

---

### 3. Checking Image Pull or Pod Crash Errors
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
