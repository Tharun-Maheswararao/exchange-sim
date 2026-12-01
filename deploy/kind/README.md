# Running on Kubernetes (kind)

The same exchange as the Compose stack, deployed by the Helm chart in [`deploy/helm/exchange-sim`](../helm/exchange-sim) onto a single-node [kind](https://kind.sigs.k8s.io) cluster:
- **Kafka:** the [Strimzi](https://strimzi.io) operator (1.3.x) runs Kafka 4.2.1 in KRaft mode, with 3 combined broker/controller nodes, RF 3 and min ISR 2. The topics are `KafkaTopic` resources.
- **Engines:** one StatefulSet per shard, with two pods (primary and standby) and anti-affinity between them. Each pod has its own snapshot volume.
- **Gateways:** a StatefulSet of two pods, each with its own NodePort.
- **Services:** the risk service and the market data / query service, as Deployments.
- **Postgres:** a StatefulSet with the same schema as Compose ([`files/postgres-init.sql`](../helm/exchange-sim/files/postgres-init.sql)).

The NodePorts are mapped to the host ports the Compose stack uses (`cluster.yaml`). So the replayer, the verifier and the C++ feed handler run unchanged on the host, and so does the chaos harness, except for how faults are injected.

## Use

Requires Docker, `kind`, `kubectl` and `helm`. The Compose stack must be down, because the host ports overlap; `up.sh` stops it.

```bash
deploy/kind/up.sh
```

That command:
1. creates the cluster,
2. installs the Strimzi operator,
3. builds the service images and the loadgen image, and loads them into the node,
4. installs the exsim-tools chart (the chaos agent, and an idle loadgen pod),
5. deploys the chart with `deploy/k8s/deploy.sh` (shared with EKS), then waits for Kafka, the topics and a primary on every shard.

Other commands:

```bash
deploy/kind/up.sh reset
```

```bash
deploy/kind/up.sh down
```

`reset` redeploys from empty topics, tables and snapshots. `down` deletes the cluster.

## Chaos on kind

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50 chaos/run-k8s.sh <scenario> <runs>
```

The scenarios match `chaos/run.sh` (see [`chaos/README.md`](../../chaos/README.md)), and every run starts from a fresh deployment. Faults are injected the Kubernetes way, through the chaos agent of the [exsim-tools](../helm/exsim-tools) chart. That chart is a privileged pod per node in the host PID namespace, and `up.sh` installs it. The same harness runs on EKS from inside the cluster (`deploy/eks/README.md`).

| Compose | kind |
|---|---|
| `docker kill`, then `docker start` | SIGKILL to the pod's main process. The kubelet restarts the container in the same pod with the same volume. It comes back on its own, so there is no fixed downtime |
| `docker pause` | SIGSTOP, then SIGCONT, to the pod's process |
| `docker network disconnect` | iptables DROP on the pod's `eth0` inside its network namespace. Established connections are cut too |
| `docker restart` of each broker (rolling) | Delete each broker pod in turn. Strimzi recreates it, and the harness waits for it to be ready plus 20 s |
| `docker stop` Postgres for 30 s | Scale the Postgres StatefulSet to 0 for 30 s, then back to 1 |

## Memory

The whole stack fits a Docker VM with 8 GB, but only just. On top of what Compose runs, Kubernetes adds its control plane, the Strimzi operator and the topic operator, about 1.5 GB in all. So the chart's defaults use smaller heaps than Compose:

| Component | Compose heap | kind heap |
|---|---|---|
| Kafka broker (×3) | 512 MB | 384 MB |
| Engine node (×4) | 512 MB | 384 MB |
| Gateway (×2) | 320 MB | 256 MB |
| Topic operator | n/a | 128 MB |

Every pod also has a memory request, so none is in the BestEffort class, which the kernel's OOM killer picks first. Before this, the first full chaos round on kind lost brokers to the OOM killer in most fault scenarios, which then failed for reasons that had nothing to do with the fault. Close other containers before running it, or give Docker more memory if you can.
