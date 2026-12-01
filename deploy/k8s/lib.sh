# Shared by the Kubernetes scripts (deploy/k8s/deploy.sh, chaos/run-k8s.sh, bench/k8s-bench.sh).
# Source it; it defines endpoints and fault-injection helpers that work in two places:
#
#   from the host, against kind:  services are NodePorts mapped to the Compose host ports
#                                 (deploy/kind/cluster.yaml), so everything is localhost
#   inside the cluster (EKS):     the loadgen pod of the exsim-tools chart; services by DNS
#
# Faults go through the chaos agent (exsim-tools chart): a privileged pod per node, in the
# host PID namespace. It finds a container's main process by its container ID and signals
# it, or enters its network namespace for iptables, on kind and EKS alike.

NS=${NS:-exsim}
TOOLS_NS=${TOOLS_NS:-exsim-tools}
SHARDS=${SHARDS:-2}
K=(kubectl -n "$NS")

in_cluster() { [ -n "${KUBERNETES_SERVICE_HOST:-}" ]; }

if in_cluster; then # the harness runs in another namespace: qualify every service name
  D=$NS.svc
  BOOTSTRAP=exsim-kafka-bootstrap.$D:9092
  PG_URL=jdbc:postgresql://postgres.$D:5432/exsim
  GATEWAYS=gateway-0.$D:7001,gateway-1.$D:7001
  FEED_HOST=md-query-service.$D
  RISK=risk-service.$D:8081
  MD=md-query-service.$D:8082
  engine_addr() { echo "engine-$1-$2.$D:9100"; }           # engine_addr <shard> <node>
  gateway_metrics() { echo "gateway-$1.$D:9200"; }          # gateway_metrics <i>
else
  if [ "$SHARDS" -gt 2 ]; then echo "kind maps host ports for 2 shards only" >&2; exit 2; fi
  BOOTSTRAP=localhost:19092
  PG_URL=jdbc:postgresql://localhost:5432/exsim
  GATEWAYS=localhost:7001,localhost:7002
  FEED_HOST=127.0.0.1
  RISK=localhost:8081
  MD=localhost:8082
  engine_addr() { echo "localhost:$((9101 + 2 * $1 + $2))"; }
  gateway_metrics() { echo "localhost:$((9201 + $1))"; }
fi
FEED_PORT=7100

engines_csv() {
  local s n out=""
  for s in $(seq 0 $((SHARDS - 1))); do
    for n in 0 1; do out="$out${out:+,}$(engine_addr "$s" "$n")"; done
  done
  echo "$out"
}

# engine-<shard>-<node> -> its status endpoint
engine_addr_of() { local p=${1#engine-}; engine_addr "${p%-*}" "${p#*-}"; }
status() { curl -s --max-time 1 "$(engine_addr_of "$1")/status"; }
field() { sed -n "s/.*\"$2\":\"\{0,1\}\([^\",}]*\).*/\1/p" <<<"$1"; }
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
nodes_of() { echo "engine-$1-0 engine-$1-1"; }

role_node() { # role_node <shard> PRIMARY|STANDBY
  local n
  for n in $(nodes_of "$1"); do
    if [ "$(field "$(status "$n")" role)" = "$2" ]; then echo "$n"; return; fi
  done
}

primaries_up() { # number of shards with a primary
  local s c=0
  for s in $(seq 0 $((SHARDS - 1))); do [ -n "$(role_node "$s" PRIMARY)" ] && c=$((c + 1)); done
  echo "$c"
}

# ---- fault injection through the chaos agent ----------------------------------------

container_of() { case "$1" in engine-*) echo engine ;; gateway-*) echo gateway ;; *-combined-*) echo kafka ;; *) echo "$1" ;; esac; }
deploy_pod() { "${K[@]}" get pod -l "app=$1" -o jsonpath='{.items[0].metadata.name}'; }

agent_for() { # the chaos agent pod on the node that runs pod $1
  local node
  node=$("${K[@]}" get pod "$1" -o jsonpath='{.spec.nodeName}')
  kubectl -n "$TOOLS_NS" get pod -l app=chaos-agent --field-selector "spec.nodeName=$node" \
    -o jsonpath='{.items[0].metadata.name}'
}

# Host PID of a pod's container: the lowest PID whose cgroup names the container ID.
pod_pid() { # pod_pid <pod> <container> <agent>
  local cid
  cid=$("${K[@]}" get pod "$1" -o jsonpath="{.status.containerStatuses[?(@.name==\"$2\")].containerID}")
  cid=${cid#*://}
  [ -n "$cid" ] || { echo "no container $2 in pod $1" >&2; return 1; }
  kubectl -n "$TOOLS_NS" exec "$3" -- sh -c \
    "grep -l '$cid' /proc/[0-9]*/cgroup 2>/dev/null | cut -d/ -f3 | sort -n | head -1"
}

sig_c() { # sig_c <SIGNAL> <pod> <container>
  local agent pid
  agent=$(agent_for "$2") && pid=$(pod_pid "$2" "$3" "$agent") && [ -n "$pid" ] \
    && kubectl -n "$TOOLS_NS" exec "$agent" -- kill "-$1" "$pid"
}
sig() { sig_c "$1" "$2" "$(container_of "$2")"; } # sig <SIGNAL> <pod>

partition() { # partition <pod> <add|del>: drop all traffic on the pod's eth0
  local agent pid op
  agent=$(agent_for "$1") && pid=$(pod_pid "$1" "$(container_of "$1")" "$agent") || return 1
  op=$([ "$2" = add ] && echo -I || echo -D)
  kubectl -n "$TOOLS_NS" exec "$agent" -- nsenter -t "$pid" -n iptables "$op" INPUT -i eth0 -j DROP
  kubectl -n "$TOOLS_NS" exec "$agent" -- nsenter -t "$pid" -n iptables "$op" OUTPUT -o eth0 -j DROP
}
