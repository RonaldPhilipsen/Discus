# Running a cluster

This page explains how to run two or more Discus nodes as one cache. Each node accepts any key. A
node that does not own a key forwards the command to the owner and returns the reply. Clients do
not need to know the topology.

The nodes find each other by themselves. They use SWIM gossip (a membership protocol in which
each node probes a few random peers) over QUIC. You give each node a few seed addresses, or the
name of a Kubernetes headless Service. A cluster lease makes sure that only one node forms a new
cluster.

## How nodes talk

Nodes talk over QUIC on UDP. With gossip membership, each node uses two ports. Gossip uses the
cluster port, 7379 by default. Node-to-node requests use the RPC port, 7380 by default. With
`--membership static`, the RPC traffic stays on `--cluster-listen`, and the node uses one port.
Every connection uses TLS 1.3 with mutual authentication (mTLS). Discus never sends node-to-node
traffic as plain text, also not in development.

Each node presents a certificate. The peer accepts the certificate only in two cases together:

- The certificate chains to the CA in `--cluster-ca`.
- The certificate carries a URI SAN equal to `--cluster-san`. If `--cluster-san` is empty, the
  peer does not do this test.

The certificate proves that a node belongs to the cluster. It does not prove which node it is. So
one certificate can serve every node. The certificate is used for both sides of a connection. It
needs both the `serverAuth` and the `clientAuth` extended key usage.

## How a node joins

A node starts as `JOINING` with a new random node ID. A node ID lives for one process, so a
restarted pod is a new node.

1. The node looks for a `NORMAL` peer (a peer that serves in a cluster) among its seeds. The
   seeds are the `--peer` addresses and the addresses of `--discovery-dns`.
2. If it finds one, it asks to join. The peer sends the current epoch (the numbered member list)
   and the highest HLC timestamp in the cluster. The node raises its clock to that timestamp and
   becomes `NORMAL`.
3. If it finds none within the bootstrap deadline (default 10 s), it tries to take the cluster
   lease. The winner forms a new cluster alone. A loser reads the address of the holder, adds it
   as a seed, and keeps looking.
4. If a `NORMAL` peer answers the connection but not the join, the node does not form a cluster
   and does not serve writes. It keeps trying.

A joining node returns `-TRYAGAIN the cluster is changing, try again later` for data commands
until it is `NORMAL`.

## Failure detection

Each node probes one member per gossip period (default 1 s). A member that misses a probe gets a
second chance through three other members. A phi-accrual detector turns the silence and the
failures of a member into a score. A score of 8 makes the member suspect. A suspect member that
does not answer within the suspicion timeout (3 s to 10 s) is `DEAD`. Every node that also
suspects the member shortens the timeout.

A forward timeout, a reset connection, or a failed handshake toward a member weighs more than a
missed probe. So a node that the clients reach through several entry nodes becomes `DEAD` faster.

A node whose data runtime lags does not trust its own timers. It measures the lag and turns it into
a multiplier from 1 to 9. The probe timeouts and the suspicion timeout grow by this multiplier. The
gossip period does not grow, so the peers keep hearing from the node at the normal rate. If a
longer probe timeout is still running when the next probe is due, the next probe starts anyway and
goes to another member. Each probe keeps its own result. While the multiplier is 1.5 or higher, the
node ignores forward failures as evidence.

A `DEAD` member leaves the epoch. One node builds the next epoch: the live `NORMAL` member with the
lowest node ID. It waits a random 0 to 50 ms, then creates the next epoch. The other nodes wait
longer: three gossip periods, plus one period for each doubling of the cluster size. They build
only if no new epoch arrived by then. Every node adopts the highest epoch.

## Partitions and merges

During a network partition, both sides keep serving and mark the other side `DEAD`. When the
partition heals, the higher epoch wins. A node that the winning epoch does not list joins again
with a higher incarnation (a counter that only the node itself raises).

Two clusters that formed independently also merge. The cluster that the lease names wins. Without
lease access, the larger cluster wins, then the higher cluster ID. The nodes of the losing cluster
discard their data and join the winner.

## Joins from a crash loop

A member admits a join from one IP address at most once per backoff. The backoff starts at 1 s
and doubles to 60 s for repeated joins from that address. It resets after 5 minutes without a
join. A container that restarts in a loop keeps its pod IP, so this limits the epoch churn that it
causes. Each member keeps its own count.

## The cluster lease

| Provider | Use |
| --- | --- |
| `k8s` | The Kubernetes `Lease` `discus-cluster` in the pod namespace. With the `k8s` build feature, it is the default. |
| `none` | No lease. A node that finds no peer forms a cluster alone after the deadline. Two such nodes can form two clusters. For single-node development only. The node logs a warning at every start. |

With `k8s`, every `NORMAL` member renews the lease every 5 s for 15 s. So a live cluster always
holds it. The holder writes its node ID to `holderIdentity`, and its address and cluster ID to the
annotations `discus.io/address` and `discus.io/cluster-id`.

The lease matters only for the formation of a cluster. If the API server is down, a running cluster
keeps serving. A new node that reaches neither a `NORMAL` peer nor the API server stays unready.

After a full cold restart, the old lease expires 15 s after a node first reads it. Then the first
node to take it forms a new cluster.

A node judges expiry on its own monotonic clock, as client-go leader election does. It remembers
the lease record that it read last and the time at which it first read that record. It takes the
lease only when one full lease duration passes without a change of the record. It never compares
the renewal time of the holder with its own wall clock, so clock skew between nodes cannot end a
live lease.

The service account of the pods needs these permissions in its namespace:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: discus-lease
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "create", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: discus-lease
subjects:
  - kind: ServiceAccount
    name: discus
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: discus-lease
```

## Probes

| Path | Answers 200 when |
| --- | --- |
| `/healthz` | The process runs. |
| `/startupz` | The node was `NORMAL` at least once, the store is ready, and the counter tier is settled. The store is ready once the node received its handoff (see [Handoff](#handoff)). The counter tier is settled once the node holds what each counter group needs from it (see [Strong counters](#strong-counters)). The node stops this wait after `--counter-settle-timeout-ms`. |
| `/readyz` | The node is `NORMAL` in its current epoch and does not drain. |

A join does not make the serving nodes unready.

## Drain

SIGTERM and `POST /admin/drain` start a drain. The drain route needs admin credentials, like every
route under `/admin/`.

1. The node turns unready and marks itself `LEAVING`. The next epoch keeps it out of placement,
   so its keys move to other members.
2. The node stops accepting connections. It keeps serving the open connections, sends the
   entries of its keys to their new owners, and empties its replication queues. A leader-follower
   leader stops at once, and its follower takes over. The Raft leaders move the voter slots of the
   node to other members. The node waits for all of this, at most `--shutdown-timeout-secs`
   (default 30 s). Keys that did not move in time refill as misses.
3. The node tells three members that it is gone, leaves gossip, and stops. The other members
   remove it from the epoch at once, without the suspicion timeout.

## Deploy on Kubernetes

Run Discus as a plain Deployment. Each pod is a new node with a new node ID. A pod needs no
volume and no stable name.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: discus-peers
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app: discus
  ports:
    - name: cluster
      port: 7379
      protocol: UDP
    - name: rpc
      port: 7380
      protocol: UDP
---
apiVersion: v1
kind: Service
metadata:
  name: discus
spec:
  selector:
    app: discus
  ports:
    - name: resp
      port: 6379
    - name: resp-cluster
      port: 6380
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: discus
spec:
  replicas: 3
  minReadySeconds: 10
  strategy:
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  selector:
    matchLabels:
      app: discus
  template:
    metadata:
      labels:
        app: discus
    spec:
      serviceAccountName: discus
      terminationGracePeriodSeconds: 45
      containers:
        - name: discus
          image: discus:latest
          env:
            - name: POD_IP
              valueFrom:
                fieldRef:
                  fieldPath: status.podIP
          args:
            - --discovery-dns=discus-peers
            - --cluster-advertise=$(POD_IP):7379
            - --redirect-listen=0.0.0.0:6380
            - --client-advertise=$(POD_IP):6380
            - --cluster-ca=/tls/ca.crt
            - --cluster-cert=/tls/tls.crt
            - --cluster-key=/tls/tls.key
            - --shutdown-timeout-secs=30
          ports:
            - name: resp
              containerPort: 6379
            - name: resp-cluster
              containerPort: 6380
          startupProbe:
            httpGet:
              path: /startupz
              port: 9100
            failureThreshold: 60
            periodSeconds: 5
          readinessProbe:
            httpGet:
              path: /readyz
              port: 9100
          livenessProbe:
            httpGet:
              path: /healthz
              port: 9100
```

Follow these rules:

- The headless Service sets `publishNotReadyAddresses: true`. A joining node is not ready, and
  the other nodes still find it.
- `maxSurge: 1` with `maxUnavailable: 0` starts the new pod before the old pod drains.
  `minReadySeconds` makes one replacement finish before the next one begins.
- `terminationGracePeriodSeconds` is longer than `--shutdown-timeout-secs`, so the drain ends
  before Kubernetes kills the container.
- The startup probe budget (`periodSeconds` times `failureThreshold`) is longer than the worst
  start of a node. Otherwise the kubelet restarts the pod during its handoff, and the next start
  begins the handoff again. The worst start is the store budget divided by
  `--handoff-rate-bytes`, plus `--bootstrap-deadline-ms`, plus `--counter-settle-timeout-ms`.
  With a 2 Gi memory limit and the defaults, that is 1.2 GiB / 32 MiB/s = 38 s, plus 10 s, plus
  45 s, which is 93 s. The example above gives 300 s. For a 16 Gi limit, the worst start is
  362 s, so give it about 750 s. The chart sets this budget in `probes.startup`.
- The service account `discus` needs the Role of the cluster lease above.
- Mount the node certificate at `/tls`, for example from a cert-manager `Certificate` with the URI
  SAN `spiffe://cluster.local/ns/<namespace>/sa/discus`. Set `--cluster-san` to the same value.

### Install with Helm

The chart in `charts/discus` creates the resources above and a PodDisruptionBudget. Each release
publishes the chart with the same version as the image.

By default, the chart spreads the pods over the Kubernetes nodes, with `maxSkew: 1` on
`kubernetes.io/hostname` and `whenUnsatisfiable: ScheduleAnyway`. So one node failure takes at
most one replica when there are enough nodes. A list in `topologySpreadConstraints` replaces this
default, and `[]` turns it off.

Before you install the chart, create a Secret with the keys `ca.crt`, `tls.crt`, and `tls.key`.
Use a CA that serves only this release and signs no client certificates, because every certificate
from the CA is a member of the cluster. Then install the chart:

```bash
helm install <release> oci://ghcr.io/ronaldphilipsen/charts/discus \
  --version <version> \
  --namespace <namespace> \
  --set cluster.tls.secretName=<secret> \
  --set authPolicy=<policy>
```

The chart refuses to install without `authPolicy`. The client values below tell which policy to
set.

The chart does not require a URI SAN by default. To require one on every peer certificate, set
`cluster.san.enabled=true`. The certificate of each node must then carry the URI SAN
`spiffe://cluster.local/ns/<namespace>/sa/<account>`. The value `<account>` is the service account
of the release. By default, it is the full name of the release, for example `discus` or
`blue-discus`. The URI is a name in the certificate only, so you need no SPIFFE or SPIRE
installation. With cert-manager, put the URI in the field `uris` of the `Certificate`. To require
a different URI, set `cluster.san.value`. Client certificates never need this URI.

Without the URI SAN test, every certificate from the cluster CA is a member of the cluster, and a
member needs no client authorization. So the chart refuses `clientTls.verifyClients=true` when the
client CA is the cluster CA and the test is off. In that case, set `clientTls.clientCaSecretName`
to a Secret with a separate client CA, or set `cluster.san.enabled=true`.

You can install more than one release in a namespace. The chart gives each release its own lease
names, so each release is a separate cluster. Use a different CA for each release, or require a
URI SAN that is different for each release.

Every client connection uses TLS. The client listener and the redirect listener use the
certificate of `cluster.tls.secretName` unless you set another one. Clients must therefore trust
the cluster CA, or you set a Secret with a certificate from another CA. These values set TLS and
authentication for clients:

| Value | Effect |
| --- | --- |
| `clientTls.secretName` | A Secret with the keys `tls.crt` and `tls.key`. The default is `cluster.tls.secretName`. |
| `clientTls.verifyClients=true` | The node asks for client certificates and verifies them against the key `ca.crt` of the Secret. If that Secret is `cluster.tls.secretName`, the chart requires `clientTls.clientCaSecretName` or `cluster.san.enabled=true`. |
| `clientTls.clientAuth` | `optional` or `required`. The default is `optional`. |
| `clientTls.clientCaSecretName` | A Secret with the key `ca.crt` for client certificates. The default is the Secret of `clientTls.secretName`. Use it with a public server certificate and a private CA for clients. |
| `authPolicy` | The flag `--auth-policy`, for example `all:mtls`. Required. |
| `authConfig.secretName` | A Secret with the key `auth.toml`, for the flag `--auth-config`. |
| `aclFile.secretName` | A Secret with the users and their passwords, for the flag `--acl-file`. |
| `aclFile.key` | The key of that Secret. The default is `users.acl`. |
| `admin.tls.enabled=true` | The admin port uses TLS (`--admin-tls`), and the probes use HTTPS. |
| `admin.tls.secretName` | A Secret with the keys `tls.crt` and `tls.key` for the admin port. The default is the certificate of the client listener. |

The node reloads its certificates after the Secrets change, so a rotation needs no restart. See
[Certificate rotation](security.md#certificate-rotation).

The chart has no default for `authPolicy`, and it fails with a message when the value is empty.
With `authPolicy=none`, each client uses TLS and needs no credentials. Every client that can
reach the port then gets read and write access. For client certificates without tokens, set
`authPolicy=all:mtls`. For OAuth 2.0
tokens, set `authPolicy=all:oauth2` and list the trusted issuers in the `auth.toml` file. See
[Security](security.md) for the policies.

To run without the redirect listener, set `clusterClients.enabled=false`. The chart then passes no
redirect flags and opens no redirect port.

The topology replies and `-MOVED` name each pod by a host name, not by its IP. The chart sets
`--client-hostname` to `{ip}.<release>-peers.<namespace>.svc.cluster.local`. CoreDNS answers this
name for each pod of the headless peers Service, for example
`10-42-0-5.discus-peers.cache.svc.cluster.local`. One certificate with a wildcard DNS SAN then
serves every pod (see [TLS on the redirect listener](security.md#tls-on-the-redirect-listener)).

- If the cluster domain is not `cluster.local`, set `clusterClients.clusterDomain`.
- To use another template, set `clusterClients.hostname`.
- To return pod IPs, set `clusterClients.hostnames=false`.

A pod gets a new IP, and thus a new name, at each restart. A cluster client reads the new name from
the next topology reply or `-MOVED`. A cluster client must reach the pod network and use the
cluster DNS. A client outside the pod network uses the Service on port 6379.

### Memory budget

If you do not set `--max-memory`, the node reads the memory limit of the container from the
cgroup. The budget is then 60% of that limit. The binary, the stacks, connections, replication,
and the allocator use the remaining 40%. If the container has no memory limit, the budget is
1 GiB. The node logs its budget at startup in the field `max_memory`.

### CPU limits

The node starts one Tokio worker thread for each CPU that the container can use. The node reads
the CPU limit of the container from the cgroup (the Linux resource control group).

| `resources.limits.cpu` | Worker threads |
| --- | --- |
| `4` | 4 |
| `3500m` | 3 |
| `500m` | 1 |
| Not set | One for each host core |

## Settings file

A node reads its settings from flags. For the settings in the table below, it can also read them
from a TOML file and apply a change of the file while it runs. A change needs no restart. If you
pass no `--config`, the node uses flags only.

Start the node with `--config <path>`. The file holds only the settings in the table. If the file
has any other key, the file is wrong. If a key matches a flag that needs a restart, the error names
the flag, for example `replication-factor needs a restart: pass it as --replication-factor`. A key
that no flag matches gets an error too.

The first key is `version`. It is an integer and the file must have it. The newest version is `1`.
If the file has a newer version, the error names the newest version that the build knows.

```toml
version = 1
databases = 3                  # the number of databases, a top-level key before every section

# Time budgets of the request path, in milliseconds.
[budget]
forward-read-ms = 500          # a forwarded read waits this long, then tries the next owner
forward-write-ms = 2000        # a forwarded write waits this long
hold-ms = 1500                 # default 3000: a write to a failed primary waits for a new one
replication-ms = 1000          # a peer acknowledges a replication batch within this time

[replication]
write-acks = 0                 # secondaries that store each write before the primary replies
write-ack-timeout = "open"     # on a timeout, "open" replies normally and "closed" with an error

[reads]
from-replicas = true

[handoff]
rate-bytes = 33554432          # bytes per second that one handoff scan sends at most

# Client authentication limits.
[auth]
max-failures-per-connection = 5
max-failures-per-source = 20
failure-window-secs = 60
timeout-secs = 30              # a new connection meets the policy within this time, 0 turns it off

[clients]
max = 10000                    # open client connections on one node, 0 turns the limit off

[tls]
reload-secs = 10               # seconds between checks of the certificate files, 0 turns it off
```

A real file holds only the keys that differ from the default. The key `databases` is top-level and
stays before every section, because a key after a section header belongs to that section. These
are all the keys of version 1:

| Section | Key | Flag |
| --- | --- | --- |
| none | `databases` | `--databases` |
| `[budget]` | `forward-read-ms` | `--forward-read-timeout-ms` |
| `[budget]` | `forward-write-ms` | `--forward-write-timeout-ms` |
| `[budget]` | `hold-ms` | `--hold-budget-ms` |
| `[budget]` | `replication-ms` | `--replication-timeout-ms` |
| `[replication]` | `write-acks` | `--write-acks` |
| `[replication]` | `write-ack-timeout` | `--write-ack-timeout` |
| `[reads]` | `from-replicas` | `--read-from-replicas` |
| `[handoff]` | `rate-bytes` | `--handoff-rate-bytes` |
| `[auth]` | `max-failures-per-connection` | `--auth-max-failures-per-connection` |
| `[auth]` | `max-failures-per-source` | `--auth-max-failures-per-source` |
| `[auth]` | `failure-window-secs` | `--auth-failure-window-secs` |
| `[auth]` | `timeout-secs` | `--auth-timeout-secs` |
| `[clients]` | `max` | `--max-clients` |
| `[tls]` | `reload-secs` | `--tls-reload-secs` |

A node takes each setting from the first source that sets it: the command line, then the file, then
the built-in default. A flag on the command line always wins over the file. A setting that you pass
as a flag never changes at a reload. If you use the flag name as a top-level key, the error names
the `[section]` and key to use instead.

If you remove a key from the file, the setting returns to its default at the next reload.

### Reload

The node checks the file every `--config-reload-secs` seconds. The default is 10. The value `0`
pauses the reload. A change of the reload period needs a restart.

If the content of the file changed, the node reads the whole file and checks every value. If all
checks pass, it applies all changes at once and logs one line with the new values. A file has no
secrets, so the log shows the values.

- If the file is wrong at startup, the node stops with a message.
- If the file is wrong at a reload, the node changes nothing and logs a warning. It keeps the
  settings that it has.

The flag `--tls-reload-secs` reloads too. The value `0` pauses the certificate checks.

### See the settings in effect

The `discus` section of `INFO` shows these fields:

| Field | Meaning |
| --- | --- |
| `config_file` | The path of `--config`. Empty without the flag. |
| `config_version` | The version of the file in effect. |
| `config_generation` | The number of reloads that the node applied. |
| `config_restart_pending` | The names of reloadable settings whose new value the node cannot apply at run time. Each one needs a node replacement or a restart. A `databases` value below the current count shows as `config_restart_pending:databases`. |

Two metrics count the reloads. `discus.config.reloads` has the attribute `outcome` with the value
`applied` or `failed`. The gauge `discus.config.pending` is 1 while a new value waits for a restart.
A lower `databases` value in the file does this. See [Telemetry](telemetry.md).

### Settings file in the chart

The chart writes the settings to a ConfigMap `<release>-settings` with the key `discus.toml`. The
pod mounts it at `/settings` and gets `--config=/settings/discus.toml`. A change of the ConfigMap
restarts no pod. The node applies it after the kubelet syncs the file and the next check runs.

| Value | Key in the file |
| --- | --- |
| `settings.budget.forwardReadMs` | `[budget] forward-read-ms` |
| `settings.budget.forwardWriteMs` | `[budget] forward-write-ms` |
| `settings.budget.holdMs` | `[budget] hold-ms` |
| `settings.budget.replicationMs` | `[budget] replication-ms` |
| `settings.replication.writeAcks` | `[replication] write-acks` |
| `settings.replication.writeAckTimeout` | `[replication] write-ack-timeout` |
| `settings.reads.fromReplicas` | `[reads] from-replicas` |
| `settings.handoff.rateBytes` | `[handoff] rate-bytes` |
| `settings.auth.maxFailuresPerConnection` | `[auth] max-failures-per-connection` |
| `settings.auth.maxFailuresPerSource` | `[auth] max-failures-per-source` |
| `settings.auth.failureWindowSecs` | `[auth] failure-window-secs` |
| `settings.auth.timeoutSecs` | `[auth] timeout-secs` |
| `settings.clients.max` | `[clients] max` |
| `settings.tls.reloadSecs` | `[tls] reload-secs` |
| `databases` | `databases`, the top-level key |
| `settings.extra` | A map of section to keys, for keys that a newer Discus adds. A value is an integer, a boolean, a string, or an array of those. Other values stop the render. |

The chart never renders `--databases`. A flag on the command line wins over the file, so a flag
blocks every later raise. A null value leaves the built-in default. Do not set these flags in
`extraArgs`, because a flag wins over the file and blocks the reload of that setting. The flags
`--log-rate-limit`, `--otel-sampling-ratio`, and `--primary-read-prefix` stay flags that need a
restart.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--config` | none | The path of the TOML settings file. See [Settings file](#settings-file). |
| `--config-reload-secs` | 10 | Seconds between checks of the settings file. `0` pauses the reload. A change of this value needs a restart. |
| `--databases` | 1 | The number of databases, from 1 to 65536. `--membership static` refuses a value above 1. See [Databases](#databases). |
| `--lower-databases` | off | A node that joins with a lower `--databases` value keeps that value. The cluster can have more databases than this node. The cluster count then drops and the data of the removed databases is deleted. |
| `--membership` | `gossip` | `gossip` finds members by itself. `static` uses the fixed `--peer` list with no failure detection. |
| `--node-id` | random | This node's ID, 32 hex digits. Required with `--membership static`. |
| `--cluster-id` | minted | The cluster ID, 32 hex digits. With `static`, every member uses the same value, and the flag is required. With `gossip`, it is the ID that this node gives a cluster it forms. |
| `--cluster-listen` | `0.0.0.0:7379` | The UDP address for node-to-node traffic. |
| `--cluster-advertise` | see below | The gossip address that other members use. |
| `--rpc-listen` | `0.0.0.0:7380` | The UDP address for node-to-node requests. With `--membership static`, requests use `--cluster-listen` instead. |
| `--rpc-advertise` | see below | The RPC address that other members use. Default: the IP of the advertised cluster address with the bound `--rpc-listen` port. |
| `--redirect-listen` | off | The TCP address of the redirect listener. It is a second client listener. With `--membership static`, it needs client addresses: set `--client-advertise` and add a client address to every `--peer`. |
| `--client-advertise` | see below | The client address that other members and cluster clients use. Default: the IP of the advertised cluster address with the bound `--redirect-listen` port. Without a redirect listener, it uses the bound `--listen` port. With `--membership static`, the node has no default. It must set this flag to the address that its peers list for it. |
| `--client-hostname` | none | A host name template for client addresses. `{ip}` becomes the advertised IP with dashes, for example `10-1-2-3`. An empty value means no host name. |
| `--cluster-topology` | `auto` | With `auto`, a node with a redirect listener answers the topology commands. `on` always answers. `off` never answers. With `--membership static`, `on` needs client addresses: set `--client-advertise` and add a client address to every `--peer`. |
| `--data-nice` | `5` | Raise the nice value of the data runtime threads by this much over the process value, from 0 to 19. The result is capped at 19. The control thread keeps the process value, so it gets CPU first under a quota. 0 changes nothing. Linux only. |
| `--peer` | none | A seed as `<ip>:<port>`, or `<node-id>@<ip>:<port>`. Repeat the flag. With `static`, list every other member with its node ID. Add `/<client-ip>:<client-port>` to give the member a client address. Only `static` accepts this suffix. With `static`, either every `--peer` has the suffix and `--client-advertise` is set, or no `--peer` has it. |
| `--discovery-dns` | none | A headless Service name, as `<host>` or `<host>:<port>`. The port defaults to the `--cluster-listen` port. |
| `--lease-provider` | `k8s` | `k8s` or `none`. Without the `k8s` build feature, the default is `none`. |
| `--lease-name` | `discus-cluster` | The name of the cluster lease. |
| `--lease-namespace` | pod namespace | The namespace of the cluster lease. |
| `--lease-duration-ms` | 15000 | The lease duration. It must be a whole number of seconds and greater than `--lease-renew-ms`. Otherwise the node does not start. |
| `--lease-renew-ms` | 5000 | The renewal interval. |
| `--bootstrap-deadline-ms` | 10000 | Time to look for a `NORMAL` peer before the node tries the lease. |
| `--gossip-interval-ms` | 1000 | The gossip period: one probe per period. |
| `--gossip-probe-timeout-ms` | 500 | Time to wait for a direct probe. |
| `--gossip-indirect-probes` | 3 | Members that probe a target that missed a direct probe. |
| `--phi-suspect` | 8 | The detector score that makes a member suspect. One failed probe adds this much. |
| `--phi-dead` | 16 | The score that makes a suspect member `DEAD` after the minimum suspicion time. |
| `--data-path-weight` | 10 | The score that one forward timeout, reset, or failed handshake adds. |
| `--suspicion-min-ms` | 3000 | The suspicion timeout once enough nodes confirm a suspicion. No suspect member becomes `DEAD` sooner. |
| `--suspicion-max-ms` | 10000 | The suspicion timeout without confirmations. |
| `--cluster-ca` | none | PEM file with the CA certificate. |
| `--cluster-cert` | none | PEM file with this node's certificate chain. |
| `--cluster-key` | none | PEM file with this node's private key. |
| `--tls-reload-secs` | 10 | Seconds between checks of the certificate files and the ACL file. After a change, new connections use the new certificates. `0` turns the reload off. The node applies a change from the settings file. |
| `--cluster-san` | `spiffe://cluster.local/ns/default/sa/discus` | The URI SAN that every peer must carry. If the value is empty, any certificate from the CA is accepted. |
| `--forward-read-timeout-ms` | 500 | Time to wait for a forwarded read. |
| `--forward-write-timeout-ms` | 2000 | Time to wait for a forwarded write. |
| `--cluster-handshake-timeout-ms` | 2000 | Time to wait for a new connection and its `HELLO`. |
| `--cluster-idle-timeout-ms` | 30000 | A quiet connection closes after this time. |
| `--cluster-keep-alive-ms` | 5000 | Interval of keep-alive packets on a quiet connection. |
| `--cluster-max-frame-bytes` | 135266304 | The largest message this node accepts from a peer. |
| `--read-from-replicas` | `true` | Read from any owner. With `false`, every read goes to the primary. |
| `--replication-factor` | 3 | The owners of each key: the primary and its secondaries. |
| `--replication-queue-keys` | 65536 | Keys that wait in the replication queue of one peer. Past it, the oldest keys go to hints. |
| `--replication-batch-keys` | 512 | Keys in one replication batch. |
| `--replication-timeout-ms` | 1000 | Time for a peer to acknowledge a replication batch. |
| `--write-acks` | 0 | Secondaries that store each write before the primary replies. It must be below `--replication-factor`. |
| `--write-ack-timeout` | `open` | The reply to a write that the secondaries do not acknowledge in `--replication-timeout-ms`. `open` sends the normal reply of the command. `closed` replies with an error. |
| `--replication-retry-ms` | 1000 | Time between probes of a peer that missed a batch. |
| `--hint-max-entries` | 262144 | Hints for one peer, at most. |
| `--hint-max-bytes` | 67108864 | Bytes of hints for one peer, at most. |
| `--hint-memory-percent` | 5 | The share of `--max-memory` for all hints. |
| `--handoff-rate-bytes` | 33554432 | Bytes per second that one handoff scan sends, at most. |
| `--handoff-timeout-ms` | 300000 | Time after which a node gives up on an incoming handoff. |
| `--tombstone-ttl-ms` | 3600000 | How long a delete marker lives. |
| `--memory-limit-percent` | 85 | The share of the container memory limit that the node keeps its memory below. Above it, the node evicts even under `--max-memory`. |
| `--tombstone-reserve-percent` | 5 | The share of `--max-memory` for tombstones. |
| `--write-set-keys` | 4096 | Keys in the write set of one connection, at most. The `WAIT` record has the same cap. |
| `--write-set-bytes` | 1048576 | Bytes in the write set of one connection, at most. The `WAIT` record has the same cap. |
| `--write-set-memory-percent` | 1 | The share of `--max-memory` for all write sets and `WAIT` records. |
| `--write-set-ttl-ms` | 5000 | Time that a written key stays in the write set. |
| `--hold-budget-ms` | 3000 | Time that a write to a failed primary waits for a new primary. |
| `--counter-prefix` | `cnt:` | Keys with this prefix are counter keys. The counter groups serve them. |
| `--primary-read-prefix` | none | Keys with this prefix read from the primary only and never enter a write set. A counter key stays a counter key. Repeat the flag for more prefixes. An empty value stops the node. |
| `--counter-groups` | 8 | The number of counter groups. A change is an offline procedure. |
| `--counter-memory-percent` | 5 | The share of `--max-memory` for counter state. |
| `--counter-timeout-ms` | 1000 | Time that a counter command waits for a leader, a quorum, or a commit. |
| `--counter-settle-timeout-ms` | 45000 | The longest time that `/startupz` waits for the counter tier after the node turns `NORMAL`. Keep it below the startup probe budget. |
| `--counter-lease-prefix` | `discus-counter` | The name prefix of the counter group leases. Every member of a cluster must use the same value. |
| `--counter-lease-duration-ms` | 5000 | The duration of a counter group lease. It must be a whole number of seconds and greater than `--counter-lease-renew-ms` plus `--counter-lease-margin-ms`. Otherwise the node does not start. |
| `--counter-lease-renew-ms` | 1000 | The renewal interval of a counter group lease. |
| `--counter-lease-margin-ms` | 1000 | A leader stops this long before its lease ends. |
| `--counter-follower-timeout-ms` | 50 | Time that a leader-follower write waits for the follower. |
| `--counter-dwell-ms` | 30000 | Time with three `NORMAL` members before a group switches to Raft. |
| `--raft-heartbeat-ms` | 100 | The Raft heartbeat interval. |
| `--raft-election-timeout-ms` | 1000 | The shortest Raft election timeout. The longest is twice this value. |
| `--raft-snapshot-entries` | 10000 | Log entries between two Raft snapshots. |
| `--raft-catchup-entries` | 100 | A learner this close to the log end of the leader becomes a voter. |
| `--raft-voter-timeout-ms` | 10000 | The leader removes a voter that does not answer for this long. |

A node with `--peer` and without the three certificate flags does not start. The error names the
missing flags. With `static`, `--weight` must be 1, because every member has weight 1.

A node with no peers and no certificates runs alone with no UDP port, as before.

The advertised address is the first of these that applies:

1. `--cluster-advertise`.
2. `--cluster-listen` with a specific IP, not `0.0.0.0` or `::`.
3. The local address of the network interface toward the first seed.
4. `127.0.0.1` with the listen port.

In Kubernetes, set `--cluster-advertise $(POD_IP):7379` from the downward API. The RPC address
follows from it, so `--rpc-advertise` is rarely needed.

If a NetworkPolicy or a firewall limits pod traffic, allow both UDP ports between the pods. This is
the ingress rule of the policy:

```yaml
ingress:
  - from:
      - podSelector:
          matchLabels:
            app: discus
    ports:
      - port: 7379
        protocol: UDP
      - port: 7380
        protocol: UDP
```

If the nodes have a redirect listener, a second rule must let clients reach every pod on the
redirect port over TCP. A cluster client connects to each pod, not only to the Service. Replace
`<client label>` with the labels of your client pods:

```yaml
ingress:
  - from:
      - podSelector:
          matchLabels:
            <client label>
    ports:
      - port: 6380
        protocol: TCP
```

## Start three nodes

Outside Kubernetes, give every node the other nodes as seeds and use the lease provider `none`.
With `none`, start one node first and let it form the cluster. Start the others after it is
ready. This example runs three nodes on one host. Each node needs its own `--rpc-listen`, so the
nodes do not collide on port 7380.

```bash
TLS="--cluster-ca ca.pem --cluster-cert node.pem --cluster-key node-key.pem"
CLIENT_TLS="--tls-cert node.pem --tls-key node-key.pem --auth-policy none"
GOSSIP="--lease-provider none $TLS $CLIENT_TLS"

discus --listen 127.0.0.1:6380 --admin-listen 127.0.0.1:9101 --cluster-listen 127.0.0.1:7381 \
  --rpc-listen 127.0.0.1:7391 \
  $GOSSIP &
sleep 12
discus --listen 127.0.0.1:6381 --admin-listen 127.0.0.1:9102 --cluster-listen 127.0.0.1:7382 \
  --rpc-listen 127.0.0.1:7392 \
  $GOSSIP --peer 127.0.0.1:7381 &
discus --listen 127.0.0.1:6382 --admin-listen 127.0.0.1:9103 --cluster-listen 127.0.0.1:7383 \
  --rpc-listen 127.0.0.1:7393 \
  $GOSSIP --peer 127.0.0.1:7381 --peer 127.0.0.1:7382 &

redis-cli --tls --cacert ca.pem -p 6380 SET greeting hello
redis-cli --tls --cacert ca.pem -p 6382 GET greeting
```

`INFO discus` on each node shows `discus_membership`, `discus_member_state`,
`discus_incarnation`, `discus_epoch`, and `discus_members`. `discus_cluster_addr` is the bound
`--cluster-listen` address, which serves gossip, and `discus_rpc_addr` is the bound `--rpc-listen`
address. With static membership, both show the one cluster address.

## Static membership

`--membership static` keeps a fixed member list. Every node gets the same cluster ID and lists
every other node as `<node-id>@<ip>:<port>`. Every member is `NORMAL` in epoch 1. There is no
gossip and no failure detection, so a stopped node stays in the list. Use it for fixed test
setups. A static cluster keeps one database, and a node refuses `--databases` above 1.

## Make a test CA

Use a real PKI such as cert-manager in production. For a local test, `openssl` makes a CA and one
node certificate. The certificate serves both the cluster and the clients on this host, so it also
names `localhost` and `127.0.0.1`:

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
  -subj "/CN=discus test CA" -keyout ca-key.pem -out ca.pem
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=discus node" -keyout node-key.pem -out node.csr
printf '%s\n' \
  "subjectAltName=URI:spiffe://cluster.local/ns/default/sa/discus,DNS:localhost,IP:127.0.0.1" \
  "extendedKeyUsage=serverAuth,clientAuth" > node.ext
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 30 \
  -extfile node.ext -out node.pem
```

## Rotate certificates

Each node checks its certificate files every `--tls-reload-secs` seconds, 10 by default. After a
change, new connections use the new files. Open connections keep the certificate of their
handshake. You do not have to restart the nodes. A node that cannot load the new files logs a
warning and keeps its current certificates.

A new node certificate from the same CA needs no other step. To change the CA, do these steps:

1. Put the old CA and the new CA together in the CA file of every node, and wait for the reload.
2. Give every node a certificate from the new CA, and wait for the reload.
3. Remove the old CA from the CA file of every node.

If a node trusts only the new CA while a peer still uses a certificate from the old CA, the two
cannot connect. See [Certificate rotation](security.md#certificate-rotation) for the client
certificates.

## How a command finds its owner

The members form one epoch. Every node computes the same owners for a key from the epoch.

- A write goes to the primary of the key.
- A node that owns the key serves a read itself. Otherwise it asks the owners in turn, starting at
  a different owner for each command of the connection. It moves to the next owner after the read
  timeout.
- A forwarded command carries the epoch of the sender. A receiver with an older epoch adopts the
  newer one before it acts.
- A command hops at most twice. After two hops, a node that owned the key in its previous epoch
  serves the command. Otherwise it returns `-TRYAGAIN the cluster is changing, try again later`.
- If the primary of a write does not answer in time, the entry node holds the write for a new
  primary (see [Failover](#failover)).

Replies keep the order of the pipeline. Commands on the same key run in the order that the client
sent them. Commands on different keys run at the same time.

## Cluster clients

An ordinary client connects to `--listen` and does not need to know the topology. A node forwards
each command to the owner of the key. Forwarding costs one extra hop. A cluster client can avoid
that hop. It reads the topology from the cluster and sends each command to the owner of the key.

`--redirect-listen` starts a second client listener. Both listeners accept every command and use
the same TLS mode, certificates, authentication policy, and limits. If another node serves the
key, the listeners reply differently:

| Listener | Flag | Reply for a key that another node serves |
| --- | --- | --- |
| Forward | `--listen` | The node forwards the command and returns the reply. |
| Redirect | `--redirect-listen` | The node returns `-MOVED <slot> <host>:<port>`. |

`SELECT` works on the redirect listener. A redirect connection keeps its selected database, and
every command goes to the owner of its key in that database. The slot of a key does not depend on
the database.

### Slots

Discus maps each key to one of 16384 slots. It uses the CRC16 of the key, as Redis Cluster does.
A hash tag works too. If a key has `{tag}` in it, only the text in the braces sets the slot.
`CLUSTER KEYSLOT <key>` returns the slot. Discus assigns the slots to nodes by itself. You do not
move or manage slots.

### The topology commands

With `--cluster-topology auto`, a node that has a redirect listener answers `CLUSTER SLOTS`,
`CLUSTER SHARDS`, `CLUSTER NODES`, `CLUSTER INFO`, `CLUSTER KEYSLOT`, and `CLUSTER MYID`. It
answers them on both listeners. The replies name the redirect listener of each node. So after
its first `CLUSTER SLOTS`, a cluster client uses redirect listeners only. See
[Compatibility](compatibility.md#cluster-commands) for the replies.

`--cluster-topology on` always answers. With no redirect listener, the replies name the `--listen`
addresses. The client then routes straight to the owner, but it never gets `-MOVED`. Use it for
tests. `--cluster-topology off` never answers.

Some clients detect cluster mode by themselves, for example rueidis or valkey-go. If the topology
commands answer, such a client switches to cluster mode.

### When a node returns MOVED

If all three conditions are true on a redirect connection, a node returns `-MOVED`:

- The command is a single-slot command, and another node is the target.
- The current epoch lists the target as `NORMAL` with a client address, and the target is up.
- The node knows that the target has this epoch or a newer one.

For a write, the target is the primary. For a read, the target is the primary, unless the
connection sent `READONLY`, `--read-from-replicas` is true, and this node holds the slot. Then this
node serves the read.

In any other case the node forwards the command, as the forward listener does. This happens during
an epoch change. It also happens for a target that looks down. The metric `discus.client.misrouted`
counts these forwards. The metric `discus.client.redirects` counts the `-MOVED` replies. See
[Telemetry](telemetry.md).

A command on counter keys never gets `-MOVED`. The node forwards it to the leader of the group.
A command with keys in several slots is served as on the forward listener. Discus never returns
`-CROSSSLOT`.

### Scans and counts

On a redirect connection, `SCAN` lists only the keys of the slots that the node is the primary of.
`DBSIZE` returns the local key count divided by the number of copies of each key. A cluster
client scans every primary and adds the counts, so each key appears once. `SCAN` and `DBSIZE` work
on the selected database. `FLUSHDB` clears the selected database on every member, and `FLUSHALL`
clears every database on every member. A cluster client sends them to every primary, so the flush
runs several times. This is safe.

### Addresses

Each node advertises a client address. By default, it is the IP of `--cluster-advertise` with the
port of `--redirect-listen`. Set `--client-advertise` to change it. Set `--client-hostname` to
name a host in the replies. The template `{ip}` becomes the IP with dashes, for example `10-1-2-3`.
Every node must use the same `--client-hostname` template.

With `--membership static`, a node has no default client address. Set `--client-advertise` on
each node to the address that its peers list. List the address of each peer with
`--peer <node-id>@<ip>:<port>/<client-ip>:<client-port>`. A mixed config is refused at start. While
a `NORMAL` member has no client address, the topology commands return
`-ERR the cluster topology is not complete, member <id> has no client address`.

`--tls-mode lb` together with `--redirect-listen` is a start error.

### Upgrade from 0.3

Slot placement gives every key new owners. A node of 0.3 and a node of this version cannot share
a cluster. A new node refuses an old peer with a placement mismatch. So a rolling update from 0.3
stalls. To upgrade, uninstall the release and install it again. You can also install a second
release with its own lease names and then move the clients. In both cases the cache starts
empty. See [Security](security.md#tls-on-the-redirect-listener) for the certificates.

## Replication

Each key has up to three owners (`--replication-factor`, default 3). The first owner is the
primary, and the others are secondaries. A cluster of one node has no secondaries, and a cluster
of two nodes has one.

1. A write goes to the primary. The primary applies the write, gives it an HLC timestamp (a
   version from a hybrid logical clock), and replies. With `--write-acks 0`, it replies at once.
2. Then the primary puts the key in one queue per secondary. A queue holds each key once. As the
   queue drains, the primary sends the latest value of the key.
3. A secondary ignores an entry that is not newer than the one it holds. So the order of the
   batches does not matter, and a repeated batch changes nothing.

Replication uses a second QUIC connection per peer. A slow replication stream therefore does not
hold up forwarded commands.

A delete writes a tombstone (a delete marker) with a TTL of `--tombstone-ttl-ms` (default one
hour). A tombstone replicates like a value, so an older copy of the key cannot come back. A
tombstone reads as a miss. `SCAN`, `DBSIZE`, `RANDOMKEY`, `TYPE`, and `EXISTS` ignore it.

A TTL replicates as an absolute deadline in Unix milliseconds. The clocks of the nodes need to
agree within about 100 ms, so run NTP.

When a new epoch changes the owners of a key, the queues stop carrying the key to nodes that no
longer own it.

### Write acknowledgment

By default the primary replies before any secondary has the write. If the primary fails before
its queue drains, the write is lost. To make the primary wait for secondaries, set
`--write-acks` to a number from 1 to `--replication-factor` minus 1.

With `--write-acks n`, each write that changed a key waits until `n` secondaries store it. A
write that changed nothing, such as `SET NX` on a key that exists, does not wait. The wait lasts
at most `--replication-timeout-ms`. `--write-ack-timeout` sets the reply when the wait ends short:

- `open` (the default) replies normally. The write stays on the primary and replicates later.
- `closed` replies `-NOREPLICAS Not enough good replicas to write.`

The wait ends at once, without the timeout, in two cases. The key has fewer than `n` other owners,
for example in a cluster with fewer nodes than the replication factor. Or fewer than `n` other
owners have a queue that is up, for example while a secondary is down. Without this rule, each
write waits the full timeout while a node is down.

`-NOREPLICAS` does not undo the write. The write applied on the primary and can still reach the
replicas. A client that retries the command applies it again. For `SET` that is harmless. For
`INCR` or `LPUSH`, a retry adds the change twice. Read the key before a retry of such a command.

A write that waits for secondaries needs more time when another node forwards it. The forward
timeout of such a write is `--forward-write-timeout-ms` plus `--replication-timeout-ms`. The
entry node passes `-NOREPLICAS` to the client. It does not retry it.

Each key whose wait ended short counts in `discus_write_unacked_total`, with the attribute `mode`.

`WAIT` is the choice for each request. `--write-acks` makes every write wait. `WAIT numreplicas
timeout` makes the client wait only when it asks. The client sends its writes, then `WAIT`. The
reply is the number of secondaries that hold every earlier write of the connection. `WAIT` does
not change the writes, and it never returns `-NOREPLICAS`. If the count is too low, the client
decides what to do. A `WAIT` costs one round trip to each owner of the written keys. If a
connection writes more keys than `--write-set-keys` between two `WAIT` commands, the count is
exact only when the whole cluster has delivered every write. Otherwise it is 0.

## Reads

A node that owns the key serves a read itself. Otherwise it asks the owners in turn, starting at
a different owner for each command of the connection. Reads of a hot key therefore spread over
every owner. A read moves to the next owner after `--forward-read-timeout-ms`.

A secondary that has no entry for a key asks the primary, then the other owners, and stores what
it finds. This is read repair. A secondary that holds a tombstone does not ask.

Reads can be stale, because replication is asynchronous. Each connection gets read-your-writes
on a best-effort basis through its write set:

- After a write, the entry node records the key and the version that the primary acknowledged.
- A read of a key in the write set goes to the primary. If the entry node owns the key and
  already holds the version, it serves the read itself.
- A key leaves the write set after 5 s (`--write-set-ttl-ms`), by LRU, or after a read that shows
  that every secondary holds the version.
- The bounds are 4096 keys or 1 MiB per connection, and 1% of `--max-memory` for the whole node.
  A write that does not fit is not recorded. The write set never takes memory from the cache.
- The write set ends with the connection. A new connection, also to the same node, can read a
  stale value.
- Counter keys never enter a write set. Every read of a counter key goes to its group leader.

## Hinted handoff

If the primary cannot deliver a write to a secondary, it records a hint. A hint holds the latest
entry of one key for one secondary. These events record hints:

- A replication batch fails or times out (`--replication-timeout-ms`). The secondary is then down
  for the primary, and later writes go to hints at once.
- The queue of a secondary overflows (`--replication-queue-keys`). The oldest keys go to hints,
  and the secondary is lagging.

The primary probes a down secondary every `--replication-retry-ms`. The primary replays the hints
in two cases:

- A probe succeeds, and the epoch lists the secondary as `NORMAL`.
- The queue of a lagging secondary drains below a quarter of its size.

A replay sends the hints in HLC order, one acknowledged batch at a time.

Hints have these bounds:

- `--hint-max-entries` and `--hint-max-bytes` per secondary.
- 5% of `--max-memory` for all secondaries together (`--hint-memory-percent`).
- An age of the tombstone TTL.

A bound evicts the oldest hints. An evicted hint is lost. The next replay starts with the part of
the key space of each lost hint. The secondary drops its copies of those keys. The primary
sends its entries of those parts again, so the secondary has every copy back without a read. Then
the remaining hints follow. If the replay fails or the epoch changes before the end, the next
replay drops and sends those parts again.

The primary drops the hints of a secondary that becomes `DEAD` or no longer owns the key, and
queues those keys for their current owners. Hints live only in the memory of the primary.

## Failover

A node loss changes no data placement until the failure detector declares the node `DEAD`. Then
the next epoch removes the node, and the next owner of each of its keys becomes the primary.
Reads go on during detection, because the other owners answer them.

After a promotion, the new primary compares a digest of the moved keys with each other owner once.
It pulls the entries that are newer there. This covers the writes that the old primary replicated
to only some of the secondaries.

A write can reach the new primary before that comparison ends. See
[Collections after a crash](#collections-after-a-crash) for what the new primary does then.

A write to a primary that fails or times out (`--forward-write-timeout-ms`) is held:

1. The transport reports the peer to the failure detector.
2. The entry node waits for an epoch with a new primary, and tries again at least every 200 ms.
3. After `--hold-budget-ms` (default 3000), the command returns `-TRYAGAIN`.

A held command keeps its place in the pipeline. Later commands on the same key wait for it.

A command that never left the entry node is always sent again. A command that was sent but got no
reply can have run already. The entry node sends such a command again for these commands only,
because they are safe to apply twice:

`SET` without `NX` or `XX`, `DEL`, `UNLINK`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`,
`PERSIST`, `MSET`, `HSET`, `HDEL`, `SADD`, `SREM`, `ZADD` without `INCR`, and `ZREM`.

Every other command returns `-TRYAGAIN` at once, because it can have run already.

## Collections after a crash

A list, set, hash, or sorted set replicates as one whole value, and the newest version of a key
wins. A command such as `RPUSH` reads the stored value, changes it, and stores a new version. If
the primary runs that command on an older copy, or on a missing key, the new version replaces
the complete copies on the other owners. The same applies to `INCR`, `APPEND`, and every other
write that builds on the stored value.

A node that becomes the primary of a key therefore confirms the key before it runs such a write.
This applies to a secondary that is promoted after a crash, and to a new node that joins.

1. The primary asks the nodes that can hold a newer copy. After a crash, they are the other
   owners of the key. After a join, they are the old owners that still send their handoff.
2. The primary applies each answer that is newer than its own copy. Then it runs the command.
3. If a node does not answer within `--forward-write-timeout-ms`, and the failure detector sees
   that node as alive, the command returns `-TRYAGAIN the cluster is changing, try again later`.
   The command changed nothing, so the client can send it again.

The primary confirms each key once for each epoch change. The confirmation ends when the handoff
toward the primary is complete and its comparison after a promotion ended. `SET` without `NX`,
`XX`, `GET`, or `KEEPTTL`, `DEL`, and `MSET` replace the value, so they run without confirmation.
Reads run without confirmation too, so a read on a new primary can be stale for a moment.

After the crash of one node of a cluster with three copies, these guarantees hold for a key:

- A write that every owner stored before the crash is not lost. Later writes build on it. A
  replacement node that joins before or after the failure detector removes the crashed node does
  not change this.
- With `--write-acks 1` or `2`, a write that the primary acknowledged before the crash is on at
  least one surviving owner. The new primary reads that copy before it changes the key, so the
  write is not lost. A member that a pop or `SREM` removed does not come back.
- With `--write-acks 0`, the crash can lose the writes that the crashed primary acknowledged and
  did not copy yet. Replication takes milliseconds, so these are the newest writes only. A pop
  among them comes back. A key never loses older members.
- While a node is down, a write with `--write-acks 2` cannot reach two secondaries. Its wait ends
  at once, so it is on the primary and not yet on the other survivor. See
  [Write acknowledgment](#write-acknowledgment).

A loss is still possible in these cases:

- A second owner fails before it copies a write that only it holds.
- Two nodes act as the primary of one key. This can happen for the time that a new epoch needs to
  reach every node. Each node writes its own version, and the older version loses its newest
  members.
- A handoff ends without all entries. A source gives up on a new owner after four failed batches,
  and a new owner gives up after `--handoff-timeout-ms`. After that, a missing key reads as
  missing, and a push starts a new list.
- A command returns `-TRYAGAIN` after the primary ran it, because the reply was lost. A client
  that sends `RPUSH` or `INCR` again then applies it twice. See [Failover](#failover).

## Handoff

A node that gains owner slots receives the entries of those keys. A join, a death, and a drain all
start a handoff, so a new owner does not start empty.

- Each node that held the keys scans its store and sends the entries that the new owner gained.
  For each key, the first old owner that is still a member sends the full entry. The other old
  owners send only the key and its version, and the new owner asks for the keys it lacks.
- A node runs one scan at a time. A scan covers every ownership change since the oldest change
  that waits. Changes that arrive during a scan wait for the next scan, so a burst of epochs costs
  one or two scans.
- A scan sends at most `--handoff-rate-bytes` per second (default 32 MiB). Entries that change
  after the scan starts replicate as usual.
- While its handoff is incomplete, a new owner that misses a key asks the old owners that have
  not finished their part. This applies to reads and writes. The fallback ends in three cases:
  every old owner finished or gave up, the old owners leave, or `--handoff-timeout-ms` (default
  5 minutes) ends. After that, a miss is a miss.
- A write that builds on the stored value, such as `INCR` or `RPUSH`, asks those old owners also
  when the new owner holds a copy. The copy can be older than the copy of the old primary. If an
  old owner that is alive does not answer, the write returns `-TRYAGAIN`. See
  [Collections after a crash](#collections-after-a-crash).
- After a scan reached every new owner, the old owner drops the keys it no longer owns. First it
  offers each key at its version to every current owner. An owner asks for the key if its own
  copy is older, and the old owner sends what the owners ask for. The old owner keeps a key in
  these cases: an owner did not answer, an owner did not store the key, an owner runs another
  epoch, or a newer write changed the key in the meantime.
- After an epoch change, keys that wait in a replication queue or a hint for a node that no
  longer owns them, or that left, go to the queues of their current owners.
- A receiver keeps an expired entry until the sweep removes it, and an older copy never replaces
  it. After the sweep, or after a tombstone outlived `--tombstone-ttl-ms`, the receiver has no
  record of the key. An older copy from a handoff can then bring the key back. The drop of moved
  keys offers its copies to every current owner. Thus a key that expired during the scan, and
  that the sweep removed, can come back once.

`/startupz` passes only after the node received its handoff. A rolling restart therefore waits for
each new pod to fill before it replaces the next one.

## Strong counters

Keys with the prefix `--counter-prefix` (default `cnt:`) are counter keys. Every command on a
counter key is linearizable. Each command acts at one moment between its request and its reply,
and every client sees the same order. Counter keys never take the asynchronous replication path.
The prefix decides the path before the value is read. So a plain `SET` of a counter key cannot
overwrite a counter with a stale value.

### Groups and leaders

The counter keys split into `--counter-groups` groups (default 8) by a hash of the key. Each group
has one leader, and the leader runs every command of the group, also the reads. The node that a
client is connected to forwards the command to the leader. Nodes learn the leader from the leader
hints in gossip, from the group lease, and from the `RAFT_LEADER` question to the other members.

A group runs in one of two modes:

- Leader-follower mode with fewer than three `NORMAL` members.
- Raft mode with three or more `NORMAL` members. A Raft group of two voters cannot survive the
  loss of one, so a small cluster uses leader-follower mode.

The target voters of a group are the top three `NORMAL` members by HRW (rendezvous hashing) with
the group as the key.

### Leader-follower mode

The Kubernetes `Lease` `<prefix>-<g>` names the leader of group `g`. The value `<prefix>` is
`--counter-lease-prefix` (default `discus-counter`). The duration of the lease is
`--counter-lease-duration-ms` (default 5 s), and the leader renews it every
`--counter-lease-renew-ms` (default 1 s).

- The leader serves only while its lease is valid by its own clock, minus
  `--counter-lease-margin-ms` (default 1 s). Otherwise it returns `-TRYAGAIN`. Two leaders never
  serve one group at the same time.
- The leader sends each write to its follower and waits up to `--counter-follower-timeout-ms`
  (default 50 ms) for the acknowledgement. After a timeout, it replies anyway and sends a fresh
  snapshot to the follower later. A new follower starts with a snapshot.
- Leadership is sticky. When the follower misses two syncs from the leader, it starts to read the
  lease. It takes the lease when one full lease duration passes without a renewal. The other
  members wait two lease durations without a leader before they read the lease.
- A failover takes about one lease duration plus two renew intervals. It loses the writes that a
  lagging follower missed. With one node, a node loss loses the counters. In this mode the
  counters depend on the API server.

With `--lease-provider none` and with static membership, no lease fences the leader. The epoch
names the leader: the previous leader, else the previous follower, else the top member by HRW.
This mode cannot fence a leader and is for development only.

### Raft mode

The leader writes each command to a replicated log. It replies once two of three voters hold the
entry. A read asks a quorum first (ReadIndex), so a read never sees an old value. The log, the
snapshots, and the votes live in memory.

- A restarted pod has a new node ID, so it enters a group only as a learner. A node that discards
  its counters also enters as a new learner.
- The leader adds each missing target as a learner. It waits until the learner is within
  `--raft-catchup-entries` (default 100) entries of the log end. When all three targets are ready,
  one change replaces the voters with the targets. A node starts at most one change every 200 ms.
- The leader never makes a group of two voters, because one lost replica stops such a group.
- A voter is dead when the epoch marks it `DEAD`, or when it does not answer for
  `--raft-voter-timeout-ms` (default 10 s), or when a live node refuses its replica. The leader
  replaces a dead voter when the replacement
  is ready, and it removes a dead learner at once.
- A group that lost a majority of its voters starts a new instance on the leader or on the top
  live voter. This also frees a joint change that can no longer commit.
- A minority side of a partition returns `-TRYAGAIN`.
- A snapshot follows every `--raft-snapshot-entries` (default 10000) entries, or sooner when the
  log bytes pass half of the log limit (see [Memory](#memory)). A learner that is far behind
  receives the snapshot.

### Mode switches

- Up: after three `NORMAL` members for `--counter-dwell-ms` (default 30 s), the lease holder of
  each group creates a Raft group with itself as the only voter and its state as the start. It
  lets the lease expire. The other members join as learners.
- Down: below three members, a group switches at once. The Raft leader takes the lease. If the
  leader is gone and the `NORMAL` voters are a majority, they elect a new leader first, and that
  leader switches. Only when they are no majority does a surviving voter take the lease. Other
  members wait one lease duration first. If the quorum was already lost, the last committed
  writes can be lost.

### Quorum loss

- When two of three voters are `DEAD`, the surviving voter makes itself the only voter of a new
  Raft group with its state.
- When every voter is `DEAD`, the top target creates the group again, empty. Its counters are
  lost.
- `POST /admin/raft/force-reconfigure` acts at once, before the failure detector declares the
  voters `DEAD`. On every group in which the node is a voter, the node becomes the only voter
  with its state. Add `?group=<g>` for one group. The reply lists the groups that changed. The
  route needs admin credentials, like `/admin/drain`.

`GET /admin/counters` shows the role of the node in each group, the leader, the voters, and the
learners.

A false `DEAD` during a partition lets both sides rebuild a group. On heal, the losing side
discards its counters, and the writes that it accepted are lost.

### Startup and drain

After `--counter-settle-timeout-ms` (default 45 s), the node passes `/startupz` without the counter
tier and logs a warning. Its promotion continues. A restart gives a pod a new node ID and starts the
promotion again, so a wait without an end can stop a rollout.

`/startupz` looks at every group. A group is settled for the node in four cases:

- The node is a voter of a Raft group that targets it.
- The node is the synced follower.
- The node is the leader.
- The group does not need the node.

A later change of the targets does not make a serving node unready.

A drain hands the counter roles over. See [Drain](#drain).

### Change the number of groups

A change of `--counter-groups` moves keys to other groups, so it is an offline procedure.
Linearizability does not hold across it, and Discus does not automate it:

1. Stop the clients that write counter keys.
2. Read every counter key with `GET` and `PTTL`, and save the values.
3. Restart every node with the new `--counter-groups`. A full cold restart clears the counters.
4. Write the saved values back with `SET` and `PX`.
5. Start the clients again.

### Growth from one node to three

- One node holds the cluster lease and every group lease. The effective replication factor is 1.
- A second node gains every key. It receives a handoff of the whole store and a snapshot of every
  group as follower. The effective replication factor is 2.
- A third node gains about a third of the owner slots. After the dwell time, every group switches
  to Raft with three voters, and the replication factor is 3.

Shrinking runs the same steps in reverse.

## Rejoin after a partition

A node that the winning epoch does not list joins again. It discards its counters. The node
measures the time since it last heard from the winning members:

- Shorter than the tombstone TTL: it keeps its store. It clears only the parts of the store that
  dropped tombstones early.
- The tombstone TTL or longer: it clears the store, because the deletes that it missed can be gone
  everywhere.

## Memory

`--max-memory` is one budget for entries, tombstones, hints, write sets, and counter state. The
budget applies to the live heap of the process, which is the bytes that the program allocates and
does not free. `INFO` shows it as `used_memory`. The field `used_memory_dataset`
is the estimate for the stored data alone. The field `allocator_committed` is the memory that
the allocator holds from the operating system. At the limit, the node evicts in this order:

1. Normal entries, by sampled LRU.
2. The oldest hints.
3. The oldest tombstones. The node marks their part of the store for a refill, and a rejoin
   clears that part.

In the first step, a node evicts only entries that it is primary for, or that it no longer
owns. An eviction reaches the replicas as a delete.
Replicas store copies over the budget, as Valkey does with `replica-ignore-maxmemory yes`. A
write that cannot fit after eviction gets `-OOM command not allowed when used memory > 'maxmemory'.`

The node turns off transparent huge pages for its own process at startup, as Valkey does by
default. With huge pages, the allocator cannot give freed memory back in small parts. Under write
churn, the resident memory then grows to about 1.6 times the live heap.

The kernel does not kill the process on the live heap. It kills on the memory that the cgroup
charges: the resident pages and the kernel memory, such as socket buffers. Under write churn, the
resident memory is 1.4 to 1.6 times the live heap, because the allocator cannot give back pages
that hold a few live blocks. So the node reads the charge of its cgroup every 100 ms. If the
charge is above `--memory-limit-percent` (default 85) of the container memory limit, the node
lowers its budget by the difference and evicts down to it. The lowered budget never goes below
half of `--max-memory`. Without a container memory limit, only `--max-memory` applies.

Each key costs its hash table slot, 129 bytes, on top of its key and value. A tombstone costs the
same slot, and the tombstone share counts it. A hash table does not shrink when keys go. The TTL
sweep shrinks a table when fewer than 1 in 8 of its slots hold a key, as Valkey does.

Tombstones also have their own share, `--tombstone-reserve-percent` (default 5). Past it, the oldest
tombstones go first. Write sets are never evicted for memory. Each key that enters a write set must
fit its bounds.

Counter state is never evicted. It has its own share, `--counter-memory-percent` (default 5). Each
counter key costs its key, its value, and 64 bytes on every node that holds the group. When the
counter bytes of the leader reach the share, a write that can grow the state returns
`-OOM command not allowed when the counter reserve is full`. `DEL`, `UNLINK`, `GETDEL`, `PERSIST`,
the expiry commands, and `FLUSHALL` still work. An expired counter key uses the share until it is
removed.
Every 10 s, the leader of each group with expired keys removes them from every replica.

In Raft mode the log entries of a replica count in the share too. Each replica may keep log
entries up to its part of the share, the share divided by `--counter-groups`. Past half of that
part, the replica takes a snapshot and drops the log up to it. While the log of a leader is above
its part, a write that can grow the state returns the same `-OOM` error.

## Databases

A client that never sends `SELECT` uses database 0. `SELECT <db>` accepts the databases from 0 to
the count of the cluster minus 1. The default count is 1. Each database is a separate key space,
and a key name has the same slot and the same owners in every database. Strong counters, the keys
with the counter prefix, are kept for each database. `MOVE` and `COPY` refuse a counter key.

`SWAPDB` returns `-ERR SWAPDB is not allowed in cluster mode`, as a Valkey cluster does. `COPY`
reads its source on the primary. `INFO keyspace` shows one line for each database that holds keys.
See [Command compatibility](compatibility.md#numbered-databases) for every command.

### How nodes share the count

Each node reports its own count in its gossip record. The count of the cluster is the smallest
count of the `NORMAL` members. `SELECT`, `MOVE`, and `COPY` compare their database number with it.

- A raise applies at once.
- A lower count applies only after it holds for 10 seconds. It never applies while a member has no
  gossip record. Then each node deletes the data of the removed databases.
- After a drop, a node refuses replicated data for the removed databases until the count rises
  again. The metric `discus.databases.dropped` counts the refused entries.
- A node that joins takes the larger of its own count and the count of the cluster, unless it runs
  with `--lower-databases`.

### Raise the count

Raise the chart value `databases` and upgrade the release. The chart writes the value into the
ConfigMap. Each node reads the file at its next reload and raises its count. No node restarts.
The last node reports the new count, and then `SELECT` of a new database works. Before that, it
returns `-ERR DB index is out of range`.

A node that you start with `--databases` uses the flag and ignores the value in the file. The chart
never renders the flag, so a raise of the chart value always reaches the nodes.

### Lower the count

A lower value in the file applies nothing. The node keeps its count and shows
`config_restart_pending:databases` in `INFO discus`.

To lower the count, replace the nodes. Start the replacement nodes with the lower `--databases`
value and with `--lower-databases`. When the first replacement node is `NORMAL`, the count of the
cluster drops after 10 seconds. Each node then deletes the data of the removed databases. A later
raise starts with empty databases. Lowering the count deletes data. Make sure that you want this
first.

### Static membership

Static nodes do not gossip, so they cannot share a count. A node with `--membership static`
refuses `--databases` above 1.

### Upgrade notes

A build without multi-database support cannot join a cluster with more than one database. The join
is refused and the node retries. In a cluster with more than one database, `SELECT` above 0
returns `-ERR multiple databases need every node to support them` while any member lacks the
support. Database 0 works as before.

An older build ignores the database of a message. It stores every replicated key in database 0.
The Raft log of a counter group can also keep commands for databases above 0 after the count
drops. An older node that joins the group replays them into database 0.

A cluster that served more than one database needs a full cold restart before it takes an older
build. A cold restart loses all data. A lower count and a wait are not enough. Before you lower
the count, clear the databases above 0 with `FLUSHDB`.

## Multi-key and keyspace commands

| Command | Behavior in a cluster |
| --- | --- |
| `MGET` | Groups the keys by owner, asks each owner once, and returns the values in the order of the request. |
| `EXISTS` | Groups the keys by owner and adds the counts. |
| `MSET`, `DEL`, `UNLINK` | Group the keys by owner. This is not atomic. If one part fails, the command returns `-TRYAGAIN` and the other parts stay applied. A retry of the whole command is safe. |
| `SCAN`, `RANDOMKEY` | Look at the keys of the selected database on the node that the client is connected to only. Counter keys are not listed. |
| `DBSIZE` | Adds the key counts of the selected database on every member that answers and divides the sum by the replication factor. The result is an estimate. Counter keys do not count. |
| `FLUSHDB`, `FLUSHALL` | `FLUSHDB` clears the selected database and `FLUSHALL` clears every database, on every member that answers. Each member also drops its replication queues, its hints, and its handoffs. A write that is on its way during the flush can survive it. Then each counter group clears its counters. If a group has no leader or no quorum, the reply is `-TRYAGAIN FLUSHALL cleared the cache and <n> of <G> counter groups`. A node can lack the database count of a member, for example just after it starts. Then `FLUSHDB` gets this reply with 0 groups, and the counters stay. A retry is safe. |

Multi-key commands on counter keys split by group. The keys of one group run as one command on
its leader, so they are atomic. Keys of several groups fan out like normal keys. A command that
mixes counter keys and other keys returns
`-ERR counter keys and other keys cannot be mixed in one command`.

## Run Authelia on Discus

[Authelia](https://www.authelia.com/) is an authentication server. It can keep its user sessions
in a Discus cluster through its `session.redis` settings. Discus does not make sessions strongly
consistent. A node loss can lose the last session writes that the primary did not replicate yet.

Follow these requirements:

- Set `--primary-read-prefix authelia-session` on every node. Authelia names each session key
  with this prefix. A read of a session then goes to the primary and returns the latest write,
  also on a new connection.
- Keep `--hold-budget-ms` plus `--replication-timeout-ms` plus two times
  `--forward-write-timeout-ms` below the 3 s read timeout of the Authelia client. A delete of a
  listed key can spend the write forward timeout and the replication timeout before the hold
  starts. With the other defaults, set `--hold-budget-ms 1500`.
- Set `--forward-read-timeout-ms 200`. A read of a listed key makes one attempt and has no
  replica fallback, so the default of 20 ms can fail a read on a busy primary.
- Use TLS and a password between Authelia and Discus. Set `--tls-mode`, `--tls-cert`, and
  `--tls-key`. Set `--acl-file` to a file that gives the user `default` a password. See
  [One password for every client](security.md#one-password-for-every-client).
- Set `database_index` to 0.
- Do not configure the `high_availability` section of `session.redis`, because Discus has no
  Sentinel support. To survive a node loss, point `host` at a load balancer or a DNS name that
  resolves to the nodes.

Start each node with these flags, in addition to the cluster flags:

```bash
discus \
  --primary-read-prefix authelia-session \
  --hold-budget-ms 1500 \
  --forward-read-timeout-ms 200 \
  --tls-mode node \
  --tls-cert /etc/discus/tls.crt \
  --tls-key /etc/discus/tls.key \
  --acl-file /etc/discus/users.acl
```

Configure Authelia with the password of the user `default`:

```yaml
session:
  redis:
    host: 'cache.example.com'
    port: 6379
    password: 'the password of the user default'
    database_index: 0
    tls:
      server_name: 'cache.example.com'
      minimum_version: 'TLS1.2'
```

Sessions live in memory only. A full restart of the cluster signs out every user.

The task `mise run authelia-e2e` runs Authelia in a container against three nodes. It needs
Docker. It covers sign-in, a second factor, a session on later requests, and sign-out. It runs over
TLS without a password.

## Limits of this release

- Replication is asynchronous. A node loss can lose the last writes, including deletes, that the
  primary did not replicate yet. [Collections after a crash](#collections-after-a-crash) lists
  the exact guarantee.
- Multi-key reads (`MGET`, `EXISTS`) do not use read repair or the previous-epoch fallback. A
  missing key reads as a miss.
- 0-RTT is off. Every new connection takes a full handshake.
