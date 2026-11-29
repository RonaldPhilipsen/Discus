//! Node configuration, parsed from command-line flags and the optional `--config` file.

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser, ValueEnum};
use discus_placement::{ClusterId, NodeId};

use crate::settings::{FileSettings, Kind, KEYS};

/// A peer: `<addr>` or `<node-id>@<addr>`, with an optional `/<client-addr>` after the address.
/// With gossip it is a discovery seed, and the ID is only an expectation. With static membership
/// the ID is required, and the client address is the one that the member advertises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Peer {
    pub id: Option<NodeId>,
    pub addr: SocketAddr,
    pub client_addr: Option<SocketAddr>,
}

/// Whether the node answers the cluster topology commands (spec section "Client listeners").
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TopologyMode {
    /// Answer when the node has a redirect listener.
    Auto,
    /// Always answer. Without a redirect listener the replies name the `--listen` addresses.
    On,
    /// Never answer.
    Off,
}

/// How the node learns the member list (spec section 6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MembershipMode {
    /// SWIM gossip with the lease bootstrap. `--peer` entries are discovery seeds.
    Gossip,
    /// The fixed member list of `--peer`, with no gossip and no failure detection.
    Static,
}

/// The cluster lease provider (spec section 6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LeaseKind {
    /// The Kubernetes `Lease`. Needs the `k8s` build feature.
    K8s,
    /// No lease: a node forms a cluster alone after the bootstrap deadline. Development only.
    None,
}

impl LeaseKind {
    /// `k8s` when the binary has the `k8s` feature, else `none`.
    pub const fn default_kind() -> LeaseKind {
        if cfg!(feature = "k8s") {
            LeaseKind::K8s
        } else {
            LeaseKind::None
        }
    }
}

/// The reply to a write whose secondaries do not acknowledge in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum AckTimeout {
    /// Send the normal reply anyway. The write stays on the primary and replicates later.
    Open,
    /// Reply with an error.
    Closed,
}

impl AckTimeout {
    pub fn as_str(self) -> &'static str {
        match self {
            AckTimeout::Open => "open",
            AckTimeout::Closed => "closed",
        }
    }
}

impl std::fmt::Display for AckTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::fmt::Display for LeaseKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            LeaseKind::K8s => "k8s",
            LeaseKind::None => "none",
        })
    }
}

/// Configuration for one Discus node.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "discus",
    about = "A Redis-compatible, horizontally scalable cache"
)]
pub struct Config {
    /// Client (RESP) listen address.
    #[arg(long, default_value = "0.0.0.0:6379")]
    pub listen: SocketAddr,
    /// Redirect listener address: a second RESP listener that answers `-MOVED` for keys that
    /// another node serves. Off by default.
    #[arg(long)]
    pub redirect_listen: Option<SocketAddr>,
    /// The client address that topology replies and `-MOVED` name. Default: the IP of the
    /// cluster address with the bound `--redirect-listen` port, else the bound `--listen` port.
    #[arg(long)]
    pub client_advertise: Option<SocketAddr>,
    /// A host name template for topology replies and `-MOVED`. `{ip}` becomes the advertised IP
    /// with dashes. An empty value means no host name.
    #[arg(long)]
    pub client_hostname: Option<String>,
    /// Whether the topology commands answer: `auto` (with a redirect listener), `on`, or `off`.
    #[arg(long, value_enum, default_value_t = TopologyMode::Auto)]
    pub cluster_topology: TopologyMode,
    /// Admin (probes) listen address.
    #[arg(long, default_value = "0.0.0.0:9100")]
    pub admin_listen: SocketAddr,
    /// Number of store shards.
    #[arg(long, default_value_t = 256)]
    pub shards: usize,
    /// Memory budget in bytes. Default: 60% of the container memory limit, or 1 GiB without a
    /// limit.
    #[arg(long, default_value_t = default_max_memory(), hide_default_value = true)]
    pub max_memory: u64,
    /// The share of the container memory limit, in percent, that the node keeps its memory
    /// below. Above it, the node evicts keys even under `--max-memory`, because the allocator
    /// keeps more memory resident than the live heap that the budget counts.
    #[arg(long, default_value_t = 85, value_parser = clap::value_parser!(u64).range(1..=100))]
    pub memory_limit_percent: u64,
    /// How long a delete marker (tombstone) lives, in milliseconds.
    #[arg(long, default_value_t = discus_store::DEFAULT_TOMBSTONE_TTL_MS)]
    pub tombstone_ttl_ms: u64,
    /// The share of the memory budget for tombstones, in percent. Past it, the oldest
    /// tombstones are dropped and their shards marked for refill.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=100))]
    pub tombstone_reserve_percent: u64,
    /// Maximum key size in bytes.
    #[arg(long, default_value_t = 65536)]
    pub max_key_bytes: usize,
    /// Maximum value size in bytes.
    #[arg(long, default_value_t = 67_108_864)]
    pub max_value_bytes: usize,
    /// Maximum bytes buffered for one unfinished request on a connection.
    #[arg(long, default_value_t = 134_217_728)]
    pub max_request_bytes: usize,
    /// Maximum in-flight commands per connection.
    #[arg(long, default_value_t = 10_000)]
    pub max_pipeline: usize,
    /// Maximum open client connections on both client listeners. 0 means no limit.
    #[arg(long, default_value_t = 10_000)]
    pub max_clients: usize,
    /// Maximum members in one collection value.
    #[arg(long, default_value_t = 1_048_576)]
    pub max_collection_members: usize,
    /// Seconds to wait for connections to drain on shutdown.
    #[arg(long, default_value_t = 30)]
    pub shutdown_timeout_secs: u64,
    /// Number of owners per key: the primary plus its secondaries. At least 1.
    #[arg(long, default_value_t = discus_placement::DEFAULT_RF, value_parser = parse_rf)]
    pub replication_factor: usize,
    /// The number of databases that clients can select with `SELECT`, as in Valkey. Above 1
    /// needs gossip membership.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=65536))]
    pub databases: u32,
    /// Keep this node's `--databases` when it joins a cluster with more databases. The cluster
    /// count then drops to this node's count.
    #[arg(long)]
    pub lower_databases: bool,
    /// Placement weight of this node. Finite and greater than zero.
    #[arg(long, default_value_t = 1.0, value_parser = parse_weight)]
    pub weight: f64,

    /// This node's ID, 32 hex digits. Random by default. Required with static membership.
    #[arg(long)]
    pub node_id: Option<NodeId>,
    /// The cluster ID, 32 hex digits. Required with static membership. With gossip it is the ID
    /// that this node mints if it forms a cluster.
    #[arg(long)]
    pub cluster_id: Option<ClusterId>,
    /// How the node learns the member list.
    #[arg(long, value_enum, default_value_t = MembershipMode::Gossip)]
    pub membership: MembershipMode,
    /// Node-to-node (QUIC, UDP) listen address.
    #[arg(long, default_value = "0.0.0.0:7379")]
    pub cluster_listen: SocketAddr,
    /// A peer as `<address>` or `<node-id>@<address>`. A discovery seed with gossip, a member
    /// with static membership. Repeatable.
    #[arg(long = "peer", value_parser = parse_peer)]
    pub peers: Vec<Peer>,
    /// A headless Service name to resolve for discovery seeds, as `<host>` or `<host>:<port>`.
    /// The port defaults to the `--cluster-listen` port.
    #[arg(long)]
    pub discovery_dns: Option<String>,
    /// The node-to-node address that other members use. Default: `--cluster-listen` when its IP
    /// is specified, else the local address toward the first seed.
    #[arg(long)]
    pub cluster_advertise: Option<SocketAddr>,
    /// Node-to-node RPC (QUIC, UDP) listen address, with gossip membership. With static
    /// membership RPC shares `--cluster-listen`.
    #[arg(long, default_value = "0.0.0.0:7380")]
    pub rpc_listen: SocketAddr,
    /// The RPC address that other members use. Default: the IP of the cluster advertise address
    /// with the bound `--rpc-listen` port.
    #[arg(long)]
    pub rpc_advertise: Option<SocketAddr>,
    /// Raise the nice value of the data runtime threads by this much over the process value,
    /// from 0 to 19. The result is capped at 19. The control thread keeps the process value, so
    /// it wins CPU under a quota. 0 changes nothing. Linux only.
    #[arg(long, default_value_t = 5)]
    pub data_nice: i32,
    /// The cluster lease provider.
    #[arg(long, value_enum, default_value_t = LeaseKind::default_kind())]
    pub lease_provider: LeaseKind,
    /// The name of the cluster lease.
    #[arg(long, default_value = "discus-cluster")]
    pub lease_name: String,
    /// The namespace of the cluster lease. Default: the service account namespace.
    #[arg(long)]
    pub lease_namespace: Option<String>,
    /// The lease duration, in milliseconds. A whole number of seconds, greater than
    /// `--lease-renew-ms`.
    #[arg(long, default_value_t = 15_000)]
    pub lease_duration_ms: u64,
    /// The lease renewal interval, in milliseconds.
    #[arg(long, default_value_t = 5_000)]
    pub lease_renew_ms: u64,
    /// Time to look for a NORMAL peer before the node tries the lease, in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    pub bootstrap_deadline_ms: u64,
    /// The gossip protocol period: one probe per period, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub gossip_interval_ms: u64,
    /// Time to wait for a direct probe ack, in milliseconds.
    #[arg(long, default_value_t = 500)]
    pub gossip_probe_timeout_ms: u64,
    /// Members asked to probe a target that missed a direct probe.
    #[arg(long, default_value_t = 3)]
    pub gossip_indirect_probes: usize,
    /// The detector score that makes a member suspect.
    #[arg(long, default_value_t = 8.0)]
    pub phi_suspect: f64,
    /// The detector score that makes a suspect member dead after the minimum suspicion time.
    #[arg(long, default_value_t = 16.0)]
    pub phi_dead: f64,
    /// Detector evidence of one data-path failure. One failed probe adds `--phi-suspect`.
    #[arg(long, default_value_t = 10.0)]
    pub data_path_weight: f64,
    /// The suspicion timeout once enough nodes confirm a suspicion, in milliseconds. No suspect
    /// becomes dead sooner.
    #[arg(long, default_value_t = 3_000)]
    pub suspicion_min_ms: u64,
    /// The suspicion timeout without confirmations, in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    pub suspicion_max_ms: u64,
    /// PEM file with the CA that issues node certificates.
    #[arg(long)]
    pub cluster_ca: Option<PathBuf>,
    /// PEM file with this node's certificate chain.
    #[arg(long)]
    pub cluster_cert: Option<PathBuf>,
    /// PEM file with this node's private key.
    #[arg(long)]
    pub cluster_key: Option<PathBuf>,
    /// Seconds between checks of the certificate files, of the client listener and of the
    /// cluster. After a change, new connections use the new certificates. 0 turns it off.
    #[arg(long, default_value_t = 10)]
    pub tls_reload_secs: u64,
    /// The URI SAN that every peer certificate must carry. Empty: any certificate from the CA.
    #[arg(long, default_value = "spiffe://cluster.local/ns/default/sa/discus")]
    pub cluster_san: String,
    /// Forward timeout for reads, in milliseconds. Then the next owner is tried.
    #[arg(long, default_value_t = 500)]
    pub forward_read_timeout_ms: u64,
    /// Forward timeout for writes, in milliseconds.
    #[arg(long, default_value_t = 2000)]
    pub forward_write_timeout_ms: u64,
    /// Timeout for a QUIC connect plus HELLO, in milliseconds.
    #[arg(long, default_value_t = 2000)]
    pub cluster_handshake_timeout_ms: u64,
    /// QUIC idle timeout, in milliseconds.
    #[arg(long, default_value_t = 30_000)]
    pub cluster_idle_timeout_ms: u64,
    /// QUIC keep-alive interval, in milliseconds.
    #[arg(long, default_value_t = 5_000)]
    pub cluster_keep_alive_ms: u64,
    /// Largest node-to-node frame this node accepts, in bytes.
    #[arg(long, default_value_t = discus_wire::DEFAULT_MAX_FRAME)]
    pub cluster_max_frame_bytes: usize,
    /// Read from any owner, with this node first when it owns the key (spec section 7). With
    /// `false`, every read goes to the primary.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true",
          action = clap::ArgAction::Set)]
    pub read_from_replicas: bool,
    /// Keys that wait in the replication queue of one peer. Past it, the oldest go to hints.
    #[arg(long, default_value_t = 65_536)]
    pub replication_queue_keys: usize,
    /// Keys in one replication batch.
    #[arg(long, default_value_t = 512)]
    pub replication_batch_keys: usize,
    /// Time for a peer to acknowledge a replication batch, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub replication_timeout_ms: u64,
    /// Secondaries that store each write before the primary replies.
    #[arg(long, default_value_t = 0)]
    pub write_acks: usize,
    /// The reply to a write that the secondaries do not acknowledge in `--replication-timeout-ms`.
    #[arg(long, value_enum, default_value_t = AckTimeout::Open)]
    pub write_ack_timeout: AckTimeout,
    /// Time that a write to a failed primary waits for a new primary, in milliseconds. Then it
    /// returns `-TRYAGAIN`.
    #[arg(long, default_value_t = 3_000)]
    pub hold_budget_ms: u64,
    /// Keys in the write set of one connection, at most. The `WAIT` record of the connection has
    /// the same cap.
    #[arg(long, default_value_t = 4_096)]
    pub write_set_keys: usize,
    /// Bytes in the write set of one connection, at most. The `WAIT` record of the connection has
    /// the same cap.
    #[arg(long, default_value_t = 1_048_576)]
    pub write_set_bytes: usize,
    /// The share of the memory budget for the write sets and the `WAIT` records of every
    /// connection, in percent.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..=100))]
    pub write_set_memory_percent: u64,
    /// Time that a written key stays in the write set, in milliseconds.
    #[arg(long, default_value_t = 5_000)]
    pub write_set_ttl_ms: u64,
    /// Keys with this prefix are strong counter keys. Counter groups serve them linearizably.
    #[arg(long, default_value = "cnt:")]
    pub counter_prefix: String,
    /// Keys with this prefix read from the primary only and never enter a write set. A counter
    /// key stays a counter key. Repeat the flag for more prefixes.
    #[arg(long)]
    pub primary_read_prefix: Vec<String>,
    /// Counter groups (spec section 10). A change is an offline re-shard.
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u16).range(1..=1024))]
    pub counter_groups: u16,
    /// The share of the memory budget for counter state, in percent. Past it, counter writes
    /// return `-OOM`.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=100))]
    pub counter_memory_percent: u64,
    /// Time that a counter command waits for a leader, a quorum, or a commit, in milliseconds.
    /// Then it returns `-TRYAGAIN`.
    #[arg(long, default_value_t = 1_000)]
    pub counter_timeout_ms: u64,
    /// The name prefix of the counter group leases. The lease of group `g` is `<prefix>-<g>`.
    /// Every member of a cluster uses the same value, and each cluster in a namespace its own.
    #[arg(long, default_value = "discus-counter")]
    pub counter_lease_prefix: String,
    /// The duration of a counter group lease, in milliseconds. A whole number of seconds,
    /// greater than `--counter-lease-renew-ms` plus `--counter-lease-margin-ms`.
    #[arg(long, default_value_t = 5_000)]
    pub counter_lease_duration_ms: u64,
    /// The renewal interval of a counter group lease, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub counter_lease_renew_ms: u64,
    /// A leader stops serving this long before its lease ends by its own clock, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub counter_lease_margin_ms: u64,
    /// Time that a leader-follower leader waits for the follower ack of a write, in
    /// milliseconds. Then it replies anyway and marks the follower lagging.
    #[arg(long, default_value_t = 50)]
    pub counter_follower_timeout_ms: u64,
    /// Time with three `NORMAL` members before the counter groups switch to Raft, in
    /// milliseconds.
    #[arg(long, default_value_t = 30_000)]
    pub counter_dwell_ms: u64,
    /// The Raft heartbeat interval of the counter groups, in milliseconds.
    #[arg(long, default_value_t = 100)]
    pub raft_heartbeat_ms: u64,
    /// The shortest Raft election timeout, in milliseconds. The longest is twice that.
    #[arg(long, default_value_t = 1_000)]
    pub raft_election_timeout_ms: u64,
    /// Log entries between two Raft snapshots of a counter group.
    #[arg(long, default_value_t = 10_000)]
    pub raft_snapshot_entries: u64,
    /// A learner within this many log entries of the leader becomes a voter.
    #[arg(long, default_value_t = 100)]
    pub raft_catchup_entries: u64,
    /// The leader removes a voter that has not answered for this long, in milliseconds.
    #[arg(long, default_value_t = 10_000)]
    pub raft_voter_timeout_ms: u64,
    /// How long the startup probe waits for the counter tier to settle after the node turns
    /// `NORMAL`, in milliseconds. Keep it below the startup probe budget.
    #[arg(long, default_value_t = 45_000)]
    pub counter_settle_timeout_ms: u64,
    /// Bytes per second that one handoff scan sends at most.
    #[arg(long, default_value_t = 33_554_432)]
    pub handoff_rate_bytes: u64,
    /// Time after which a node gives up on an incoming handoff, in milliseconds. Its
    /// previous-epoch fallback ends then too.
    #[arg(long, default_value_t = 300_000)]
    pub handoff_timeout_ms: u64,
    /// Hand entries to nodes that gain ownership. Off only for comparisons in tests.
    #[cfg(feature = "testing")]
    #[arg(long, hide = true, default_value_t = true, action = clap::ArgAction::Set)]
    pub handoff: bool,
    /// Advertise no `MULTI_DB` in gossip, as a build without numbered databases would.
    #[cfg(feature = "testing")]
    #[arg(long, hide = true)]
    pub test_without_multi_db: bool,
    /// Hints held for one unreachable peer, at most.
    #[arg(long, default_value_t = 262_144)]
    pub hint_max_entries: usize,
    /// Bytes of hints held for one unreachable peer, at most.
    #[arg(long, default_value_t = 67_108_864)]
    pub hint_max_bytes: u64,
    /// The share of the memory budget for the hints of every peer, in percent.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=100))]
    pub hint_memory_percent: u64,
    /// Time between probes of a peer that missed a batch, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    pub replication_retry_ms: u64,
    /// A TOML file with the reloadable settings. A flag on the command line wins over the file.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Seconds between checks of the `--config` file.
    #[arg(long, default_value_t = 10)]
    pub config_reload_secs: u64,
    /// The `KEYS` flags whose value comes from the command line. A reload never changes them.
    #[arg(skip)]
    pub cli_set: BTreeSet<&'static str>,
    /// The `KEYS` flags whose value comes from the `--config` file.
    #[arg(skip)]
    pub file_set: BTreeSet<&'static str>,
    /// The `version` of the last applied `--config` file.
    #[arg(skip)]
    pub file_version: Option<u32>,
    /// Security flags (spec §14).
    #[command(flatten)]
    pub security: crate::security::SecurityArgs,
    /// Telemetry flags (spec §15.4).
    #[command(flatten)]
    pub telemetry: crate::telemetry::TelemetryArgs,
    /// Profiling flags.
    #[command(flatten)]
    pub profiling: crate::profiling::ProfilingArgs,
}

impl Config {
    /// Parse from an argument list, without the `--config` file. The first item is the program
    /// name. Every way to build a `Config` comes here, so `cli_set` is always filled.
    pub fn parse_from<I, T>(args: I) -> Result<Config, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let mut command = Config::command();
        let matches = command.try_get_matches_from_mut(args)?;
        let mut config = Config::from_arg_matches(&matches).map_err(|e| e.format(&mut command))?;
        config.cli_set = KEYS
            .iter()
            .filter(|k| matches.value_source(k.flag) == Some(ValueSource::CommandLine))
            .map(|k| k.flag)
            .collect();
        Ok(config)
    }

    /// Parse the flags, apply the `--config` file, and validate. Like `Parser::parse`, an error
    /// in the flags prints the clap message and exits; other errors are returned.
    pub fn load_from<I, T>(args: I) -> Result<Config, String>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        let mut config = Config::parse_from(args).unwrap_or_else(|e| e.exit());
        if let Some(path) = &config.config {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("--config {}: {e}", path.display()))?;
            let file = crate::settings::parse(&text, &restart_only)?;
            config = config.with_file(&file)?;
        }
        config.validate()?;
        Ok(config)
    }

    /// A copy with each file value applied, except the flags in `cli_set`. A flag that is in
    /// neither gets its default, so a key removed from the file stops counting. A value goes
    /// through the clap parser of its flag, so it obeys the same types and ranges as on the
    /// command line.
    pub fn with_file(&self, file: &FileSettings) -> Result<Config, String> {
        let mut command = Config::command();
        let defaults = command
            .try_get_matches_from_mut(["discus"])
            .and_then(|m| Config::from_arg_matches(&m))
            .map_err(|e| clap_message(&e))?;
        let mut config = self.clone();
        config.file_set.clear();
        config.file_version = Some(file.version);
        for key in KEYS {
            if self.cli_set.contains(key.flag) {
                continue;
            }
            let Some(value) = file.values.get(key.flag) else {
                copy_flag(&mut config, &defaults, key.flag);
                continue;
            };
            let path = match key.section {
                Some(section) => format!("{section}.{}", key.key),
                None => key.key.to_string(),
            };
            let text = match (key.kind, value) {
                (Kind::Integer, toml::Value::Integer(i)) => i.to_string(),
                (Kind::Boolean, toml::Value::Boolean(b)) => b.to_string(),
                (Kind::String, toml::Value::String(s)) => s.clone(),
                (Kind::Integer, _) => return Err(format!("{path}: must be an integer")),
                (Kind::Boolean, _) => return Err(format!("{path}: must be a boolean")),
                (Kind::String, _) => return Err(format!("{path}: must be a string")),
            };
            let argument = format!("--{}={text}", key.flag.replace('_', "-"));
            let parsed = command
                .try_get_matches_from_mut(["discus", argument.as_str()])
                .and_then(|m| Config::from_arg_matches(&m))
                .map_err(|e| format!("{path}: {}", clap_message(&e)))?;
            copy_flag(&mut config, &parsed, key.flag);
            config.file_set.insert(key.flag);
        }
        Ok(config)
    }

    /// True when the topology commands answer.
    pub fn topology_enabled(&self) -> bool {
        match self.cluster_topology {
            TopologyMode::On => true,
            TopologyMode::Auto => self.redirect_listen.is_some(),
            TopologyMode::Off => false,
        }
    }

    /// The name of the lease of counter group `g`.
    pub fn counter_lease_name(&self, g: u16) -> String {
        format!("{}-{g}", self.counter_lease_prefix)
    }

    fn cert_flags(&self) -> [(&'static str, bool); 3] {
        [
            ("--cluster-ca", self.cluster_ca.is_some()),
            ("--cluster-cert", self.cluster_cert.is_some()),
            ("--cluster-key", self.cluster_key.is_some()),
        ]
    }

    /// True when the node runs the QUIC transport: it has peers or certificates.
    pub fn cluster_enabled(&self) -> bool {
        !self.peers.is_empty() || self.cert_flags().iter().all(|(_, set)| *set)
    }

    /// True when the node runs SWIM gossip: the transport runs in gossip mode.
    pub fn gossip_enabled(&self) -> bool {
        self.cluster_enabled() && self.membership == MembershipMode::Gossip
    }

    /// The SWIM settings from the flags.
    pub fn swim(&self) -> discus_membership::SwimConfig {
        discus_membership::SwimConfig {
            period_ms: self.gossip_interval_ms,
            probe_timeout_ms: self.gossip_probe_timeout_ms,
            indirect_probes: self.gossip_indirect_probes,
            phi_suspect: self.phi_suspect,
            phi_dead: self.phi_dead,
            data_path_weight: self.data_path_weight,
            missed_ping_weight: self.phi_suspect,
            suspicion_min_ms: self.suspicion_min_ms,
            suspicion_max_ms: self.suspicion_max_ms,
            bootstrap_deadline_ms: self.bootstrap_deadline_ms,
            lease_duration_ms: self.lease_duration_ms,
            lower_databases: self.lower_databases,
            ..discus_membership::SwimConfig::default()
        }
    }

    /// Check the flags that depend on each other. The message names the flags to fix.
    pub fn validate(&self) -> Result<(), String> {
        if self.primary_read_prefix.iter().any(String::is_empty) {
            return Err("--primary-read-prefix needs a non-empty value".into());
        }
        let certs = self.cert_flags();
        let missing_certs: Vec<&str> = certs.iter().filter(|(_, s)| !*s).map(|(f, _)| *f).collect();
        let set = certs.len() - missing_certs.len();
        let peer_needs = |missing: &[&str]| {
            if missing.is_empty() {
                return Ok(());
            }
            Err(format!(
                "--peer needs {}. Node-to-node traffic always uses mTLS",
                missing.join(", ")
            ))
        };
        if self.write_acks >= self.replication_factor.max(1) {
            return Err("--write-acks must be below --replication-factor".into());
        }
        if self.membership == MembershipMode::Static && self.databases > 1 {
            return Err("--databases above 1 needs --membership gossip".into());
        }
        if !(0..=19).contains(&self.data_nice) {
            return Err("--data-nice must be from 0 to 19".into());
        }
        if self.redirect_listen.is_some() && self.security.tls_mode == crate::security::TlsMode::Lb
        {
            return Err("--redirect-listen cannot be used with --tls-mode lb. \
                Clients reach the nodes only through the load balancer, so they cannot route"
                .into());
        }
        if self.gossip_enabled() {
            self.swim().validate()?;
            lease_timing(
                ("--lease-duration-ms", self.lease_duration_ms),
                ("--lease-renew-ms", self.lease_renew_ms),
                None,
            )?;
            lease_timing(
                (
                    "--counter-lease-duration-ms",
                    self.counter_lease_duration_ms,
                ),
                ("--counter-lease-renew-ms", self.counter_lease_renew_ms),
                Some(("--counter-lease-margin-ms", self.counter_lease_margin_ms)),
            )?;
            if self.lease_provider == LeaseKind::K8s && !cfg!(feature = "k8s") {
                return Err("--lease-provider k8s needs the k8s build feature. \
                    Use --lease-provider none outside Kubernetes"
                    .into());
            }
        }
        if !self.peers.is_empty() && self.membership == MembershipMode::Gossip {
            if self.peers.iter().any(|p| p.client_addr.is_some()) {
                return Err(
                    "a /<client-ip>:<client-port> suffix on --peer needs --membership \
                    static. Gossip members announce their own client address"
                        .into(),
                );
            }
            peer_needs(&missing_certs)?;
        } else if !self.peers.is_empty() {
            let mut missing: Vec<&str> = Vec::new();
            if self.node_id.is_none() {
                missing.push("--node-id");
            }
            if self.cluster_id.is_none() {
                missing.push("--cluster-id");
            }
            missing.extend(&missing_certs);
            peer_needs(&missing)?;
            let suffixed = self
                .peers
                .iter()
                .filter(|p| p.client_addr.is_some())
                .count();
            let consistent = if suffixed == 0 {
                self.client_advertise.is_none()
            } else {
                suffixed == self.peers.len() && self.client_advertise.is_some()
            };
            if !consistent {
                return Err("with --membership static, either every --peer has a \
                    /<client-ip>:<client-port> suffix and --client-advertise is set, or no --peer \
                    has a suffix and --client-advertise is unset. Every node must build the same \
                    member list"
                    .into());
            }
            let routes =
                self.redirect_listen.is_some() || self.cluster_topology == TopologyMode::On;
            if routes && suffixed == 0 {
                return Err(
                    "--redirect-listen and --cluster-topology on need client addresses \
                    with --membership static. Set --client-advertise and give every --peer a \
                    /<client-ip>:<client-port> suffix"
                        .into(),
                );
            }
            if self.weight != 1.0 {
                return Err(
                    "--weight must be 1 with --peer, because every static member has weight 1"
                        .into(),
                );
            }
            for (i, p) in self.peers.iter().enumerate() {
                let Some(id) = p.id else {
                    return Err(format!(
                        "--peer {} needs a node ID as <node-id>@<address> with --membership static",
                        p.addr
                    ));
                };
                if Some(id) == self.node_id {
                    return Err(format!("--peer {id} is this node's own ID"));
                }
                if self.peers[..i].iter().any(|q| q.id == Some(id)) {
                    return Err(format!("--peer {id} is listed twice"));
                }
            }
        } else if set != 0 && !missing_certs.is_empty() {
            return Err(format!(
                "the cluster certificate flags need {}",
                missing_certs.join(", ")
            ));
        }
        Ok(())
    }

    /// Check the flags, then pick a random node ID when none is set. `main` calls it before
    /// telemetry starts, so the telemetry resource and the node share one ID.
    pub fn resolve_identity(&mut self) -> Result<NodeId, String> {
        self.validate()?;
        Ok(*self.node_id.get_or_insert_with(NodeId::random))
    }

    /// The RESP parser limits of a client connection and of a forwarded command. The bulk limit
    /// is looser than the value limit so a moderately oversize value gets a clean `value too
    /// large` error. A hugely oversize one still closes the connection.
    pub fn parser_limits(&self) -> discus_resp::Limits {
        discus_resp::Limits {
            max_bulk_bytes: self
                .max_value_bytes
                .max(self.max_key_bytes)
                .saturating_add(1 << 20),
            ..discus_resp::Limits::default()
        }
    }
}

/// True for the long name of a flag that the settings file cannot set.
pub(crate) fn restart_only(name: &str) -> bool {
    Config::command()
        .get_arguments()
        .any(|a| a.get_long() == Some(name) && !KEYS.iter().any(|k| k.flag == a.get_id()))
}

/// The first line of a clap error, without the `error: ` prefix and the help hint.
fn clap_message(error: &clap::Error) -> String {
    let text = error.render().to_string();
    let line = text.lines().next().unwrap_or_default();
    line.strip_prefix("error: ").unwrap_or(line).to_string()
}

fn copy_flag(to: &mut Config, from: &Config, flag: &str) {
    match flag {
        "forward_read_timeout_ms" => to.forward_read_timeout_ms = from.forward_read_timeout_ms,
        "forward_write_timeout_ms" => to.forward_write_timeout_ms = from.forward_write_timeout_ms,
        "hold_budget_ms" => to.hold_budget_ms = from.hold_budget_ms,
        "replication_timeout_ms" => to.replication_timeout_ms = from.replication_timeout_ms,
        "write_acks" => to.write_acks = from.write_acks,
        "write_ack_timeout" => to.write_ack_timeout = from.write_ack_timeout,
        "read_from_replicas" => to.read_from_replicas = from.read_from_replicas,
        "handoff_rate_bytes" => to.handoff_rate_bytes = from.handoff_rate_bytes,
        "auth_max_failures_per_connection" => {
            to.security.auth_max_failures_per_connection =
                from.security.auth_max_failures_per_connection
        }
        "auth_max_failures_per_source" => {
            to.security.auth_max_failures_per_source = from.security.auth_max_failures_per_source
        }
        "auth_failure_window_secs" => {
            to.security.auth_failure_window_secs = from.security.auth_failure_window_secs
        }
        "auth_timeout_secs" => to.security.auth_timeout_secs = from.security.auth_timeout_secs,
        "max_clients" => to.max_clients = from.max_clients,
        "tls_reload_secs" => to.tls_reload_secs = from.tls_reload_secs,
        "databases" => to.databases = from.databases,
        _ => unreachable!("KEYS names {flag}, which copy_flag does not copy"),
    }
}

fn parse_peer(s: &str) -> Result<Peer, String> {
    let (id, addr) = match s.split_once('@') {
        Some((id, addr)) => (Some(id), addr),
        None => (None, s),
    };
    let id = id
        .map(|id| id.parse::<NodeId>())
        .transpose()
        .map_err(|_| "a peer node ID is 32 hex digits".to_string())?;
    let bad = || {
        "a peer is <ip>:<port>, <node-id>@<ip>:<port>, or <node-id>@<ip>:<port>/<client-ip>:<client-port>"
            .to_string()
    };
    let (addr, client_addr) = match addr.split_once('/') {
        Some((addr, client)) => (addr, Some(client.parse::<SocketAddr>().map_err(|_| bad())?)),
        None => (addr, None),
    };
    let addr = addr.parse::<SocketAddr>().map_err(|_| bad())?;
    Ok(Peer {
        id,
        addr,
        client_addr,
    })
}

/// The host name for `ip` from a `--client-hostname` template: `{ip}` becomes the IP with `.`
/// and `:` replaced by `-`.
pub fn client_host(template: &str, ip: IpAddr) -> String {
    template.replace("{ip}", &ip.to_string().replace(['.', ':'], "-"))
}

/// The client address that a node advertises when `--client-advertise` is not set: the cluster
/// IP with the port of the bound redirect listener, else of the bound `--listen`.
pub fn default_client_addr(
    cluster_ip: IpAddr,
    redirect: Option<SocketAddr>,
    listen: SocketAddr,
) -> SocketAddr {
    SocketAddr::new(cluster_ip, redirect.unwrap_or(listen).port())
}

fn parse_rf(s: &str) -> Result<usize, String> {
    match s.parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err("the replication factor is a whole number of at least 1".into()),
    }
}

fn default_max_memory() -> u64 {
    let limit = sysinfo::System::new()
        .ok()
        .and_then(|system| system.cgroup_limits())
        .map(|limits| limits.total_memory);
    budget_for_limit(limit)
}

/// The rest of the limit is for what the budget does not count: the binary, stacks, connection
/// buffers, and allocator overhead. Under a write burst with eviction, resident memory measured
/// 1.3 to 1.6 times the live heap, so 75% was not enough. Past the limit, the kernel kills the
/// process.
fn budget_for_limit(limit: Option<u64>) -> u64 {
    limit.map_or(1 << 30, |bytes| (u128::from(bytes) * 3 / 5) as u64)
}

fn parse_weight(s: &str) -> Result<f64, String> {
    s.parse::<f64>()
        .ok()
        .and_then(discus_placement::Weight::new)
        .map(|w| w.get())
        .ok_or_else(|| "the weight is a finite number greater than zero".into())
}

/// The `Lease` object stores its duration in whole seconds, and a contender waits that long on
/// its own clock. A holder must renew, and stop serving at its margin, before the duration ends.
fn lease_timing(
    duration: (&str, u64),
    renew: (&str, u64),
    margin: Option<(&str, u64)>,
) -> Result<(), String> {
    let (flag, ms) = duration;
    if ms == 0 || ms % 1000 != 0 {
        return Err(format!(
            "{flag} must be a whole number of seconds above 0, because the Kubernetes lease \
            stores whole seconds"
        ));
    }
    let after = margin.map_or(0, |(_, m)| m);
    if ms <= renew.1.saturating_add(after) {
        let what = match margin {
            Some((m, _)) => format!("{} plus {m}", renew.0),
            None => renew.0.to_string(),
        };
        return Err(format!("{flag} must be greater than {what}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_budget_is_sixty_percent_of_the_limit() {
        assert_eq!(budget_for_limit(Some(5 << 30)), 3 << 30);
        assert_eq!(budget_for_limit(Some(512 << 20)), 322_122_547);
    }

    #[test]
    fn the_budget_is_one_gibibyte_without_a_limit() {
        assert_eq!(budget_for_limit(None), 1 << 30);
    }

    #[test]
    fn an_explicit_max_memory_wins() {
        let config = Config::parse_from(["discus", "--max-memory", "4096"]).unwrap();
        assert_eq!(config.max_memory, 4096);
    }

    #[test]
    fn counter_lease_name_defaults_to_the_documented_name() {
        let config = Config::parse_from(["discus"]).unwrap();
        assert_eq!(config.counter_lease_name(3), "discus-counter-3");
    }

    #[test]
    fn counter_lease_name_uses_the_prefix() {
        let config =
            Config::parse_from(["discus", "--counter-lease-prefix", "blue-counter"]).unwrap();
        assert_eq!(config.counter_lease_name(0), "blue-counter-0");
    }

    #[test]
    fn data_nice_defaults_to_5() {
        assert_eq!(Config::parse_from(["discus"]).unwrap().data_nice, 5);
    }

    #[test]
    fn data_nice_above_19_is_rejected() {
        let config = Config::parse_from(["discus", "--data-nice", "20"]).unwrap();
        assert!(config.validate().unwrap_err().contains("--data-nice"));
    }

    #[test]
    fn data_nice_zero_and_19_are_accepted() {
        for v in ["0", "19"] {
            Config::parse_from(["discus", "--data-nice", v])
                .unwrap()
                .validate()
                .unwrap();
        }
    }

    #[test]
    fn forward_timeouts_default_to_500_ms_and_2_s() {
        let config = Config::parse_from(["discus"]).unwrap();
        assert_eq!(config.forward_read_timeout_ms, 500);
        assert_eq!(config.forward_write_timeout_ms, 2000);
    }

    fn gossip_args(extra: &[&str]) -> Vec<String> {
        let mut argv: Vec<String> = [
            "discus",
            "--peer",
            "10.0.0.1:7379",
            "--cluster-ca",
            "ca.pem",
            "--cluster-cert",
            "cert.pem",
            "--cluster-key",
            "key.pem",
            "--lease-provider",
            "none",
        ]
        .map(String::from)
        .to_vec();
        argv.extend(extra.iter().map(|s| s.to_string()));
        argv
    }

    #[test]
    fn lease_durations_must_be_whole_seconds_above_renew_and_margin() {
        let check = |extra: &[&str]| Config::parse_from(gossip_args(extra)).unwrap().validate();
        check(&[]).unwrap();
        let refused = [
            (&["--lease-duration-ms", "15500"][..], "--lease-duration-ms"),
            (&["--lease-duration-ms", "0"][..], "--lease-duration-ms"),
            (
                &["--lease-duration-ms", "5000", "--lease-renew-ms", "5000"][..],
                "--lease-renew-ms",
            ),
            (
                &["--counter-lease-duration-ms", "1900"][..],
                "--counter-lease-duration-ms",
            ),
            (
                &[
                    "--counter-lease-duration-ms",
                    "2000",
                    "--counter-lease-renew-ms",
                    "1000",
                    "--counter-lease-margin-ms",
                    "1000",
                ][..],
                "--counter-lease-margin-ms",
            ),
        ];
        for (extra, flag) in refused {
            let err = check(extra).unwrap_err();
            assert!(err.contains(flag), "{extra:?}: {err}");
        }
        check(&[
            "--counter-lease-duration-ms",
            "2000",
            "--counter-lease-renew-ms",
            "300",
            "--counter-lease-margin-ms",
            "500",
        ])
        .unwrap();
    }

    #[test]
    fn lease_flags_are_not_checked_without_gossip() {
        Config::parse_from(["discus", "--counter-lease-renew-ms", "600000"])
            .unwrap()
            .validate()
            .unwrap();
    }

    #[test]
    fn redirect_listen_with_lb_tls_is_refused() {
        let config = Config::parse_from([
            "discus",
            "--redirect-listen",
            "0.0.0.0:6380",
            "--tls-mode",
            "lb",
        ])
        .unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.contains("--redirect-listen") && err.contains("--tls-mode lb"));
    }

    #[test]
    fn peer_takes_a_client_address() {
        let id = NodeId::random();
        let peer = parse_peer(&format!("{id}@10.0.0.1:7379/10.0.0.1:6380")).unwrap();
        assert_eq!(peer.id, Some(id));
        assert_eq!(peer.addr, "10.0.0.1:7379".parse().unwrap());
        assert_eq!(peer.client_addr, Some("10.0.0.1:6380".parse().unwrap()));
        assert_eq!(parse_peer("10.0.0.1:7379").unwrap().client_addr, None);
        assert!(parse_peer("10.0.0.1:7379/nope").is_err());
    }

    #[test]
    fn client_host_dashes_the_ip() {
        let ip = "10.1.2.3".parse().unwrap();
        assert_eq!(client_host("{ip}.peers", ip), "10-1-2-3.peers");
        let v6 = "fd00::1".parse().unwrap();
        assert_eq!(client_host("{ip}.peers", v6), "fd00--1.peers");
    }

    #[test]
    fn topology_is_on_for_auto_with_a_redirect_listener() {
        let off = Config::parse_from(["discus"]).unwrap();
        assert!(!off.topology_enabled());
        let auto = Config::parse_from(["discus", "--redirect-listen", "0.0.0.0:6380"]).unwrap();
        assert!(auto.topology_enabled());
        let on = Config::parse_from(["discus", "--cluster-topology", "on"]).unwrap();
        assert!(on.topology_enabled());
        let forced = Config::parse_from([
            "discus",
            "--redirect-listen",
            "0.0.0.0:6380",
            "--cluster-topology",
            "off",
        ])
        .unwrap();
        assert!(!forced.topology_enabled());
    }

    #[test]
    fn default_client_addr_uses_the_cluster_ip_and_bound_port() {
        let ip = "10.0.0.5".parse().unwrap();
        let listen = "0.0.0.0:6379".parse().unwrap();
        let redirect = Some("0.0.0.0:41000".parse().unwrap());
        assert_eq!(
            default_client_addr(ip, redirect, listen),
            "10.0.0.5:41000".parse().unwrap()
        );
        assert_eq!(
            default_client_addr(ip, None, listen),
            "10.0.0.5:6379".parse().unwrap()
        );
    }

    fn static_args(extra: &[&str]) -> Vec<String> {
        let mut argv: Vec<String> = [
            "discus",
            "--membership",
            "static",
            "--cluster-ca",
            "ca",
            "--cluster-cert",
            "cert",
            "--cluster-key",
            "key",
            "--node-id",
            &NodeId::random().to_string(),
            "--cluster-id",
            &ClusterId::mint().to_string(),
        ]
        .map(String::from)
        .to_vec();
        argv.extend(extra.iter().map(|s| s.to_string()));
        argv
    }

    #[test]
    fn static_client_addresses_are_all_set_or_all_unset() {
        let (a, b) = (NodeId::random(), NodeId::random());
        let plain = [format!("{a}@10.0.0.1:7379"), format!("{b}@10.0.0.2:7379")];
        let suffixed = [
            format!("{a}@10.0.0.1:7379/10.0.0.1:6380"),
            format!("{b}@10.0.0.2:7379/10.0.0.2:6380"),
        ];
        let check = |peers: &[String], advertise: bool| {
            let mut extra: Vec<&str> = Vec::new();
            for p in peers {
                extra.extend(["--peer", p]);
            }
            if advertise {
                extra.extend(["--client-advertise", "10.0.0.3:6380"]);
            }
            Config::parse_from(static_args(&extra)).unwrap().validate()
        };
        check(&plain, false).unwrap();
        check(&suffixed, true).unwrap();
        let mixed = [plain[0].clone(), suffixed[1].clone()];
        for bad in [
            check(&mixed, true),
            check(&mixed, false),
            check(&suffixed, false),
            check(&plain, true),
        ] {
            let err = bad.unwrap_err();
            assert!(err.contains("--peer") && err.contains("--client-advertise"));
        }
    }

    #[test]
    fn a_gossip_peer_takes_no_client_address() {
        let a = NodeId::random();
        let peer = format!("{a}@10.0.0.1:7379/10.0.0.1:6380");
        let argv = [
            "discus",
            "--cluster-ca",
            "ca",
            "--cluster-cert",
            "cert",
            "--cluster-key",
            "key",
            "--peer",
            &peer,
        ];
        let err = Config::parse_from(argv).unwrap().validate().unwrap_err();
        assert!(err.contains("--membership static"), "{err}");
        let plain = argv.map(|s| s.split_once('/').map_or(s, |(p, _)| p));
        Config::parse_from(plain).unwrap().validate().unwrap();
    }

    #[test]
    fn static_routing_needs_client_addresses() {
        let (a, b) = (NodeId::random(), NodeId::random());
        let (pa, pb) = (format!("{a}@10.0.0.1:7379"), format!("{b}@10.0.0.2:7379"));
        let peers = ["--peer", pa.as_str(), "--peer", pb.as_str()];
        let check = |extra: &[&str]| {
            let mut argv = peers.to_vec();
            argv.extend(extra);
            Config::parse_from(static_args(&argv)).unwrap().validate()
        };
        check(&[]).unwrap();
        check(&["--cluster-topology", "off"]).unwrap();
        for bad in [
            check(&["--redirect-listen", "0.0.0.0:6380"]),
            check(&["--cluster-topology", "on"]),
        ] {
            let err = bad.unwrap_err();
            assert!(err.contains("--client-advertise"), "{err}");
        }
    }

    #[test]
    fn static_membership_refuses_more_databases() {
        let (a, b) = (NodeId::random(), NodeId::random());
        let (pa, pb) = (format!("{a}@10.0.0.1:7379"), format!("{b}@10.0.0.2:7379"));
        let peers = ["--peer", pa.as_str(), "--peer", pb.as_str()];
        let check = |databases: &str| {
            let mut argv = peers.to_vec();
            argv.extend(["--databases", databases]);
            Config::parse_from(static_args(&argv)).unwrap().validate()
        };
        check("1").unwrap();
        assert_eq!(
            check("2").unwrap_err(),
            "--databases above 1 needs --membership gossip"
        );
        Config::parse_from(["discus", "--databases", "2"])
            .unwrap()
            .validate()
            .unwrap();
        for bad in ["0", "65537"] {
            assert!(
                Config::parse_from(["discus", "--databases", bad]).is_err(),
                "{bad}"
            );
        }
        assert_eq!(Config::parse_from(["discus"]).unwrap().databases, 1);
    }

    fn settings_file(text: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut file, text.as_bytes()).unwrap();
        file
    }

    fn load_with_file(text: &str, extra: &[&str]) -> Result<Config, String> {
        let file = settings_file(text);
        let path = file.path().to_str().unwrap().to_string();
        let mut argv = vec!["discus", "--config", path.as_str()];
        argv.extend(extra);
        Config::load_from(argv)
    }

    #[test]
    fn a_file_sets_a_reloadable_value() {
        let config = load_with_file("version = 1\n[budget]\nhold-ms = 1500", &[]).unwrap();
        assert_eq!(config.hold_budget_ms, 1500);
        assert!(config.cli_set.is_empty());
        assert_eq!(config.file_version, Some(1));
    }

    #[test]
    fn a_flag_wins_over_the_file() {
        let config = load_with_file(
            "version = 1\n[budget]\nhold-ms = 1500",
            &["--hold-budget-ms", "2000"],
        )
        .unwrap();
        assert_eq!(config.hold_budget_ms, 2000);
        assert!(config.cli_set.contains("hold_budget_ms"));
    }

    #[test]
    fn the_default_stays_without_flag_or_key() {
        let config = load_with_file("version = 1", &[]).unwrap();
        assert_eq!(config.forward_read_timeout_ms, 500);
    }

    #[test]
    fn a_bad_file_stops_the_start() {
        let error = load_with_file("version = 1\n[budget]\nhold-ms = \"x\"", &[]).unwrap_err();
        assert_eq!(error, "budget.hold-ms: must be an integer");
    }

    #[test]
    fn a_number_in_a_string_or_a_float_is_refused() {
        for value in ["\"1500\"", "1500.0"] {
            let text = format!("version = 1\n[budget]\nhold-ms = {value}");
            let error = load_with_file(&text, &[]).unwrap_err();
            assert_eq!(error, "budget.hold-ms: must be an integer", "{value}");
        }
    }

    #[test]
    fn a_boolean_key_takes_a_toml_boolean_only() {
        for value in ["\"false\"", "0"] {
            let text = format!("version = 1\n[reads]\nfrom-replicas = {value}");
            let error = load_with_file(&text, &[]).unwrap_err();
            assert_eq!(error, "reads.from-replicas: must be a boolean", "{value}");
        }
    }

    #[test]
    fn the_kind_of_every_key_matches_its_flag() {
        let command = <Config as clap::CommandFactory>::command();
        for key in crate::settings::KEYS {
            let arg = command
                .get_arguments()
                .find(|a| a.get_id() == key.flag)
                .unwrap();
            let default = arg.get_default_values()[0].to_str().unwrap();
            let expected = if default.parse::<bool>().is_ok() {
                Kind::Boolean
            } else if default.parse::<i64>().is_ok() {
                Kind::Integer
            } else {
                Kind::String
            };
            assert_eq!(expected, key.kind, "--{}", key.flag);
        }
    }

    #[test]
    fn write_acks_must_be_below_the_replication_factor() {
        let c = Config::parse_from(["discus", "--replication-factor", "3", "--write-acks", "3"])
            .unwrap();
        assert_eq!(
            c.validate().unwrap_err(),
            "--write-acks must be below --replication-factor"
        );
        let c = Config::parse_from(["discus", "--replication-factor", "3", "--write-acks", "2"])
            .unwrap();
        assert!(c.validate().is_ok());
    }

    #[test]
    fn the_ack_timeout_mode_comes_from_the_file() {
        let c = load_with_file(
            "version = 1\n[replication]\nwrite-ack-timeout = \"closed\"",
            &[],
        )
        .unwrap();
        assert_eq!(c.write_ack_timeout, AckTimeout::Closed);
        let e =
            load_with_file("version = 1\n[replication]\nwrite-ack-timeout = 1", &[]).unwrap_err();
        assert!(e.ends_with("must be a string"), "{e}");
    }

    #[test]
    fn a_restart_only_flag_name_is_refused() {
        let error = load_with_file("version = 1\nmax-memory = 1", &[]).unwrap_err();
        assert_eq!(error, "max-memory needs a restart: pass it as --max-memory");
    }

    #[test]
    fn a_reloadable_flag_name_points_to_its_section() {
        let error = load_with_file("version = 1\nhold-budget-ms = 1", &[]).unwrap_err();
        assert!(error.contains("unknown"), "{error}");
        assert!(error.contains("[budget] hold-ms"), "{error}");
    }

    #[test]
    fn without_config_nothing_changes() {
        let loaded = Config::load_from(["discus"]).unwrap();
        let parsed = Config::parse_from(["discus"]).unwrap();
        assert_eq!(format!("{loaded:?}"), format!("{parsed:?}"));
    }

    #[test]
    fn every_key_is_a_flag_with_the_same_long_name() {
        let command = <Config as clap::CommandFactory>::command();
        for key in crate::settings::KEYS {
            let arg = command
                .get_arguments()
                .find(|a| a.get_id() == key.flag)
                .unwrap_or_else(|| panic!("no flag {}", key.flag));
            assert_eq!(arg.get_long(), Some(key.flag.replace('_', "-").as_str()));
        }
    }

    #[test]
    fn every_key_reaches_its_flag() {
        let text = "version = 1\ndatabases = 20\n\
            [budget]\nforward-read-ms = 11\nforward-write-ms = 12\nhold-ms = 13\n\
            replication-ms = 14\n\
            [replication]\nwrite-acks = 1\nwrite-ack-timeout = \"closed\"\n\
            [reads]\nfrom-replicas = false\n\
            [handoff]\nrate-bytes = 15\n\
            [auth]\nmax-failures-per-connection = 16\nmax-failures-per-source = 17\n\
            failure-window-secs = 18\ntimeout-secs = 21\n\
            [clients]\nmax = 22\n\
            [tls]\nreload-secs = 19\n";
        let config = load_with_file(text, &[]).unwrap();
        assert_eq!(config.forward_read_timeout_ms, 11);
        assert_eq!(config.forward_write_timeout_ms, 12);
        assert_eq!(config.hold_budget_ms, 13);
        assert_eq!(config.replication_timeout_ms, 14);
        assert_eq!(config.write_acks, 1);
        assert_eq!(config.write_ack_timeout, AckTimeout::Closed);
        assert!(!config.read_from_replicas);
        assert_eq!(config.handoff_rate_bytes, 15);
        assert_eq!(config.security.auth_max_failures_per_connection, 16);
        assert_eq!(config.security.auth_max_failures_per_source, 17);
        assert_eq!(config.security.auth_failure_window_secs, 18);
        assert_eq!(config.security.auth_timeout_secs, 21);
        assert_eq!(config.max_clients, 22);
        assert_eq!(config.tls_reload_secs, 19);
        assert_eq!(config.databases, 20);
        assert_eq!(config.file_set.len(), crate::settings::KEYS.len());
    }

    #[test]
    fn a_key_removed_from_the_file_returns_to_its_default() {
        let config = load_with_file("version = 1\n[budget]\nhold-ms = 1500", &[]).unwrap();
        let empty = crate::settings::parse("version = 1", &|_| false).unwrap();
        let reloaded = config.with_file(&empty).unwrap();
        assert_eq!(reloaded.hold_budget_ms, 3_000);
        assert!(reloaded.file_set.is_empty());
    }

    #[test]
    fn a_reload_keeps_the_command_line_value() {
        let config = load_with_file("version = 1", &["--hold-budget-ms", "2000"]).unwrap();
        let file =
            crate::settings::parse("version = 1\n[budget]\nhold-ms = 1500", &|_| false).unwrap();
        assert_eq!(config.with_file(&file).unwrap().hold_budget_ms, 2000);
    }

    #[test]
    fn parse_from_records_the_command_line_flags() {
        let file = settings_file("version = 1\n[budget]\nhold-ms = 1500");
        let path = file.path().to_str().unwrap();
        let config =
            Config::parse_from(["discus", "--config", path, "--hold-budget-ms", "2000"]).unwrap();
        assert_eq!(config.cli_set, BTreeSet::from(["hold_budget_ms"]));
        let parsed = crate::settings::parse(&std::fs::read_to_string(path).unwrap(), &|_| false);
        assert_eq!(
            config.with_file(&parsed.unwrap()).unwrap().hold_budget_ms,
            2000
        );
    }

    #[test]
    fn a_missing_file_names_the_path() {
        let error =
            Config::load_from(["discus", "--config", "/nonexistent/discus.toml"]).unwrap_err();
        assert!(error.contains("/nonexistent/discus.toml"), "{error}");
    }
}
