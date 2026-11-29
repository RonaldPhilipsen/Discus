//! Connection-level commands.

use std::fmt::Write;

use bytes::Bytes;
use discus_placement::{slot, Epoch};
use discus_resp::{Command, Protocol, Value};
use discus_telemetry::attrs::TopologyCommand;

use super::category::Categories;
use super::error::CommandError;
use super::table::{check, lookup, names, specs, Access, CommandSpec, Subcommand};
use super::util::{error_text, glob_match, parse_i64, upper};
use crate::build;
use crate::cluster::route::{key_args, Route};
use crate::cluster::topology;
use crate::node::{ConnState, Node};

/// The Redis version that Discus reports. Clients gate features on it.
pub const REDIS_VERSION: &str = "7.2.0";

pub const COMMANDS: &[CommandSpec] = &[
    CommandSpec::connection("PING", -1, ping).with_fast(),
    CommandSpec::connection("ECHO", 2, echo).with_fast(),
    CommandSpec::connection("QUIT", -1, quit)
        .with_access(Access::Public)
        .with_fast(),
    CommandSpec::connection("AUTH", -2, auth)
        .with_access(Access::Public)
        .with_fast(),
    CommandSpec::connection("HELLO", -1, hello)
        .with_access(Access::Public)
        .with_fast(),
    CommandSpec::connection("SELECT", 2, select).with_fast(),
    CommandSpec::connection("COMMAND", -1, command),
    CommandSpec::connection("CLIENT", -2, client),
    CommandSpec::connection("ACL", -2, acl).with_subcommands(ACL_SUBCOMMANDS),
    CommandSpec::connection("INFO", -1, info)
        .with_access(Access::Read)
        .with_categories(Categories::DANGEROUS),
    CommandSpec::connection("CONFIG", -2, config)
        .with_access(Access::Read)
        .with_categories(Categories::ADMIN.union(Categories::DANGEROUS)),
    CommandSpec::connection("CLUSTER", -1, cluster),
    CommandSpec::connection("READONLY", 1, readonly).with_fast(),
    CommandSpec::connection("READWRITE", 1, readwrite).with_fast(),
    CommandSpec::connection("ASKING", 1, asking).with_fast(),
    CommandSpec::connection("WAIT", 3, entry_only)
        .with_route(Route::Wait)
        .with_categories(WAITS),
    CommandSpec::connection("WAITAOF", 4, entry_only)
        .with_route(Route::Wait)
        .with_categories(WAITS),
];

/// The categories of `WAIT` and `WAITAOF` in Valkey, without the `@slow` that the registry adds.
const WAITS: Categories = Categories::CONNECTION.union(Categories::BLOCKING);

/// The categories of Valkey for the subcommands that show or change the users.
const ACL_ADMIN: Categories = Categories::ADMIN
    .union(Categories::SLOW)
    .union(Categories::DANGEROUS);

/// `ACL` is in `@connection` in Discus, and so are the two subcommands that show no user data.
const ACL_OPEN: Categories = Categories::CONNECTION.union(Categories::SLOW);

const ACL_SUBCOMMANDS: &[Subcommand] = &[
    Subcommand::new("CAT", ACL_OPEN, Access::Connection),
    Subcommand::new("WHOAMI", ACL_OPEN, Access::Connection),
    Subcommand::new("GENPASS", Categories::SLOW, Access::Connection),
    Subcommand::new("LIST", ACL_ADMIN, Access::Admin),
    Subcommand::new("USERS", ACL_ADMIN, Access::Admin),
    Subcommand::new("GETUSER", ACL_ADMIN, Access::Admin),
    Subcommand::new("SETUSER", ACL_ADMIN, Access::Admin),
    Subcommand::new("DELUSER", ACL_ADMIN, Access::Admin),
    Subcommand::new("LOAD", ACL_ADMIN, Access::Admin),
    Subcommand::new("SAVE", ACL_ADMIN, Access::Admin),
    Subcommand::new("LOG", ACL_ADMIN, Access::Admin),
    Subcommand::new("DRYRUN", ACL_ADMIN, Access::Admin),
];

type Reply = Result<Value, CommandError>;

/// The handler of a command that [`crate::cluster::run`] answers on the entry node before any
/// handler runs. Only a forward could reach it, and no node forwards these commands.
fn entry_only(_: &Node, _: &mut ConnState, cmd: &Command) -> Reply {
    Err(CommandError::Custom(format!(
        "ERR {} runs on the entry node only",
        String::from_utf8_lossy(&cmd[0])
    )))
}

fn ping(_: &Node, _: &mut ConnState, cmd: &Command) -> Result<Value, CommandError> {
    match cmd.len() {
        1 => Ok(Value::simple("PONG")),
        2 => Ok(Value::Bulk(cmd[1].clone())),
        _ => Err(CommandError::WrongArity("PING".into())),
    }
}

fn readonly(_: &Node, conn: &mut ConnState, _: &Command) -> Reply {
    conn.readonly = true;
    Ok(Value::ok())
}

fn readwrite(_: &Node, conn: &mut ConnState, _: &Command) -> Reply {
    conn.readonly = false;
    Ok(Value::ok())
}

/// Discus never sends `-ASK`, so `ASKING` has no effect.
fn asking(_: &Node, _: &mut ConnState, _: &Command) -> Reply {
    Ok(Value::ok())
}

fn echo(_: &Node, _: &mut ConnState, cmd: &Command) -> Result<Value, CommandError> {
    Ok(Value::Bulk(cmd[1].clone()))
}

fn quit(_: &Node, conn: &mut ConnState, _: &Command) -> Result<Value, CommandError> {
    conn.closing = true;
    Ok(Value::ok())
}

fn auth(node: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    if cmd.len() > 3 {
        return Err(CommandError::Syntax);
    }
    // A name that the ACL file has selects that user, and the token is its password. Any other
    // name is only an identity hint, and the token is the credential.
    let user = (cmd.len() == 3).then(|| &cmd[1][..]);
    node.security
        .authenticate(conn, user, &cmd[cmd.len() - 1])?;
    Ok(Value::ok())
}

fn hello(node: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    let mut protocol = conn.protocol;
    let mut i = 1;
    if cmd.len() > 1 {
        protocol = match parse_i64(&cmd[1]) {
            Ok(2) => Protocol::Resp2,
            Ok(3) => Protocol::Resp3,
            _ => {
                return Err(CommandError::Custom(
                    "NOPROTO unsupported protocol version".into(),
                ))
            }
        };
        i = 2;
    }
    let mut name = None;
    while i < cmd.len() {
        match upper(&cmd[i]).as_str() {
            "AUTH" if i + 2 < cmd.len() => {
                node.security
                    .authenticate(conn, Some(&cmd[i + 1]), &cmd[i + 2])?;
                i += 3;
            }
            "SETNAME" if i + 1 < cmd.len() => {
                name = Some(cmd[i + 1].clone());
                i += 2;
            }
            _ => return Err(CommandError::Syntax),
        }
    }
    if !node.security.is_authenticated(&conn.auth) {
        return Err(CommandError::NoAuth);
    }
    conn.protocol = protocol;
    if name.is_some() {
        conn.name = name;
    }
    let bulk = |s: &str| Value::Bulk(Bytes::copy_from_slice(s.as_bytes()));
    Ok(Value::Map(vec![
        (bulk("server"), bulk("redis")),
        (bulk("version"), bulk(REDIS_VERSION)),
        (
            bulk("proto"),
            Value::Integer(if protocol == Protocol::Resp3 { 3 } else { 2 }),
        ),
        (bulk("id"), Value::Integer(conn.id as i64)),
        (bulk("mode"), bulk("standalone")),
        (bulk("role"), bulk("master")),
        (bulk("modules"), Value::Array(vec![])),
    ]))
}

fn select(node: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    conn.db = node.databases.check_select(parse_i64(&cmd[1])?)?;
    Ok(Value::ok())
}

fn command(_: &Node, _: &mut ConnState, cmd: &Command) -> Reply {
    match cmd.get(1).map(upper).as_deref() {
        None => Ok(Value::Array(
            names()
                .into_iter()
                .filter_map(|n| lookup(n.as_bytes()))
                .map(command_entry)
                .collect(),
        )),
        Some("COUNT") => Ok(Value::Integer(names().len() as i64)),
        Some("DOCS") => Ok(Value::Array(vec![])),
        Some("INFO") => Ok(Value::Array(
            cmd[2..]
                .iter()
                .map(|name| lookup(name).map_or(Value::Null, command_entry))
                .collect(),
        )),
        Some("GETKEYS") if cmd.len() >= 3 => getkeys(&cmd[2..]),
        Some(_) => Err(CommandError::Syntax),
    }
}

/// One `COMMAND` entry in the Redis 7 shape. The flag is `write` for a command that changes data,
/// `blocking` for a command in `@blocking`, and `readonly` for any other. The ACL categories carry
/// an `@` each. The tips, key specifications, and subcommands are empty.
fn command_entry(spec: &CommandSpec) -> Value {
    let flag = if spec.access == Access::Write {
        "write"
    } else if spec.categories.intersects(Categories::BLOCKING) {
        "blocking"
    } else {
        "readonly"
    };
    let mut flags = vec![Value::simple(flag)];
    if spec.fast {
        flags.push(Value::simple("fast"));
    }
    let (first, last, step) = spec.route.key_spec();
    Value::Array(vec![
        Value::bulk(spec.name.to_lowercase().into_bytes()),
        Value::Integer(i64::from(spec.arity)),
        Value::Array(flags),
        Value::Integer(first),
        Value::Integer(last),
        Value::Integer(step),
        Value::Array(
            spec.categories
                .names()
                .map(|name| Value::simple(&format!("@{name}")))
                .collect(),
        ),
        Value::Array(vec![]),
        Value::Array(vec![]),
        Value::Array(vec![]),
    ])
}

fn getkeys(args: &[Bytes]) -> Reply {
    let inner: Command = args.to_vec();
    let Ok(spec) = check(lookup(&inner[0]), &inner) else {
        return Err(CommandError::Custom(
            "ERR Invalid command specified or wrong number of arguments".into(),
        ));
    };
    match key_args(spec.route, &inner) {
        Some(keys) => Ok(Value::Array(keys.cloned().map(Value::Bulk).collect())),
        None => Err(CommandError::Custom(
            "ERR The command has no key arguments".into(),
        )),
    }
}

fn client(_: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    match upper(&cmd[1]).as_str() {
        "SETNAME" if cmd.len() == 3 => {
            conn.name = (!cmd[2].is_empty()).then(|| cmd[2].clone());
            Ok(Value::ok())
        }
        "GETNAME" if cmd.len() == 2 => Ok(conn.name.clone().map_or(Value::Null, Value::Bulk)),
        "ID" if cmd.len() == 2 => Ok(Value::Integer(conn.id as i64)),
        "SETINFO" if cmd.len() == 4 => Ok(Value::ok()),
        _ => Err(CommandError::Custom(format!(
            "ERR unknown subcommand or wrong number of arguments for 'CLIENT {}'",
            error_text(upper(&cmd[1]).as_bytes())
        ))),
    }
}

const ACL_READ_ONLY: &str = "ERR Discus reads its users from the file of --acl-file. \
                             Change the file, and the node loads it again.";

const ACL_NO_FILE: &str = "ERR This node has no users, because --acl-file is not set.";

fn acl(node: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    let bulk = |s: &str| Value::Bulk(Bytes::copy_from_slice(s.as_bytes()));
    let users = || {
        node.security
            .acl()
            .ok_or_else(|| CommandError::Custom(ACL_NO_FILE.into()))
    };
    let sub = upper(&cmd[1]);
    match sub.as_str() {
        "LIST" if cmd.len() == 2 => Ok(Value::Array(
            users()?.users().iter().map(|u| bulk(&u.line())).collect(),
        )),
        "USERS" if cmd.len() == 2 => Ok(Value::Array(
            users()?.users().iter().map(|u| bulk(&u.name)).collect(),
        )),
        "GETUSER" if cmd.len() == 3 => Ok(match users()?.user(&cmd[2]) {
            None => Value::Null,
            Some(user) => Value::Map(vec![
                (
                    bulk("flags"),
                    Value::Array(user.flags().into_iter().map(bulk).collect()),
                ),
                (
                    bulk("passwords"),
                    Value::Array(
                        user.passwords
                            .iter()
                            .map(|hash| bulk(&hex::encode(hash)))
                            .collect(),
                    ),
                ),
                (bulk("commands"), bulk(&user.commands_text())),
                (bulk("keys"), bulk(&user.keys_text())),
                // Discus has no pub/sub and no selectors.
                (bulk("channels"), bulk("")),
                (bulk("selectors"), Value::Array(vec![])),
            ]),
        }),
        "WHOAMI" if cmd.len() == 2 => Ok(bulk(
            conn.auth
                .user
                .as_ref()
                .map_or(crate::security::acl::DEFAULT_USER, |g| &g.user.name),
        )),
        "CAT" if cmd.len() == 2 => Ok(Value::Array(
            Categories::NAMES.iter().map(|(n, _)| bulk(n)).collect(),
        )),
        "CAT" if cmd.len() == 3 => {
            let name = String::from_utf8_lossy(&cmd[2]);
            let category = Categories::parse(&name).ok_or_else(|| {
                CommandError::Custom(format!("ERR Unknown category '{}'", error_text(&cmd[2])))
            })?;
            Ok(Value::Array(
                specs()
                    .iter()
                    .flat_map(|spec| {
                        let subs = spec
                            .subcommands
                            .iter()
                            .map(move |sub| (Some(sub), sub.categories));
                        std::iter::once((None, spec.categories))
                            .chain(subs)
                            .filter(|(_, categories)| categories.intersects(category))
                            .map(|(sub, _)| bulk(&spec.rule_name(sub)))
                    })
                    .collect(),
            ))
        }
        "SETUSER" | "DELUSER" | "LOAD" | "SAVE" | "LOG" | "GENPASS" | "DRYRUN" => {
            Err(CommandError::Custom(ACL_READ_ONLY.into()))
        }
        _ => Err(CommandError::Custom(format!(
            "ERR unknown subcommand or wrong number of arguments for 'ACL {}'",
            error_text(sub.as_bytes())
        ))),
    }
}

fn info(node: &Node, _: &mut ConnState, cmd: &Command) -> Reply {
    let want = cmd.get(1).map(upper);
    let wants = |section: &str| match want.as_deref() {
        None | Some("ALL") | Some("DEFAULT") | Some("EVERYTHING") => true,
        Some(w) => w.eq_ignore_ascii_case(section),
    };
    let mut out = String::new();
    let mut section = |name: &str, lines: &[String]| {
        if wants(name) {
            if !out.is_empty() {
                out.push_str("\r\n");
            }
            let _ = write!(out, "# {name}\r\n");
            for l in lines {
                let _ = write!(out, "{l}\r\n");
            }
        }
    };
    section(
        "server",
        &[
            format!("redis_version:{REDIS_VERSION}"),
            "redis_mode:standalone".into(),
            format!("uptime_in_seconds:{}", node.started_at.elapsed().as_secs()),
            format!("process_id:{}", std::process::id()),
        ],
    );
    section(
        "clients",
        &[format!("connected_clients:{}", node.connected_clients())],
    );
    let mut memory = vec![
        format!("used_memory:{}", node.store.used_memory()),
        format!("used_memory_dataset:{}", node.store.used_memory_dataset()),
        format!("maxmemory:{}", node.config.max_memory),
    ];
    if crate::alloc::installed() {
        memory.push(format!(
            "allocator_committed:{}",
            crate::alloc::committed_bytes()
        ));
    }
    section("memory", &memory);
    section(
        "stats",
        &[
            format!("total_connections_received:{}", node.total_connections()),
            format!("evicted_keys:{}", node.store.evictions()),
        ],
    );
    let keyspace: Vec<String> = node
        .store
        .databases()
        .into_iter()
        .map(|db| (db, node.store.keyspace(db)))
        .filter(|(_, k)| k.keys > 0)
        .map(|(db, k)| {
            format!(
                "db{db}:keys={},expires={},avg_ttl={}",
                k.keys, k.expires, k.avg_ttl_ms
            )
        })
        .collect();
    section("keyspace", &keyspace);
    section(
        "Cluster",
        &[format!(
            "cluster_enabled:{}",
            u8::from(node.config.topology_enabled())
        )],
    );
    section(
        "discus",
        &[
            format!(
                "config_file:{}",
                node.config
                    .config
                    .as_ref()
                    .map_or(String::new(), |p| p.display().to_string())
            ),
            format!(
                "config_version:{}",
                node.live_settings
                    .version()
                    .map_or(String::new(), |v| v.to_string())
            ),
            format!("config_generation:{}", node.live_settings.generation()),
            format!(
                "config_restart_pending:{}",
                node.live_settings.pending().join(",")
            ),
            format!("databases:{}", node.databases.local()),
            format!("cluster_databases:{}", node.databases.cluster()),
            format!("discus_build:{}", build::BUILD_ID),
            format!("discus_features:{}", build::FEATURES.join(",")),
            format!("discus_tls_backend:{}", build::TLS_BACKEND),
            format!("discus_trust_roots:{}", build::TRUST_ROOTS),
            format!("discus_node_id:{}", node.id),
            format!("discus_cluster_id:{}", node.cluster_id()),
            format!("discus_epoch:{}", node.epochs().current().id()),
            format!("discus_members:{}", node.epochs().current().members().len()),
            format!(
                "discus_replication_factor:{}",
                node.config.replication_factor
            ),
            format!("discus_hlc_pinned:{}", u8::from(node.hlc.is_pinned())),
            format!("discus_tombstones:{}", node.store.tombstones()),
            format!("discus_hlc_refusals:{}", node.hlc.refusals()),
            format!(
                "discus_cluster_addr:{}",
                node.cluster_addr()
                    .map_or("none".to_string(), |a| a.to_string())
            ),
            format!(
                "discus_rpc_addr:{}",
                node.rpc_addr()
                    .map_or("none".to_string(), |a| a.to_string())
            ),
            format!(
                "discus_redirect_addr:{}",
                node.config
                    .redirect_listen
                    .map_or("none".to_string(), |a| a.to_string())
            ),
            format!(
                "discus_client_addr:{}",
                node.client_addr()
                    .map_or("none".to_string(), |a| a.to_string())
            ),
            format!("discus_peers:{}", node.config.peers.len()),
            format!(
                "discus_membership:{}",
                match (node.membership(), node.link()) {
                    (Some(_), _) => "gossip",
                    (None, Some(_)) => "static",
                    (None, None) => "standalone",
                }
            ),
            format!(
                "discus_member_state:{}",
                node.membership()
                    .map_or("NORMAL", |m| m.local().state.name())
            ),
            format!(
                "discus_incarnation:{}",
                node.membership().map_or(0, |m| m.local().incarnation)
            ),
        ],
    );
    Ok(Value::Bulk(Bytes::from(out)))
}

fn config(node: &Node, _: &mut ConnState, cmd: &Command) -> Reply {
    if upper(&cmd[1]) != "GET" || cmd.len() != 3 {
        return Err(CommandError::Custom(
            "ERR unknown subcommand or wrong number of arguments for 'CONFIG'".into(),
        ));
    }
    let known = [
        ("maxmemory", node.config.max_memory.to_string()),
        ("databases", node.databases.cluster().to_string()),
        ("maxclients", "10000".to_string()),
    ];
    let pattern = cmd[2].to_ascii_lowercase();
    Ok(Value::Map(
        known
            .into_iter()
            .filter(|(name, _)| glob_match(&pattern, name.as_bytes()))
            .map(|(name, value)| {
                (
                    Value::bulk(name.as_bytes().to_vec()),
                    Value::bulk(value.into_bytes()),
                )
            })
            .collect(),
    ))
}

fn cluster(node: &Node, conn: &mut ConnState, cmd: &Command) -> Reply {
    if !node.config.topology_enabled() {
        return Err(CommandError::Custom(
            "ERR Discus is not a Redis Cluster. Any node accepts any key, so clients do not need \
             topology awareness. Use a standalone client."
                .into(),
        ));
    }
    let Some(sub) = cmd.get(1).map(upper) else {
        return Err(CommandError::WrongArity("CLUSTER".into()));
    };
    let kind = match sub.as_str() {
        "SLOTS" => Some(TopologyCommand::Slots),
        "SHARDS" => Some(TopologyCommand::Shards),
        "NODES" => Some(TopologyCommand::Nodes),
        "INFO" => Some(TopologyCommand::Info),
        _ => None,
    };
    let arity = match sub.as_str() {
        "KEYSLOT" => 3,
        _ => 2,
    };
    let known = kind.is_some() || matches!(sub.as_str(), "KEYSLOT" | "MYID");
    if known && cmd.len() != arity {
        return Err(CommandError::WrongArity(format!("CLUSTER|{sub}")));
    }
    if let Some(kind) = kind {
        discus_telemetry::global().topology_request(kind);
        return match standalone_topology(node, conn, kind) {
            Some(reply) => reply,
            None => node
                .topology(kind, conn.protocol)
                .map(|reply| (*reply).clone()),
        };
    }
    match sub.as_str() {
        "KEYSLOT" => Ok(Value::Integer(i64::from(slot(&cmd[2])))),
        "MYID" => Ok(Value::bulk(topology::node_id(node.id).into_bytes())),
        "COUNTKEYSINSLOT" | "GETKEYSINSLOT" => Err(CommandError::Custom(format!(
            "ERR Discus does not support CLUSTER {sub}, because it keeps no index by slot"
        ))),
        _ => Err(CommandError::Custom(format!(
            "ERR Discus places slots by itself. CLUSTER {sub} is not supported"
        ))),
    }
}

/// A single node without a cluster and without an advertised address names the local address
/// of the connection that asks (spec "CLUSTER and connection commands"). That reply depends on
/// the connection, so it is not cached. `None` when the node advertises an address.
fn standalone_topology(node: &Node, conn: &ConnState, kind: TopologyCommand) -> Option<Reply> {
    let local = conn.local_addr?;
    let epoch = node.epochs().current().clone();
    let [me] = epoch.members() else {
        return None;
    };
    if me.id != node.id || me.client_addr.is_some() || !node.is_normal() {
        return None;
    }
    let mut me = me.clone();
    me.client_addr = Some(local);
    me.client_host = node.host_for(local);
    let alone = Epoch::new(epoch.id(), epoch.cluster_id(), vec![me]).ok()?;
    let rf = node.config.replication_factor;
    Some(topology::build(
        kind,
        &alone,
        rf,
        conn.protocol,
        node.topology_responder(true),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::security::ConnAuth;
    use crate::settings::{Live, Reloadable};
    use crate::Config;

    fn select_reply(cmd: &[&str]) -> Reply {
        let config = Config::parse_from(["discus"]).unwrap();
        let live = Live::new(Reloadable::from_config(&config));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Node::new(config, security, live);
        let mut conn = ConnState::new(1, ConnAuth::default());
        select(&node, &mut conn, &crate::counter::cmd(cmd))
    }

    #[test]
    fn select_parses_like_valkey() {
        assert_eq!(
            select_reply(&["SELECT", "abc"]),
            Err(CommandError::NotInteger)
        );
        assert_eq!(
            CommandError::NotInteger.text(),
            "ERR value is not an integer or out of range"
        );
    }

    #[test]
    fn a_default_node_serves_only_database_zero() {
        assert_eq!(select_reply(&["SELECT", "0"]), Ok(Value::ok()));
        assert_eq!(
            select_reply(&["SELECT", "1"]),
            Err(CommandError::Custom(crate::databases::OUT_OF_RANGE.into()))
        );
    }

    #[test]
    fn config_get_databases_reports_the_cluster_count() {
        let parsed = Config::parse_from(["discus", "--databases", "3"]).unwrap();
        let live = Live::new(Reloadable::from_config(&parsed));
        let security = Arc::new(crate::security::tests::security(&[]));
        let node = Node::new(parsed, security, live);
        let mut conn = ConnState::new(1, ConnAuth::default());
        let cmd = crate::counter::cmd(&["CONFIG", "GET", "databases"]);
        assert_eq!(
            config(&node, &mut conn, &cmd),
            Ok(Value::Map(vec![(
                Value::bulk(b"databases".to_vec()),
                Value::bulk(b"3".to_vec())
            )]))
        );
    }

    fn positions(entry: &Value) -> (i64, i64, i64) {
        let Value::Array(parts) = entry else {
            panic!("entry is not an array: {entry:?}");
        };
        assert_eq!(parts.len(), 10, "{parts:?}");
        let int = |i: usize| match parts[i] {
            Value::Integer(n) => n,
            ref other => panic!("not an integer: {other:?}"),
        };
        for empty in &parts[7..] {
            assert_eq!(empty, &Value::Array(vec![]));
        }
        (int(3), int(4), int(5))
    }

    #[test]
    fn every_entry_has_its_key_positions() {
        for name in names() {
            let spec = lookup(name.as_bytes()).unwrap();
            assert_eq!(
                positions(&command_entry(spec)),
                spec.route.key_spec(),
                "{name}"
            );
        }
        let of = |name: &str| positions(&command_entry(lookup(name.as_bytes()).unwrap()));
        assert_eq!(of("MSET"), (1, -1, 2));
        assert_eq!(of("MGET"), (1, -1, 1));
        assert_eq!(of("RENAME"), (1, 2, 1));
        assert_eq!(of("GET"), (1, 1, 1));
        assert_eq!(of("PING"), (0, 0, 0));
    }

    #[test]
    fn command_info_lists_the_acl_categories() {
        let Value::Array(entry) = command_entry(lookup(b"FLUSHALL").unwrap()) else {
            panic!()
        };
        assert_eq!(
            entry[6],
            Value::Array(
                ["@keyspace", "@write", "@slow", "@dangerous"]
                    .map(Value::simple)
                    .to_vec()
            )
        );
    }

    #[test]
    fn flags_follow_access() {
        let flags = |name: &str| {
            let Value::Array(p) = command_entry(lookup(name.as_bytes()).unwrap()) else {
                unreachable!()
            };
            p[2].clone()
        };
        assert_eq!(
            flags("GET"),
            Value::Array(vec![Value::simple("readonly"), Value::simple("fast")])
        );
        assert_eq!(flags("SET"), Value::Array(vec![Value::simple("write")]));
        assert_eq!(flags("WAIT"), Value::Array(vec![Value::simple("blocking")]));
        assert_eq!(
            flags("SWAPDB"),
            Value::Array(vec![Value::simple("write"), Value::simple("fast")])
        );
    }
}
