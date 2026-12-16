//! Telemetry wiring: flags, the startup check, command spans, and command metrics (spec §15.4).

mod common;

use bytes::Bytes;
use common::cmd;
use std::sync::Arc;

use discus::node::{ConnState, Node};
use discus::security::{ConnAuth, Security};
use discus::settings::{Live, Reloadable};

/// A node with the security state of `config`.
fn node(config: discus::Config) -> Node {
    let live_settings = Live::new(Reloadable::from_config(&config));
    let security = Security::from_config(&config, live_settings.clone())
        .expect("valid security configuration");
    Node::new(config, Arc::new(security), live_settings)
}

/// Parse `discus --listen 127.0.0.1:0` followed by `extra`.
fn args(extra: &[&str]) -> discus::Config {
    let mut argv = vec!["discus", "--listen", "127.0.0.1:0"];
    argv.extend_from_slice(extra);
    common::config(&argv)
}

#[test]
fn telemetry_flags_have_the_spec_defaults() {
    let t = args(&[]).telemetry;
    assert!(!t.otel);
    assert_eq!(t.otel_endpoint, "http://otel-collector:4317");
    assert_eq!(t.otel_sampling_ratio, 0.01);
    assert_eq!(t.otel_export_interval_secs, 10);
    assert_eq!(t.otel_span_queue, 2048);
    assert_eq!(t.log_rate_limit, 100);
}

#[test]
fn enabling_telemetry_without_the_feature_names_it() {
    let err = args(&["--otel"]).telemetry.validate(false).unwrap_err();
    assert!(err.contains("\"otel\" feature"), "{err}");
    assert!(args(&[]).telemetry.validate(false).is_ok());
    assert!(args(&["--otel"]).telemetry.validate(true).is_ok());
}

#[test]
fn bad_telemetry_flags_are_rejected() {
    for extra in [
        &["--otel-sampling-ratio", "1.5"][..],
        &["--otel-sampling-ratio=-0.1"],
        &["--otel-sampling-ratio", "NaN"],
        &["--otel-cert-file", "c.pem"],
        &["--otel-key-file", "k.pem"],
        &["--otel-ca-file", "ca.pem"],
        &["--otel-export-interval-secs", "0"],
        &["--otel-span-queue", "0"],
    ] {
        assert!(args(extra).telemetry.validate(true).is_err(), "{extra:?}");
    }
    let https = [
        "--otel-endpoint",
        "https://collector:4317",
        "--otel-ca-file",
        "ca.pem",
        "--otel-cert-file",
        "c.pem",
        "--otel-key-file",
        "k.pem",
    ];
    assert!(args(&https).telemetry.validate(true).is_ok());
}

#[test]
fn the_resource_carries_the_node_id_that_the_node_uses() {
    let mut config = args(&[]);
    let id = config.resolve_identity().unwrap();
    assert_eq!(
        config.resolve_identity().unwrap(),
        id,
        "the ID is fixed once"
    );
    let resource = discus::telemetry::resource(&config);
    assert_eq!(resource.node_id, id.to_string());
    assert_eq!(resource.node_id.len(), 32);
    assert_eq!(resource.ring_epoch, discus_placement::FIRST_GENERATION);
    let node = node(config);
    assert_eq!(node.id, id);
    assert_eq!(discus::telemetry::node_id(node.id), resource.node_id);
    assert_eq!(
        discus::telemetry::node_label(node.id).unwrap().as_str(),
        resource.node_id
    );
}

#[test]
fn resolve_identity_still_refuses_peers_without_a_node_id() {
    let peer = format!("{}@127.0.0.1:7380", discus_placement::NodeId::random());
    let mut config = args(&["--membership", "static", "--peer", &peer]);
    assert!(config.resolve_identity().is_err());
}

#[test]
fn ring_epoch_follows_the_adopted_epoch() {
    let node = node(args(&[]));
    assert_eq!(node.epoch_id().generation, 1);
    let members = node.epochs().current().members().to_vec();
    let id = discus_placement::EpochId {
        generation: 4,
        origin: node.id,
    };
    let next = discus_placement::Epoch::new(id, node.cluster_id(), members).unwrap();
    node.adopt_epoch(next).unwrap();
    assert_eq!(node.epoch_id().generation, 4);
}

#[test]
fn dispatch_replies_like_the_plain_dispatcher() {
    let node = node(args(&[]));
    let mut conn = ConnState::new(1, ConnAuth::default());
    let m = discus_telemetry::Metrics::noop();
    let set = discus::telemetry::dispatch_with(&m, &node, &mut conn, &cmd(&["SET", "k", "v"]));
    assert_eq!(set, discus_resp::Value::ok());
    let get = discus::telemetry::dispatch_with(&m, &node, &mut conn, &cmd(&["GET", "k"]));
    assert_eq!(get, discus_resp::Value::Bulk(Bytes::from_static(b"v")));
}

#[cfg(not(feature = "otel"))]
#[test]
fn init_refuses_to_start_without_the_feature() {
    let err = discus::telemetry::init(&args(&["--otel"])).err().unwrap();
    assert!(err.contains("\"otel\" feature"), "{err}");
}

#[cfg(feature = "otel")]
#[allow(clippy::unwrap_used)]
mod otel {
    use super::*;
    use std::time::Duration;

    use discus_telemetry::attrs::{check, ALLOWED_KEYS};
    use discus_telemetry::testing::{Point, TraceHarness};
    use tracing_subscriber::layer::SubscriberExt;

    /// `tracing` caches callsite interest per process. A test that reaches the command span
    /// without a subscriber, while another test holds a scoped one, can disable the span for
    /// both. These tests take turns.
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn serial() -> std::sync::MutexGuard<'static, ()> {
        SERIAL.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn a_command_produces_a_span_with_route_and_store_children() {
        let _serial = serial();
        let h = TraceHarness::new(1.0);
        let subscriber = tracing_subscriber::registry().with(h.telemetry.layer());
        let node = node(args(&[]));
        let mut conn = ConnState::new(1, ConnAuth::default());
        let m = h.telemetry.metrics();
        tracing::subscriber::with_default(subscriber, || {
            discus::telemetry::dispatch_with(
                &m,
                &node,
                &mut conn,
                &cmd(&["SET", "secret-key", "v"]),
            );
        });
        h.telemetry.force_flush();
        let spans = h.spans.get_finished_spans().unwrap();
        let root = spans.iter().find(|s| s.name == "command").unwrap();
        for child in ["route", "store"] {
            let c = spans.iter().find(|s| s.name == child).unwrap();
            assert_eq!(c.parent_span_id, root.span_context.span_id(), "{child}");
            assert_eq!(c.span_context.trace_id(), root.span_context.trace_id());
        }
        let op = root
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == "db.operation.name")
            .unwrap();
        assert_eq!(op.value.as_str(), "SET");
        for s in &spans {
            for kv in &s.attributes {
                assert!(!kv.value.as_str().contains("secret-key"), "{}", s.name);
            }
        }
    }

    fn sum(points: &[Point], name: &str, attr: (&str, &str)) -> f64 {
        points
            .iter()
            .filter(|p| p.name == name)
            .filter(|p| p.attrs.iter().any(|(k, v)| k == attr.0 && v == attr.1))
            .map(|p| p.value)
            .sum()
    }

    #[test]
    fn metrics_record_commands_and_only_bounded_attributes() {
        let _serial = serial();
        let h = TraceHarness::new(0.0);
        let m = h.telemetry.metrics();
        let node = node(args(&[
            "--acl-file",
            common::client_tls::password_file("t"),
        ]));
        let mut conn = ConnState::new(1, ConnAuth::default());
        for c in [
            &["AUTH", "wrong"][..],
            &["AUTH", "t"],
            &["HELLO", "3", "AUTH", "default", "nope"],
            &["GET", "k"],
            &["BOGUS123", "a"],
            &["MULTI"],
        ] {
            discus::telemetry::dispatch_with(&m, &node, &mut conn, &cmd(c));
        }
        let points = h.points();
        assert_eq!(sum(&points, "discus.commands", ("command", "GET")), 1.0);
        assert_eq!(sum(&points, "discus.commands", ("command", "unknown")), 1.0);
        assert_eq!(
            sum(&points, "discus.commands", ("command", "unsupported")),
            1.0
        );
        assert_eq!(sum(&points, "discus.commands", ("status", "error")), 4.0);
        for p in &points {
            for (k, v) in &p.attrs {
                assert!(ALLOWED_KEYS.contains(&k.as_str()), "{}: {k}", p.name);
                assert!(!v.contains("BOGUS"), "{}", p.name);
            }
            check(p.attrs.iter().map(|(k, v)| (k.as_str(), v.as_str()))).unwrap();
        }
    }

    #[test]
    fn store_counters_reach_the_metrics() {
        let _serial = serial();
        let h = TraceHarness::new(0.0);
        let m = h.telemetry.metrics();
        // Without the flag, the limit follows the memory limit of the container that runs the test.
        let node = Arc::new(node(args(&["--max-memory", "1073741824"])));
        discus::telemetry::observe_store_on(&m, &node);
        let mut conn = ConnState::new(1, ConnAuth::default());
        for c in [&["SET", "k", "v"][..], &["GET", "k"], &["GET", "absent"]] {
            discus::telemetry::dispatch_with(&m, &node, &mut conn, &cmd(c));
        }
        let points = h.points();
        let value = |n: &str| points.iter().find(|p| p.name == n).unwrap().value;
        assert_eq!(value("discus.keyspace.hits"), 1.0);
        assert_eq!(value("discus.keyspace.misses"), 1.0);
        assert_eq!(value("discus.keys"), 1.0);
        assert_eq!(value("discus.memory.limit"), (1u64 << 30) as f64);
    }

    #[test]
    fn transport_events_feed_the_peer_metrics() {
        use discus_telemetry::attrs::TransportChannel;
        use discus_transport::{PeerEvent, PeerEventKind};
        let _serial = serial();
        let h = TraceHarness::new(0.0);
        let m = h.telemetry.metrics();
        let peer = discus_placement::NodeId::random();
        let addr = "127.0.0.1:7379".parse().unwrap();
        let event = |peer, kind| PeerEvent { peer, addr, kind };
        for e in [
            event(Some(peer), PeerEventKind::HandshakeFailed("bad SAN".into())),
            event(Some(peer), PeerEventKind::Reset("closed".into())),
            event(Some(peer), PeerEventKind::Reset("closed".into())),
            event(Some(peer), PeerEventKind::ForwardTimeout { write: false }),
            // Without a known peer there is no label, so nothing is recorded.
            event(None, PeerEventKind::HandshakeFailed("unknown".into())),
        ] {
            discus::telemetry::record_peer_event(&m, &e, TransportChannel::Gossip);
        }
        let points = h.points();
        let hex = peer.to_string();
        let on_peer = |name: &str, status: &str| -> f64 {
            points
                .iter()
                .filter(|p| p.name == name)
                .filter(|p| p.attrs.iter().any(|(k, v)| k == "peer" && *v == hex))
                .filter(|p| p.attrs.iter().any(|(k, v)| k == "status" && v == status))
                .map(|p| p.value)
                .sum()
        };
        assert_eq!(on_peer("discus.quic.failures", "handshake"), 1.0);
        assert_eq!(on_peer("discus.quic.failures", "reset"), 2.0);
        assert_eq!(on_peer("discus.peer.errors", "timeout"), 1.0);
        let all: f64 = points
            .iter()
            .filter(|p| p.name == "discus.quic.failures")
            .map(|p| p.value)
            .sum();
        assert_eq!(all, 3.0);
        assert!(points
            .iter()
            .filter(|p| p.name == "discus.quic.failures" || p.name == "discus.peer.errors")
            .all(|p| p.attrs.iter().any(|(k, v)| k == "channel" && v == "gossip")));
    }

    #[test]
    fn the_epoch_reports_the_generation_and_the_members_per_state() {
        use discus_placement::{Epoch, EpochId, Member, MemberState, NodeId, Weight};
        let _serial = serial();
        let h = TraceHarness::new(0.0);
        let m = h.telemetry.metrics();
        let member = |state| Member {
            id: NodeId::random(),
            addr: "127.0.0.1:7379".parse().unwrap(),
            rpc_addr: "127.0.0.1:7379".parse().unwrap(),
            client_addr: None,
            client_host: None,
            state,
            weight: Weight::default(),
        };
        let members = vec![
            member(MemberState::Normal),
            member(MemberState::Normal),
            member(MemberState::Leaving),
        ];
        let id = EpochId {
            generation: 7,
            origin: members[0].id,
        };
        let epoch = Epoch::new(id, discus_placement::ClusterId::mint(), members).unwrap();
        discus::telemetry::record_epoch(&m, &epoch);
        let points = h.points();
        let members = |state: &str| -> f64 {
            points
                .iter()
                .filter(|p| p.name == "discus.members")
                .find(|p| p.attrs.iter().any(|(k, v)| k == "state" && v == state))
                .map(|p| p.value)
                .unwrap()
        };
        assert_eq!(members("normal"), 2.0);
        assert_eq!(members("leaving"), 1.0);
        assert_eq!(members("joining"), 0.0);
        assert_eq!(members("dead"), 0.0);
        let gauge = points
            .iter()
            .find(|p| p.name == "discus.ring.epoch")
            .unwrap();
        assert_eq!(gauge.value, 7.0);
    }

    /// Send one command and read the first chunk of the reply. The replies here are small.
    async fn ask<S>(stream: &mut S, parts: &[&str]) -> String
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut wire = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            wire.extend(format!("${}\r\n{p}\r\n", p.len()).into_bytes());
        }
        stream.write_all(&wire).await.unwrap();
        let mut buf = [0u8; 4096];
        let read = tokio::time::timeout(Duration::from_secs(30), stream.read(&mut buf))
            .await
            .expect("no reply")
            .unwrap();
        String::from_utf8_lossy(&buf[..read]).into_owned()
    }

    #[tokio::test]
    async fn redirect_metrics_count() {
        use common::cluster::start_redirect_cluster;
        use common::gossip::wait_until;
        use discus_telemetry::testing::MetricHarness;

        let h = MetricHarness::new();
        assert!(discus_telemetry::install_global(h.metrics.clone()));
        let (c, ports) = start_redirect_cluster(3, |_| {
            vec![
                "--replication-factor".into(),
                "3".into(),
                "--hold-budget-ms".into(),
                "500".into(),
            ]
        })
        .await;
        let (a, b) = (&c.nodes[0], &c.nodes[1]);
        let mut forward = common::client_tls::connect(a.addr).await;
        for (j, to) in c.nodes.iter().enumerate().skip(1) {
            let key = c.key_on(j, "warm");
            assert_eq!(ask(&mut forward, &["SET", &key, "w"]).await, "+OK\r\n");
            let link = a.node.link().unwrap();
            assert!(wait_until(Duration::from_secs(10), || link.peer_epoch(to.id).is_some()).await);
        }
        let key = c.key_on(1, "moved");
        let mut redirect = common::client_tls::connect(ports[0]).await;
        let reply = ask(&mut redirect, &["SET", &key, "v"]).await;
        assert!(reply.starts_with("-MOVED"), "{reply:?}");
        let tag = c.key_on(1, "tag");
        let (ka, kb) = (format!("{{{tag}}}a"), format!("{{{tag}}}b"));
        let reply = ask(&mut redirect, &["MSET", &ka, "1", &kb, "2"]).await;
        assert!(reply.starts_with("-MOVED"), "{reply:?}");

        b.kill();
        let replicator = a.node.replicator().unwrap();
        let down = wait_until(Duration::from_secs(20), || replicator.peer_down(b.id));
        let fill = async {
            let mut i = 0;
            loop {
                let local = c.key_on(0, &format!("fill{i}"));
                ask(&mut forward, &["SET", &local, "v"]).await;
                i += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            up = down => assert!(up, "the queue to B never went down"),
            () = fill => unreachable!(),
        }
        let reply = ask(&mut redirect, &["SET", &key, "v"]).await;
        assert!(!reply.starts_with("-MOVED"), "{reply:?}");
        ask(&mut redirect, &["CLUSTER", "SLOTS"]).await;

        let points = h.points();
        let count = |name: &str, attr: Option<(&str, &str)>| -> f64 {
            points
                .iter()
                .filter(|p| p.name == name)
                .filter(|p| {
                    attr.is_none_or(|a| {
                        p.attrs
                            .iter()
                            .any(|(k, v)| (k, v) == (&a.0.into(), &a.1.into()))
                    })
                })
                .map(|p| p.value)
                .sum()
        };
        assert_eq!(count("discus.client.redirects", None), 2.0);
        assert_eq!(count("discus.client.misrouted", None), 1.0);
        assert_eq!(
            count("discus.client.misrouted", Some(("reason", "down"))),
            1.0
        );
        assert_eq!(
            count(
                "discus.client.topology_requests",
                Some(("command", "slots"))
            ),
            1.0
        );
        // The last node to start owns the replication source, and it replicated its warm key.
        for name in ["discus.replication.queue.depth", "discus.replication.lag"] {
            assert!(points.iter().any(|p| p.name == name), "{name}: {points:?}");
        }
        for p in &points {
            check(p.attrs.iter().map(|(k, v)| (k.as_str(), v.as_str()))).unwrap();
        }
    }
}
