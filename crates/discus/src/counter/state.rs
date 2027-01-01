//! The counter state machine (spec section 10.4).
//!
//! Every replica of a group applies the same commands in the same order. A write carries the
//! stamp that the leader took, and it applies at `max(clock, stamp)`, where the clock is the
//! largest stamp applied so far. Expiry follows that time, never the local clock, so every
//! replica reaches the same state. A read is pure: it evaluates expiry at the time it is given and
//! never removes an entry, because a removal on the leader alone would let a later write apply
//! differently there.

use std::collections::BTreeMap;

use bytes::Bytes;
use discus_resp::{Command, Limits as RespLimits, Parser, Value};

use crate::command::float::{incr_by_float, parse_float_delta, FloatDelta};
use crate::command::keys::{span, ttl_value};
use crate::command::string::{expiry_option, getex_expiry, set_options, Expiry};
use crate::command::util::{parse_i64, upper};
use crate::command::CommandError;

/// Bytes that one entry costs beyond its key and value.
pub const ENTRY_OVERHEAD: u64 = 64;

/// The internal command that drops every key expired by its stamp.
pub const PURGE: &[u8] = b"PURGE";

/// The internal command that removes the keys of the database of its log entry only. `FLUSHDB`
/// itself clears every database, as it did before numbered databases, so that a replica of an
/// older build applies an old log the same way.
pub const FLUSH_ONE_DB: &[u8] = b"DISCUS.FLUSHDB";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CounterEntry {
    pub value: Bytes,
    pub expires_at_ms: Option<u64>,
}

impl CounterEntry {
    fn alive(&self, now_ms: u64) -> bool {
        self.expires_at_ms.is_none_or(|t| t > now_ms)
    }
}

/// Limits that a write checks inside the state machine. Every node runs with the same flags.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_value_bytes: usize,
}

type Keys = BTreeMap<Bytes, CounterEntry>;

/// The entries of every database. A database without keys has no map, so two replicas with the
/// same keys compare equal.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CounterState {
    dbs: BTreeMap<u32, Keys>,
    clock_ms: u64,
    bytes: u64,
}

/// The keys of one database and the byte count of the whole state.
struct Space<'a> {
    map: &'a mut Keys,
    bytes: &'a mut u64,
}

fn cost(key: &[u8], value: &[u8]) -> u64 {
    key.len() as u64 + value.len() as u64 + ENTRY_OVERHEAD
}

/// A command of the counter state machine: one that counter keys accept (spec section 12), a
/// flush, or the internal `PURGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Get,
    Set,
    GetDel,
    GetEx,
    MGet,
    MSet,
    Incr,
    Decr,
    IncrBy,
    DecrBy,
    IncrByFloat,
    Append,
    StrLen,
    Del,
    Exists,
    Type,
    Expire,
    PExpire,
    ExpireAt,
    PExpireAt,
    Ttl,
    PTtl,
    Persist,
    FlushAll,
    FlushDb,
    FlushOneDb,
    Purge,
}

impl Kind {
    /// The kind of the command named `name`, in any case. `None` for any other command.
    pub fn of(name: &[u8]) -> Option<Kind> {
        // Long enough for the longest name, DISCUS.FLUSHDB.
        let mut buf = [0u8; 14];
        let upper = buf.get_mut(..name.len())?;
        upper.copy_from_slice(name);
        upper.make_ascii_uppercase();
        Some(match &*upper {
            b"GET" => Kind::Get,
            b"SET" => Kind::Set,
            b"GETDEL" => Kind::GetDel,
            b"GETEX" => Kind::GetEx,
            b"MGET" => Kind::MGet,
            b"MSET" => Kind::MSet,
            b"INCR" => Kind::Incr,
            b"DECR" => Kind::Decr,
            b"INCRBY" => Kind::IncrBy,
            b"DECRBY" => Kind::DecrBy,
            b"INCRBYFLOAT" => Kind::IncrByFloat,
            b"APPEND" => Kind::Append,
            b"STRLEN" => Kind::StrLen,
            b"DEL" | b"UNLINK" => Kind::Del,
            b"EXISTS" => Kind::Exists,
            b"TYPE" => Kind::Type,
            b"EXPIRE" => Kind::Expire,
            b"PEXPIRE" => Kind::PExpire,
            b"EXPIREAT" => Kind::ExpireAt,
            b"PEXPIREAT" => Kind::PExpireAt,
            b"TTL" => Kind::Ttl,
            b"PTTL" => Kind::PTtl,
            b"PERSIST" => Kind::Persist,
            b"FLUSHALL" => Kind::FlushAll,
            b"FLUSHDB" => Kind::FlushDb,
            b"PURGE" => Kind::Purge,
            b"DISCUS.FLUSHDB" => Kind::FlushOneDb,
            _ => return None,
        })
    }

    /// True for the commands that only read. The leader serves them without a log entry.
    pub fn is_read(self) -> bool {
        use Kind::*;
        matches!(self, Get | Exists | Ttl | PTtl | Type | MGet | StrLen)
    }

    /// True for the writes that never grow the state. A full reserve still accepts them.
    pub fn is_shrinking(self) -> bool {
        use Kind::*;
        matches!(
            self,
            Del | GetDel
                | Persist
                | Expire
                | PExpire
                | ExpireAt
                | PExpireAt
                | FlushAll
                | FlushDb
                | FlushOneDb
                | Purge
        )
    }
}

fn unknown(cmd: &Command) -> CommandError {
    CommandError::UnknownCommand(upper(&cmd[0]).to_lowercase(), String::new())
}

type Reply = Result<Value, CommandError>;

/// Parse a raw RESP command of a log entry or a sync op.
pub fn parse_command(raw: &[u8]) -> Option<Command> {
    let mut parser = Parser::new(RespLimits {
        max_bulk_bytes: usize::MAX / 2,
        ..RespLimits::default()
    });
    parser.feed(raw);
    parser.next().ok().flatten()
}

impl CounterState {
    pub fn new() -> CounterState {
        CounterState::default()
    }

    /// The state as a counter snapshot.
    pub fn encode(&self) -> Vec<u8> {
        let entries = self.dbs.iter().flat_map(|(db, map)| {
            map.iter()
                .map(|(k, e)| (*db, &k[..], &e.value[..], e.expires_at_ms.unwrap_or(0)))
        });
        discus_wire::encode_counter_snapshot(self.clock_ms, entries)
    }

    /// A state from a counter snapshot. `None` when the snapshot is invalid. An entry of an older
    /// build carries no database, and the wire reads it as database 0.
    pub fn decode(bytes: &[u8]) -> Option<CounterState> {
        let (clock_ms, entries) = discus_wire::decode_counter_snapshot(bytes).ok()?;
        let mut state = CounterState {
            clock_ms,
            ..CounterState::default()
        };
        for (db, key, value, t) in entries {
            let expires_at_ms = (t != 0).then_some(t);
            state.space(db).put(
                &key,
                CounterEntry {
                    value,
                    expires_at_ms,
                },
            );
        }
        Some(state)
    }

    pub fn clock_ms(&self) -> u64 {
        self.clock_ms
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The number of keys in every database.
    pub fn len(&self) -> usize {
        self.dbs.values().map(BTreeMap::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.dbs.is_empty()
    }

    pub fn get(&self, db: u32, key: &[u8]) -> Option<&CounterEntry> {
        self.dbs.get(&db)?.get(key)
    }

    /// The databases that hold keys, in ascending order.
    pub fn databases(&self) -> Vec<u32> {
        self.dbs.keys().copied().collect()
    }

    /// True when some key expired by the clock of the state but is still held.
    pub fn expired_keys(&self, now_ms: u64) -> bool {
        let now = now_ms.max(self.clock_ms);
        self.dbs
            .values()
            .flat_map(BTreeMap::values)
            .any(|e| !e.alive(now))
    }

    fn space(&mut self, db: u32) -> Space<'_> {
        Space {
            map: self.dbs.entry(db).or_default(),
            bytes: &mut self.bytes,
        }
    }

    fn peek(&self, db: u32, key: &[u8], now: u64) -> Option<&CounterEntry> {
        self.get(db, key).filter(|e| e.alive(now))
    }

    /// Apply one write in database `db` at `max(clock, stamp_ms)` and return its reply. `PURGE`,
    /// `FLUSHALL`, and `FLUSHDB` cover every database.
    pub fn apply(&mut self, stamp_ms: u64, db: u32, cmd: &Command, limits: &Limits) -> Value {
        self.clock_ms = self.clock_ms.max(stamp_ms);
        let now = self.clock_ms;
        match Kind::of(&cmd[0]) {
            Some(kind) if kind.is_read() => self.read_at(now, db, kind, cmd),
            Some(Kind::FlushAll | Kind::FlushDb) => {
                self.dbs.clear();
                self.bytes = 0;
                Ok(Value::ok())
            }
            Some(Kind::FlushOneDb) => {
                if let Some(map) = self.dbs.remove(&db) {
                    self.bytes -= map.iter().map(|(k, e)| cost(k, &e.value)).sum::<u64>();
                }
                Ok(Value::ok())
            }
            Some(Kind::Purge) => Ok(Value::Integer(self.purge(now))),
            Some(kind) => {
                let reply = self.space(db).write(now, kind, cmd, limits);
                if self.dbs.get(&db).is_some_and(BTreeMap::is_empty) {
                    self.dbs.remove(&db);
                }
                reply
            }
            None => Err(unknown(cmd)),
        }
        .unwrap_or_else(|e| e.to_value())
    }

    /// Drop every key expired at `now`. Returns how many it dropped.
    fn purge(&mut self, now: u64) -> i64 {
        let CounterState { dbs, bytes, .. } = self;
        let mut removed = 0;
        for map in dbs.values_mut() {
            map.retain(|k, e| {
                let alive = e.alive(now);
                if !alive {
                    *bytes -= cost(k, &e.value);
                    removed += 1;
                }
                alive
            });
        }
        dbs.retain(|_, map| !map.is_empty());
        removed
    }

    /// True when a key that the read `cmd` looks at is alive by the clock of the state but
    /// expired at `now_ms`. The leader must then commit the expiry before it answers, or a
    /// leader with a slower clock can bring the key back after a change of leader.
    pub fn read_expires(&self, now_ms: u64, db: u32, kind: Kind, cmd: &Command) -> bool {
        let now = now_ms.max(self.clock_ms);
        if now == self.clock_ms {
            return false;
        }
        let keys = match kind {
            Kind::MGet | Kind::Exists => &cmd[1..],
            _ => &cmd[1..cmd.len().min(2)],
        };
        keys.iter().any(|k| {
            self.get(db, k)
                .is_some_and(|e| e.alive(self.clock_ms) && !e.alive(now))
        })
    }

    /// Answer a read of `kind` in database `db` at `max(clock, now_ms)` without changing the
    /// state.
    pub fn read(&self, now_ms: u64, db: u32, kind: Kind, cmd: &Command) -> Value {
        let now = now_ms.max(self.clock_ms);
        self.read_at(now, db, kind, cmd)
            .unwrap_or_else(|e| e.to_value())
    }

    fn read_at(&self, now: u64, db: u32, kind: Kind, cmd: &Command) -> Reply {
        let peek = |key: &[u8]| self.peek(db, key, now);
        let bulk = |key: &[u8]| peek(key).map_or(Value::Null, |e| Value::Bulk(e.value.clone()));
        let expires = |key: &[u8]| peek(key).map(|e| e.expires_at_ms);
        Ok(match kind {
            Kind::Get => bulk(&cmd[1]),
            Kind::MGet => Value::Array(cmd[1..].iter().map(|k| bulk(k)).collect()),
            Kind::StrLen => Value::Integer(peek(&cmd[1]).map_or(0, |e| e.value.len() as i64)),
            Kind::Exists => {
                Value::Integer(cmd[1..].iter().filter(|k| peek(k).is_some()).count() as i64)
            }
            Kind::Type => Value::simple(if peek(&cmd[1]).is_some() {
                "string"
            } else {
                "none"
            }),
            Kind::Ttl => ttl_value(expires(&cmd[1]), now, |ms| ((ms + 500) / 1000) as i64),
            Kind::PTtl => ttl_value(expires(&cmd[1]), now, |ms| ms as i64),
            _ => return Err(unknown(cmd)),
        })
    }
}

impl Space<'_> {
    fn put(&mut self, key: &Bytes, entry: CounterEntry) {
        *self.bytes += cost(key, &entry.value);
        if let Some(old) = self.map.insert(key.clone(), entry) {
            *self.bytes -= cost(key, &old.value);
        }
    }

    fn take(&mut self, key: &[u8]) -> Option<CounterEntry> {
        let old = self.map.remove(key)?;
        *self.bytes -= cost(key, &old.value);
        Some(old)
    }

    /// The live entry of `key` at `now`. An expired entry is removed first.
    fn live(&mut self, key: &[u8], now: u64) -> Option<&mut CounterEntry> {
        if self.map.get(key).is_some_and(|e| !e.alive(now)) {
            self.take(key);
        }
        self.map.get_mut(key)
    }

    /// A write of `kind` other than the flushes and `PURGE`, which cover every database.
    fn write(&mut self, now: u64, kind: Kind, cmd: &Command, limits: &Limits) -> Reply {
        match kind {
            Kind::Set => self.set(now, cmd),
            Kind::GetDel => Ok(self.getdel(now, &cmd[1])),
            Kind::GetEx => self.getex(now, cmd),
            Kind::MSet => {
                if cmd.len().is_multiple_of(2) {
                    return Err(CommandError::WrongArity("MSET".into()));
                }
                for pair in cmd[1..].chunks(2) {
                    self.put(
                        &pair[0],
                        CounterEntry {
                            value: pair[1].clone(),
                            expires_at_ms: None,
                        },
                    );
                }
                Ok(Value::ok())
            }
            Kind::Incr => {
                let expiry = increment_expiry(&cmd[2..], now, "incr")?;
                self.add(now, &cmd[1], 1, expiry)
            }
            Kind::Decr => {
                let expiry = increment_expiry(&cmd[2..], now, "decr")?;
                self.add(now, &cmd[1], -1, expiry)
            }
            Kind::IncrBy | Kind::DecrBy => {
                let n = parse_i64(cmd.get(2).ok_or(CommandError::Syntax)?)?;
                let (delta, who) = if kind == Kind::IncrBy {
                    (n, "incrby")
                } else {
                    (n.checked_neg().ok_or(CommandError::Overflow)?, "decrby")
                };
                let expiry = increment_expiry(&cmd[3..], now, who)?;
                self.add(now, &cmd[1], delta, expiry)
            }
            Kind::IncrByFloat => self.add_float(now, &cmd[1], parse_float_delta(&cmd[2])?),
            Kind::Append => self.append(now, &cmd[1], &cmd[2], limits),
            Kind::Del => {
                let removed = cmd[1..]
                    .iter()
                    .filter(|k| {
                        let found = self.live(k, now).is_some();
                        self.take(k);
                        found
                    })
                    .count();
                Ok(Value::Integer(removed as i64))
            }
            Kind::Expire | Kind::PExpire | Kind::ExpireAt | Kind::PExpireAt => {
                let (unit, base, who) = match kind {
                    Kind::Expire => (1000, now as i128, "expire"),
                    Kind::PExpire => (1, now as i128, "pexpire"),
                    Kind::ExpireAt => (1000, 0, "expireat"),
                    _ => (1, 0, "pexpireat"),
                };
                let ms = span(&cmd[2], unit, who)?;
                Ok(self.set_deadline(now, &cmd[1], base + ms))
            }
            Kind::Persist => Ok(Value::Integer(match self.live(&cmd[1], now) {
                Some(e) if e.expires_at_ms.is_some() => {
                    e.expires_at_ms = None;
                    1
                }
                _ => 0,
            })),
            _ => Err(unknown(cmd)),
        }
    }

    fn set(&mut self, now: u64, cmd: &Command) -> Reply {
        let o = set_options(cmd, now)?;
        let key = &cmd[1];
        let old = self.live(key, now).cloned();
        let reply = |old: Option<&CounterEntry>| {
            if o.get {
                old.map_or(Value::Null, |e| Value::Bulk(e.value.clone()))
            } else {
                Value::ok()
            }
        };
        if (o.nx && old.is_some()) || (o.xx && old.is_none()) {
            return Ok(if o.get {
                reply(old.as_ref())
            } else {
                Value::Null
            });
        }
        let expires_at_ms = match o.expiry {
            Some(Expiry::At(t)) => Some(t),
            Some(Expiry::Keep) => old.as_ref().and_then(|e| e.expires_at_ms),
            _ => None,
        };
        self.put(
            key,
            CounterEntry {
                value: cmd[2].clone(),
                expires_at_ms,
            },
        );
        Ok(reply(old.as_ref()))
    }

    fn getdel(&mut self, now: u64, key: &[u8]) -> Value {
        if self.live(key, now).is_none() {
            return Value::Null;
        }
        self.take(key).map_or(Value::Null, |e| Value::Bulk(e.value))
    }

    fn getex(&mut self, now: u64, cmd: &Command) -> Reply {
        let expiry = getex_expiry(cmd, now)?;
        Ok(match self.live(&cmd[1], now) {
            None => Value::Null,
            Some(e) => {
                match expiry {
                    Some(Expiry::At(t)) => e.expires_at_ms = Some(t),
                    Some(Expiry::Persist) => e.expires_at_ms = None,
                    Some(Expiry::Keep) | None => {}
                }
                Value::Bulk(e.value.clone())
            }
        })
    }

    fn add(&mut self, now: u64, key: &Bytes, delta: i64, expiry: Option<u64>) -> Reply {
        let old = self.live(key, now).cloned();
        let current = match &old {
            None => 0,
            Some(e) => parse_i64(&e.value)?,
        };
        let next = current.checked_add(delta).ok_or(CommandError::Overflow)?;
        // `INCR ... EX` sets a deadline only on a key without one, so a window never slides.
        let expires_at_ms = old.and_then(|e| e.expires_at_ms).or(expiry);
        self.put(
            key,
            CounterEntry {
                value: Bytes::from(next.to_string()),
                expires_at_ms,
            },
        );
        Ok(Value::Integer(next))
    }

    fn add_float(&mut self, now: u64, key: &Bytes, delta: FloatDelta) -> Reply {
        let old = self.live(key, now).cloned();
        let text = incr_by_float(old.as_ref().map(|e| &e.value[..]), delta)?;
        self.put(
            key,
            CounterEntry {
                value: text.clone(),
                expires_at_ms: old.and_then(|e| e.expires_at_ms),
            },
        );
        Ok(Value::Bulk(text))
    }

    fn append(&mut self, now: u64, key: &Bytes, tail: &[u8], limits: &Limits) -> Reply {
        let old = self.live(key, now).cloned();
        let mut bytes = old.as_ref().map(|e| e.value.to_vec()).unwrap_or_default();
        bytes.extend_from_slice(tail);
        if bytes.len() > limits.max_value_bytes {
            return Err(CommandError::ValueTooLarge);
        }
        let len = bytes.len() as i64;
        self.put(
            key,
            CounterEntry {
                value: Bytes::from(bytes),
                expires_at_ms: old.and_then(|e| e.expires_at_ms),
            },
        );
        Ok(Value::Integer(len))
    }

    fn set_deadline(&mut self, now: u64, key: &[u8], deadline_ms: i128) -> Value {
        if self.live(key, now).is_none() {
            return Value::Integer(0);
        }
        if deadline_ms <= now as i128 {
            self.take(key);
        } else if let Some(e) = self.map.get_mut(key) {
            e.expires_at_ms = Some(deadline_ms as u64);
        }
        Value::Integer(1)
    }
}

/// The deadline of `INCR key [EX s | PX ms | EXAT s | PXAT ms]`, from the arguments after the
/// key (or after the increment).
fn increment_expiry(rest: &[Bytes], now: u64, who: &str) -> Result<Option<u64>, CommandError> {
    match rest {
        [] => Ok(None),
        [opt, arg] => expiry_option(opt, arg, now, who).map(Some),
        _ => Err(CommandError::Syntax),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: Limits = Limits {
        max_value_bytes: 1 << 20,
    };

    use crate::counter::cmd;

    fn run(s: &mut CounterState, at: u64, parts: &[&str]) -> Value {
        s.apply(at, 0, &cmd(parts), &LIMITS)
    }

    #[test]
    fn only_a_read_that_expires_a_live_key_needs_the_log() {
        let mut s = CounterState::new();
        run(&mut s, 100, &["SET", "cnt:a", "1", "PX", "50"]);
        run(&mut s, 100, &["SET", "cnt:b", "1"]);
        let read = |s: &CounterState, now: u64, parts: &[&str]| {
            s.read_expires(now, 0, Kind::of(parts[0].as_bytes()).unwrap(), &cmd(parts))
        };
        assert!(!read(&s, 120, &["GET", "cnt:a"]), "still alive");
        assert!(read(&s, 200, &["GET", "cnt:a"]));
        assert!(read(&s, 200, &["MGET", "cnt:b", "cnt:a"]));
        assert!(!read(&s, 200, &["GET", "cnt:b"]), "no deadline");
        assert!(!read(&s, 200, &["GET", "cnt:none"]));
        // Once the state clock passed the deadline, the expiry is already in the log.
        run(&mut s, 200, &["INCR", "cnt:b"]);
        assert!(!read(&s, 300, &["GET", "cnt:a"]));
    }

    fn run_in(s: &mut CounterState, db: u32, parts: &[&str]) -> Value {
        s.apply(1, db, &cmd(parts), &LIMITS)
    }

    fn int(v: i64) -> Value {
        Value::Integer(v)
    }

    fn bulk(s: &str) -> Value {
        Value::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn incr_counts_and_keeps_the_ttl() {
        let mut s = CounterState::new();
        assert_eq!(
            run(&mut s, 1, &["SET", "k", "1", "PX", "1000"]),
            Value::ok()
        );
        assert_eq!(run(&mut s, 2, &["INCR", "k"]), int(2));
        assert_eq!(run(&mut s, 3, &["INCRBY", "k", "5"]), int(7));
        assert_eq!(run(&mut s, 4, &["DECRBY", "k", "2"]), int(5));
        assert_eq!(run(&mut s, 5, &["DECR", "k"]), int(4));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(1001));
        assert_eq!(run(&mut s, 6, &["SET", "s", "abc"]), Value::ok());
        assert!(matches!(run(&mut s, 7, &["INCR", "s"]), Value::Error(_)));
        assert_eq!(
            run(&mut s, 8, &["SET", "m", &i64::MAX.to_string()]),
            Value::ok()
        );
        assert!(matches!(run(&mut s, 9, &["INCR", "m"]), Value::Error(_)));
    }

    #[test]
    fn set_honours_every_option() {
        let mut s = CounterState::new();
        assert_eq!(run(&mut s, 10, &["SET", "k", "a", "NX"]), Value::ok());
        assert_eq!(run(&mut s, 10, &["SET", "k", "b", "NX"]), Value::Null);
        assert_eq!(run(&mut s, 10, &["SET", "x", "b", "XX"]), Value::Null);
        assert_eq!(run(&mut s, 10, &["SET", "k", "c", "XX", "GET"]), bulk("a"));
        assert_eq!(run(&mut s, 10, &["SET", "k", "d", "EX", "5"]), Value::ok());
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(5010));
        assert_eq!(run(&mut s, 10, &["SET", "k", "e", "KEEPTTL"]), Value::ok());
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(5010));
        assert_eq!(run(&mut s, 10, &["SET", "k", "f", "PX", "7"]), Value::ok());
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(17));
        assert_eq!(
            run(&mut s, 10, &["SET", "k", "g", "EXAT", "100"]),
            Value::ok()
        );
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(100_000));
        assert_eq!(
            run(&mut s, 10, &["SET", "k", "h", "PXAT", "900"]),
            Value::ok()
        );
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(900));
        assert_eq!(run(&mut s, 10, &["SET", "k", "i"]), Value::ok());
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), None);
        assert!(matches!(
            run(&mut s, 10, &["SET", "k", "v", "NX", "XX"]),
            Value::Error(_)
        ));
        assert!(matches!(
            run(&mut s, 10, &["SET", "k", "v", "EX", "0"]),
            Value::Error(_)
        ));
        assert!(matches!(
            run(&mut s, 10, &["SET", "k", "v", "BOGUS"]),
            Value::Error(_)
        ));
    }

    #[test]
    fn getex_getdel_append_strlen_incrbyfloat() {
        let mut s = CounterState::new();
        assert_eq!(run(&mut s, 1, &["APPEND", "k", "ab"]), int(2));
        assert_eq!(run(&mut s, 1, &["APPEND", "k", "cd"]), int(4));
        assert_eq!(run(&mut s, 1, &["STRLEN", "k"]), int(4));
        assert_eq!(run(&mut s, 1, &["GETEX", "k", "PX", "50"]), bulk("abcd"));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(51));
        assert_eq!(run(&mut s, 1, &["GETEX", "k", "PERSIST"]), bulk("abcd"));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), None);
        assert_eq!(run(&mut s, 1, &["GETDEL", "k"]), bulk("abcd"));
        assert_eq!(run(&mut s, 1, &["GETDEL", "k"]), Value::Null);
        assert_eq!(run(&mut s, 1, &["INCRBYFLOAT", "f", "1.5"]), bulk("1.5"));
        assert_eq!(run(&mut s, 1, &["INCRBYFLOAT", "f", "1"]), bulk("2.5"));
        run(&mut s, 1, &["SET", "g", "0.1"]);
        assert_eq!(run(&mut s, 1, &["INCRBYFLOAT", "g", "0.2"]), bulk("0.3"));
        let small = Limits { max_value_bytes: 3 };
        assert!(matches!(
            s.apply(1, 0, &cmd(&["APPEND", "z", "abcd"]), &small),
            Value::Error(_)
        ));
    }

    #[test]
    fn expiry_commands_match_redis() {
        let mut s = CounterState::new();
        run(&mut s, 1000, &["SET", "k", "v"]);
        assert_eq!(run(&mut s, 1000, &["TTL", "k"]), int(-1));
        assert_eq!(run(&mut s, 1000, &["TTL", "missing"]), int(-2));
        assert_eq!(run(&mut s, 1000, &["EXPIRE", "k", "10"]), int(1));
        assert_eq!(run(&mut s, 1000, &["TTL", "k"]), int(10));
        assert_eq!(run(&mut s, 1000, &["PTTL", "k"]), int(10_000));
        assert_eq!(run(&mut s, 1000, &["PEXPIRE", "k", "500"]), int(1));
        assert_eq!(run(&mut s, 1000, &["PTTL", "k"]), int(500));
        assert_eq!(run(&mut s, 1000, &["PEXPIREAT", "k", "4000"]), int(1));
        assert_eq!(run(&mut s, 1000, &["EXPIREAT", "k", "5"]), int(1));
        assert_eq!(run(&mut s, 1000, &["PERSIST", "k"]), int(1));
        assert_eq!(run(&mut s, 1000, &["PERSIST", "k"]), int(0));
        assert_eq!(run(&mut s, 1000, &["EXPIRE", "k", "-1"]), int(1));
        assert_eq!(run(&mut s, 1000, &["EXISTS", "k"]), int(0));
        assert_eq!(run(&mut s, 1000, &["EXPIRE", "k", "10"]), int(0));
        assert_eq!(run(&mut s, 1000, &["TYPE", "k"]), Value::simple("none"));
        run(&mut s, 1000, &["MSET", "a", "1", "b", "2"]);
        assert_eq!(run(&mut s, 1000, &["TYPE", "a"]), Value::simple("string"));
        assert_eq!(
            run(&mut s, 1000, &["MGET", "a", "x", "b"]),
            Value::Array(vec![bulk("1"), Value::Null, bulk("2")])
        );
        assert_eq!(run(&mut s, 1000, &["EXISTS", "a", "a", "x"]), int(2));
        assert_eq!(run(&mut s, 1000, &["DEL", "a", "b", "x"]), int(2));
        run(&mut s, 1000, &["MSET", "a", "1", "b", "2"]);
        assert_eq!(run(&mut s, 1000, &["unlink", "a", "b", "x"]), int(2));
        assert_eq!(run(&mut s, 1000, &["EXISTS", "a", "b"]), int(0));
    }

    #[test]
    fn incr_ex_sets_the_deadline_only_once() {
        let mut s = CounterState::new();
        assert_eq!(run(&mut s, 1000, &["INCR", "k", "EX", "10"]), int(1));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(11_000));
        assert_eq!(run(&mut s, 5000, &["INCR", "k", "EX", "10"]), int(2));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(11_000));
        assert_eq!(
            run(&mut s, 5000, &["INCRBY", "j", "5", "PX", "100"]),
            int(5)
        );
        assert_eq!(s.get(0, b"j").and_then(|e| e.expires_at_ms), Some(5100));
        assert_eq!(run(&mut s, 5000, &["DECR", "d", "PXAT", "9000"]), int(-1));
        assert_eq!(s.get(0, b"d").and_then(|e| e.expires_at_ms), Some(9000));
        assert_eq!(
            run(&mut s, 5000, &["DECRBY", "e", "2", "EXAT", "9"]),
            int(-2)
        );
        assert_eq!(s.get(0, b"e").and_then(|e| e.expires_at_ms), Some(9000));
        assert!(matches!(
            run(&mut s, 5000, &["INCR", "k", "EX"]),
            Value::Error(_)
        ));
        assert!(matches!(
            run(&mut s, 5000, &["INCR", "k", "KEEP", "1"]),
            Value::Error(_)
        ));
        // The window ends, and the next increment opens a new one.
        assert_eq!(run(&mut s, 11_000, &["INCR", "k", "EX", "10"]), int(1));
        assert_eq!(s.get(0, b"k").and_then(|e| e.expires_at_ms), Some(21_000));
    }

    #[test]
    fn expiry_uses_the_stamp() {
        let mut s = CounterState::new();
        run(&mut s, 0, &["SET", "k", "5", "PXAT", "2000"]);
        assert_eq!(run(&mut s, 1999, &["INCR", "k"]), int(6));
        assert_eq!(run(&mut s, 2000, &["INCR", "k"]), int(1));
    }

    #[test]
    fn the_clock_never_runs_backwards() {
        let mut s = CounterState::new();
        run(&mut s, 900, &["SET", "k", "1", "PXAT", "950"]);
        run(&mut s, 960, &["SET", "x", "1"]);
        assert_eq!(s.clock_ms(), 960);
        assert_eq!(run(&mut s, 500, &["INCR", "k"]), int(1));
        assert_eq!(s.clock_ms(), 960);
    }

    #[test]
    fn a_read_never_changes_the_state() {
        let mut s = CounterState::new();
        run(&mut s, 0, &["SET", "k", "5", "PXAT", "2000"]);
        let (len, bytes) = (s.len(), s.bytes());
        assert_eq!(s.read(5000, 0, Kind::Get, &cmd(&["GET", "k"])), Value::Null);
        assert_eq!(s.read(5000, 0, Kind::Ttl, &cmd(&["TTL", "k"])), int(-2));
        assert_eq!((s.len(), s.bytes()), (len, bytes));
        assert_eq!(run(&mut s, 1500, &["INCR", "k"]), int(6));
    }

    #[test]
    fn two_replicas_reach_the_same_state() {
        let names = [
            "INCR", "SET", "DEL", "PEXPIRE", "APPEND", "GETDEL", "INCRBY",
        ];
        let mut rng = fastrand::Rng::with_seed(7);
        let log: Vec<(u64, Command)> = (0..200)
            .map(|i| {
                let key = format!("k{}", rng.u8(0..8));
                let name = names[rng.usize(..names.len())];
                let parts: Vec<String> = match name {
                    "SET" => vec![name.into(), key, rng.u8(..).to_string()],
                    "PEXPIRE" => vec![name.into(), key, rng.u16(1..300).to_string()],
                    "APPEND" => vec![name.into(), key, "x".into()],
                    "INCRBY" => vec![name.into(), key, "3".into()],
                    _ => vec![name.into(), key],
                };
                let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
                (i * 10 + rng.u64(0..30), cmd(&refs))
            })
            .collect();
        let (mut a, mut b) = (CounterState::new(), CounterState::new());
        for (stamp, c) in &log {
            a.apply(*stamp, 0, c, &LIMITS);
        }
        for (stamp, c) in &log {
            b.apply(*stamp, 0, c, &LIMITS);
        }
        assert_eq!(a, b);
    }

    #[test]
    fn bytes_follow_the_entries() {
        let mut s = CounterState::new();
        run(&mut s, 1, &["SET", "ab", "xyz"]);
        assert_eq!(s.bytes(), 2 + 3 + ENTRY_OVERHEAD);
        run(&mut s, 1, &["APPEND", "ab", "12"]);
        assert_eq!(s.bytes(), 2 + 5 + ENTRY_OVERHEAD);
        run(&mut s, 1, &["SET", "c", "1"]);
        assert_eq!(s.bytes(), 2 + 5 + 1 + 1 + 2 * ENTRY_OVERHEAD);
        run(&mut s, 1, &["DEL", "ab"]);
        assert_eq!(s.bytes(), 2 + ENTRY_OVERHEAD);
        run(&mut s, 1, &["FLUSHALL"]);
        assert_eq!(s.bytes(), 0);
        assert!(s.is_empty());
    }

    #[test]
    fn purge_removes_keys_expired_by_its_stamp() {
        let mut s = CounterState::new();
        run(&mut s, 0, &["SET", "a", "1", "PXAT", "100"]);
        run(&mut s, 0, &["SET", "b", "1", "PXAT", "300"]);
        run(&mut s, 0, &["SET", "c", "1"]);
        assert!(s.expired_keys(200));
        assert_eq!(run(&mut s, 200, &["PURGE"]), int(1));
        assert_eq!(s.len(), 2);
        assert!(!s.expired_keys(200));
    }

    #[test]
    fn commands_are_classified_in_any_case() {
        assert_eq!(Kind::of(b"incrbyfloat"), Some(Kind::IncrByFloat));
        assert_eq!(Kind::of(b"PersisT"), Some(Kind::Persist));
        assert_eq!(Kind::of(b"HSET"), None);
        assert_eq!(Kind::of(b"INCRBYFLOATX"), None);
        assert_eq!(Kind::of(b""), None);
        assert!(Kind::Get.is_read() && !Kind::Incr.is_read());
        assert!(Kind::Del.is_shrinking() && !Kind::Set.is_shrinking());
    }

    #[test]
    fn an_unknown_command_names_itself_in_lower_case() {
        let mut s = CounterState::new();
        assert_eq!(
            run(&mut s, 1, &["HSet", "k"]),
            CommandError::UnknownCommand("hset".into(), String::new()).to_value()
        );
        assert_eq!(
            s.read(1, 0, Kind::Set, &cmd(&["Set", "k", "v"])),
            CommandError::UnknownCommand("set".into(), String::new()).to_value()
        );
    }

    #[test]
    fn counters_of_two_databases_are_separate() {
        let mut s = CounterState::new();
        run_in(&mut s, 0, &["INCR", "cnt:a"]);
        run_in(&mut s, 0, &["INCR", "cnt:a"]);
        assert_eq!(run_in(&mut s, 2, &["INCR", "cnt:a"]), int(1));
        assert_eq!(s.get(0, b"cnt:a").map(|e| &e.value[..]), Some(&b"2"[..]));
        assert_eq!(s.get(2, b"cnt:a").map(|e| &e.value[..]), Some(&b"1"[..]));
        assert_eq!(s.get(1, b"cnt:a"), None);
        assert_eq!(s.read(1, 2, Kind::Get, &cmd(&["GET", "cnt:a"])), bulk("1"));
        assert_eq!(s.databases(), [0, 2]);
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn flush_one_db_keeps_the_other_databases() {
        let mut s = CounterState::new();
        run_in(&mut s, 0, &["SET", "a", "1"]);
        run_in(&mut s, 1, &["SET", "b", "22"]);
        run_in(&mut s, 1, &["SET", "c", "3"]);
        let flush = std::str::from_utf8(FLUSH_ONE_DB).unwrap();
        assert_eq!(Kind::of(FLUSH_ONE_DB), Some(Kind::FlushOneDb));
        assert!(Kind::FlushOneDb.is_shrinking());
        assert_eq!(run_in(&mut s, 1, &[flush]), Value::ok());
        assert_eq!(s.databases(), [0]);
        assert_eq!(s.bytes(), 1 + 1 + ENTRY_OVERHEAD);
        run_in(&mut s, 3, &["SET", "d", "4"]);
        assert_eq!(run_in(&mut s, 5, &["FLUSHALL"]), Value::ok());
        assert!(s.is_empty() && s.databases().is_empty());
        assert_eq!(s.bytes(), 0);
    }

    #[test]
    fn a_database_without_keys_is_removed() {
        let mut s = CounterState::new();
        run_in(&mut s, 4, &["SET", "a", "1"]);
        run_in(&mut s, 4, &["DEL", "missing"]);
        assert_eq!(s.databases(), [4]);
        run_in(&mut s, 4, &["DEL", "a"]);
        assert!(s.databases().is_empty());
        assert!(matches!(
            run_in(&mut s, 5, &["INCRBY", "k", "x"]),
            Value::Error(_)
        ));
        assert!(s.databases().is_empty());
        run_in(&mut s, 6, &["SET", "z", "x", "PXAT", "100"]);
        run_in(&mut s, 7, &["SET", "y", "x", "PXAT", "100"]);
        run_in(&mut s, 7, &["INCR", "n"]);
        assert_eq!(s.apply(200, 0, &cmd(&["PURGE"]), &LIMITS), int(2));
        assert_eq!(s.databases(), [7]);
        assert_eq!(s.bytes(), 1 + 1 + ENTRY_OVERHEAD);
    }

    #[test]
    fn a_snapshot_keeps_the_databases() {
        let mut s = CounterState::new();
        run_in(&mut s, 0, &["SET", "k", "a"]);
        run_in(&mut s, 3, &["SET", "k", "b", "PXAT", "9000"]);
        run_in(&mut s, 3, &["INCR", "n"]);
        assert_eq!(CounterState::decode(&s.encode()), Some(s));
    }

    #[test]
    fn a_snapshot_entry_without_db_is_in_database_zero() {
        let bytes = discus_wire::encode_counter_snapshot(
            7,
            [(0, &b"k"[..], &b"v"[..], 0), (0, &b"t"[..], &b"w"[..], 50)],
        );
        let s = CounterState::decode(&bytes).unwrap();
        assert_eq!(s.databases(), [0]);
        assert_eq!(s.clock_ms(), 7);
        assert_eq!(s.get(0, b"k").map(|e| &e.value[..]), Some(&b"v"[..]));
        assert_eq!(s.get(0, b"t").and_then(|e| e.expires_at_ms), Some(50));
    }
}
