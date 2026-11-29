//! Eviction against the container memory limit.
//!
//! The budget counts live heap bytes, as Valkey's `maxmemory` does. The kernel kills the process
//! on what the cgroup charges: resident pages, which under write churn run 1.4 to 1.6 times the
//! live heap, and kernel memory such as socket buffers. So a thread reads that charge every
//! `PERIOD` and lowers the budget by what is over the target share of the limit. It evicts down
//! to the lowered budget itself, so a client write does not pay for a large eviction step.
//!
//! The write path reads the lowered budget with one relaxed atomic load, so it costs the same as
//! a fixed budget.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use crate::node::Node;

const PERIOD: Duration = Duration::from_millis(100);

/// Eviction time per period, at most. The rest waits for the next period, and the writes evict
/// what is still over in their own reserve.
const EVICT_SLICE: Duration = Duration::from_millis(20);

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// The cgroup (v2) whose memory limit applies to this process.
#[derive(Debug, Clone)]
pub struct Cgroup {
    stat: PathBuf,
    limit: u64,
}

impl Cgroup {
    /// The nearest cgroup of this process, itself or an ancestor, that has a memory limit.
    /// `None` without cgroup v2 or without a limit.
    pub fn discover() -> Option<Cgroup> {
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = own.lines().find_map(|l| l.strip_prefix("0::"))?;
        Cgroup::nearest(Path::new(CGROUP_ROOT), rel)
    }

    fn nearest(root: &Path, rel: &str) -> Option<Cgroup> {
        let mut dir = root.join(rel.trim_start_matches('/'));
        loop {
            if let Some(limit) = std::fs::read_to_string(dir.join("memory.max"))
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
            {
                return Some(Cgroup {
                    stat: dir.join("memory.stat"),
                    limit,
                });
            }
            if dir == root || !dir.pop() {
                return None;
            }
        }
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The charge that reclaim cannot free, in bytes. `None` when `memory.stat` is unreadable.
    pub fn charged(&self) -> Option<u64> {
        parse_charged(&std::fs::read_to_string(&self.stat).ok()?)
    }
}

/// Anonymous, kernel, and socket memory from a cgroup `memory.stat`. Page cache is left out:
/// the kernel reclaims it before an OOM kill. Kernels before 5.18 have no `kernel` line, so its
/// parts are summed instead.
pub fn parse_charged(stat: &str) -> Option<u64> {
    let field = |name: &str| {
        stat.lines().find_map(|l| {
            let (k, v) = l.split_once(' ')?;
            (k == name).then(|| v.trim().parse::<u64>().ok()).flatten()
        })
    };
    let kernel = field("kernel").unwrap_or_else(|| {
        ["kernel_stack", "pagetables", "percpu", "slab"]
            .iter()
            .filter_map(|n| field(n))
            .sum()
    });
    Some(field("anon")? + field("sock").unwrap_or(0) + kernel)
}

/// The budget that brings the charge to `target`: the live bytes plus what is left below the
/// target, or minus what is over it. Never below `floor`, because freed heap does not always
/// leave the resident set, and the cut must not go on until the store is empty.
pub fn cap(live: u64, charged: u64, target: u64, floor: u64) -> u64 {
    let cap = if charged > target {
        live.saturating_sub(charged - target)
    } else {
        live.saturating_add(target - charged)
    };
    cap.max(floor)
}

/// Start the thread that keeps the charge below `--memory-limit-percent` of the limit. It does
/// nothing without a cgroup limit or without a live heap count.
pub fn spawn(node: &Arc<Node>, stop: CancellationToken) {
    if !crate::alloc::installed() {
        return;
    }
    let Some(cgroup) = Cgroup::discover() else {
        return;
    };
    let target = cgroup.limit() / 100 * node.config.memory_limit_percent;
    let floor = node.config.max_memory / 2;
    tracing::info!(
        limit = cgroup.limit(),
        target,
        "evicting against the container memory limit"
    );
    let node = Arc::downgrade(node);
    let spawned = std::thread::Builder::new()
        .name("discus-memory".into())
        .spawn(move || {
            while !stop.is_cancelled() {
                std::thread::sleep(PERIOD);
                let Some(node) = node.upgrade() else {
                    return;
                };
                let Some(charged) = cgroup.charged() else {
                    continue;
                };
                let store = &node.store;
                let budget = cap(store.used_memory(), charged, target, floor);
                let start = Instant::now();
                while store.used_memory() > budget
                    && start.elapsed() < EVICT_SLICE
                    && store.evict_one()
                {}
                store.set_budget_cap(budget);
            }
        });
    if let Err(e) = spawned {
        tracing::warn!(error = %e, "no memory limit thread, the budget alone gates writes");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_charge_is_anon_kernel_and_sock() {
        let stat = "anon 1000\nfile 5000\nkernel 200\nkernel_stack 50\nsock 30\nshmem 7\n";
        assert_eq!(parse_charged(stat), Some(1230));
    }

    #[test]
    fn an_old_kernel_sums_the_kernel_parts() {
        let stat = "anon 1000\nfile 5000\nkernel_stack 50\npagetables 20\npercpu 5\nslab 100\n";
        assert_eq!(parse_charged(stat), Some(1175));
    }

    #[test]
    fn a_stat_without_anon_gives_nothing() {
        assert_eq!(parse_charged("file 5000\n"), None);
    }

    #[test]
    fn the_cap_follows_the_room_below_the_target() {
        assert_eq!(cap(300, 400, 435, 100), 335);
        assert_eq!(cap(300, 480, 435, 100), 255);
        assert_eq!(cap(300, 900, 435, 100), 100);
    }

    #[test]
    fn the_nearest_limit_is_found_up_the_tree() {
        let root = tempfile::tempdir().unwrap();
        let leaf = root.path().join("pod/container");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(leaf.join("memory.max"), "max\n").unwrap();
        std::fs::write(root.path().join("pod/memory.max"), "536870912\n").unwrap();
        let cg = Cgroup::nearest(root.path(), "/pod/container").unwrap();
        assert_eq!(cg.limit(), 536_870_912);
        assert_eq!(cg.stat, root.path().join("pod/memory.stat"));
        assert!(Cgroup::nearest(&root.path().join("pod/container"), "/").is_none());
    }
}
