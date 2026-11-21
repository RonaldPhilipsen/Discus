//! Live heap byte count taken from the global allocator.
//!
//! Eviction needs the real heap size, and a per-entry estimate misses allocator overhead and
//! fragmentation. Any shared atomic update on every allocation costs a locked instruction, which
//! showed as a large share of the CPU profile. So each thread keeps a plain thread-local count and
//! adds it to the global counter only when it passes `FLUSH` bytes in either direction.
//!
//! A thread that exits loses its pending count, up to `FLUSH` bytes in either direction. Flushing
//! on exit needs a thread-local destructor, and a destructor is not safe inside the allocator: it
//! can run after other thread-locals are gone and can itself allocate. Tokio keeps its worker
//! threads for the whole process, and blocking threads exit rarely, so the drift stays small.

use mimalloc::MiMalloc;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering::Relaxed};
use std::thread::LocalKey;

const FLUSH: isize = 32 * 1024;

thread_local! {
    // Const-initialised with no destructor: this runs inside the allocator, so it must not allocate.
    static PENDING: Cell<isize> = const { Cell::new(0) };
}

/// A signed byte counter. Each thread holds less than `FLUSH` bytes of it back.
pub struct Counter {
    global: AtomicIsize,
}

impl Counter {
    pub const fn new() -> Counter {
        Counter {
            global: AtomicIsize::new(0),
        }
    }

    pub fn add(&self, pending: &'static LocalKey<Cell<isize>>, delta: isize) {
        let local = pending.try_with(|p| {
            let d = p.get() + delta;
            if d.abs() >= FLUSH {
                self.global.fetch_add(d, Relaxed);
                p.set(0);
            } else {
                p.set(d);
            }
        });
        if local.is_err() {
            self.global.fetch_add(delta, Relaxed);
        }
    }

    /// The global counter only. It lags the truth by less than `FLUSH` bytes per thread.
    pub fn total(&self) -> isize {
        self.global.load(Relaxed)
    }
}

impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}

static LIVE: Counter = Counter::new();
static INSTALLED: AtomicBool = AtomicBool::new(false);

/// mimalloc wrapped to count the requested size of every live block.
///
/// The requested size skips a `mi_usable_size` lookup on every call and misses only mimalloc's
/// size-class rounding.
pub struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc(layout) };
        if !p.is_null() {
            LIVE.add(&PENDING, layout.size() as isize);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc_zeroed(layout) };
        if !p.is_null() {
            LIVE.add(&PENDING, layout.size() as isize);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.add(&PENDING, -(layout.size() as isize));
        unsafe { MiMalloc.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // On failure the old block stays live, so the counter must only change on success.
        let p = unsafe { MiMalloc.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            LIVE.add(&PENDING, new_size as isize - layout.size() as isize);
        }
        p
    }
}

// libmimalloc-sys exports no constant for it. The index is the same in mimalloc v2 and v3.
const MI_OPTION_PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;

/// Marks that `Counting` is the global allocator, so `live_bytes` can be trusted.
///
/// It also makes mimalloc return freed pages to the system at once. The default delay of one
/// second lets resident memory run far past the live heap under a write burst, and the cgroup
/// limit sees resident memory.
///
/// It also turns off transparent huge pages for the process, as Valkey does by default. mimalloc
/// asks for huge pages on its arenas, and a purge of 64 KiB inside a 2 MiB huge page frees
/// nothing. Under SET churn that held 1.5 to 1.65 times the live heap resident, and 1.15 times
/// without huge pages.
pub fn install() {
    // SAFETY: mi_option_set only stores the value. mimalloc reads it on each purge.
    unsafe { libmimalloc_sys::mi_option_set(MI_OPTION_PURGE_DELAY, 0) };
    // SAFETY: PR_SET_THP_DISABLE takes no pointers. It also overrides MADV_HUGEPAGE, so it holds
    // for the arenas mimalloc mapped before main. A failure only leaves huge pages on.
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0)
    };
    INSTALLED.store(true, Relaxed);
}

pub fn installed() -> bool {
    INSTALLED.load(Relaxed)
}

pub fn live_bytes() -> u64 {
    LIVE.total().max(0) as u64
}

/// Bytes mimalloc holds committed from the OS, which is what the cgroup limit sees.
pub fn committed_bytes() -> u64 {
    let mut commit = 0usize;
    let mut unused = 0usize;
    // SAFETY: every out pointer is valid for a write of one usize.
    unsafe {
        libmimalloc_sys::mi_process_info(
            &mut unused,
            &mut unused,
            &mut unused,
            &mut unused,
            &mut unused,
            &mut commit,
            &mut unused,
            &mut unused,
        );
    }
    commit as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static PENDING: Cell<isize> = const { Cell::new(0) };
    }

    #[test]
    fn many_threads_converge_within_one_flush_each() {
        let c = std::sync::Arc::new(Counter::new());
        let threads = 8;
        let hs: Vec<_> = (0..threads)
            .map(|_| {
                let c = c.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        c.add(&PENDING, 1024)
                    }
                    for _ in 0..500 {
                        c.add(&PENDING, -1024)
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        let exact = threads * 500 * 1024;
        assert!((c.total() - exact).unsigned_abs() <= threads as usize * FLUSH as usize);
        assert!(c.total() > 0);
    }

    #[test]
    fn an_exiting_thread_loses_less_than_one_flush() {
        let c = std::sync::Arc::new(Counter::new());
        let threads = 200;
        for _ in 0..threads {
            let c = c.clone();
            std::thread::spawn(move || c.add(&PENDING, FLUSH - 1))
                .join()
                .unwrap();
        }
        assert_eq!(c.total(), 0);
        for _ in 0..threads {
            let c = c.clone();
            std::thread::spawn(move || (0..100).for_each(|_| c.add(&PENDING, 1000)))
                .join()
                .unwrap();
        }
        let exact = threads * 100 * 1000;
        assert!(c.total() <= exact);
        assert!(exact - c.total() < threads * FLUSH);
    }

    #[test]
    fn a_full_flush_reaches_the_global_at_once() {
        let c = Counter::new();
        c.add(&PENDING, FLUSH);
        assert_eq!(c.total(), FLUSH);
        c.add(&PENDING, -FLUSH);
        assert_eq!(c.total(), 0);
    }
}
