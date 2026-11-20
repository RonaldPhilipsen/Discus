//! Live heap byte count taken from the global allocator.
//!
//! Eviction needs the real heap size, and a per-entry estimate misses allocator overhead and
//! fragmentation. A shared atomic on every allocation would bounce one cache line between all
//! cores, so each thread adds to its own padded stripe and moves the sum to the global counter
//! only after it passes `FLUSH` bytes.

use crossbeam_utils::CachePadded;
use mimalloc::MiMalloc;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed};

const STRIPES: usize = 64;
const FLUSH: isize = 32 * 1024;

thread_local! {
    // Const-initialised with no destructor: this runs inside the allocator, so it must not allocate.
    static STRIPE_IDX: Cell<usize> = const { Cell::new(usize::MAX) };
}

static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0);

fn stripe_index() -> usize {
    // `try_with` fails while the thread's TLS is torn down; any fixed stripe is correct then.
    STRIPE_IDX
        .try_with(|c| {
            let mut i = c.get();
            if i == usize::MAX {
                i = NEXT_STRIPE.fetch_add(1, Relaxed) % STRIPES;
                c.set(i);
            }
            i
        })
        .unwrap_or(0)
}

/// A signed byte counter whose updates rarely touch shared memory.
pub struct Stripes {
    global: AtomicIsize,
    stripes: [CachePadded<AtomicIsize>; STRIPES],
}

impl Stripes {
    pub const fn new() -> Stripes {
        Stripes {
            global: AtomicIsize::new(0),
            stripes: [const { CachePadded::new(AtomicIsize::new(0)) }; STRIPES],
        }
    }

    pub fn add(&self, delta: isize) {
        let stripe = &self.stripes[stripe_index()];
        let d = stripe.fetch_add(delta, Relaxed) + delta;
        if d.abs() >= FLUSH {
            // Threads sharing a stripe may both reach here; swap hands each byte to exactly one of them.
            self.global.fetch_add(stripe.swap(0, Relaxed), Relaxed);
        }
    }

    /// The global counter only. It lags the truth by less than `STRIPES * FLUSH` bytes.
    pub fn total(&self) -> isize {
        self.global.load(Relaxed)
    }

    pub fn exact(&self) -> isize {
        self.stripes
            .iter()
            .fold(self.total(), |acc, s| acc + s.load(Relaxed))
    }
}

impl Default for Stripes {
    fn default() -> Self {
        Self::new()
    }
}

static LIVE: Stripes = Stripes::new();
static INSTALLED: AtomicBool = AtomicBool::new(false);

/// mimalloc wrapped to count the usable size of every live block.
pub struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc(layout) };
        if !p.is_null() {
            LIVE.add(unsafe { MiMalloc.usable_size(p) } as isize);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { MiMalloc.alloc_zeroed(layout) };
        if !p.is_null() {
            LIVE.add(unsafe { MiMalloc.usable_size(p) } as isize);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // The size must be read before the block is freed.
        LIVE.add(-(unsafe { MiMalloc.usable_size(ptr) } as isize));
        unsafe { MiMalloc.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // On failure the old block stays live, so the counter must only change on success.
        let old = unsafe { MiMalloc.usable_size(ptr) } as isize;
        let p = unsafe { MiMalloc.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            LIVE.add(unsafe { MiMalloc.usable_size(p) } as isize - old);
        }
        p
    }
}

/// Marks that `Counting` is the global allocator, so `live_bytes` can be trusted.
pub fn install() {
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

    #[test]
    fn totals_match_after_many_threads() {
        let s = std::sync::Arc::new(Stripes::new());
        let hs: Vec<_> = (0..8)
            .map(|_| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        s.add(1024)
                    }
                    for _ in 0..500 {
                        s.add(-1024)
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        assert_eq!(s.exact(), 8 * 500 * 1024);
        assert!((s.total() - s.exact()).unsigned_abs() <= STRIPES * FLUSH as usize);
    }

    #[test]
    fn exiting_threads_do_not_drift() {
        let s = std::sync::Arc::new(Stripes::new());
        for _ in 0..200 {
            let s = s.clone();
            std::thread::spawn(move || s.add(1000)).join().unwrap();
        }
        assert_eq!(s.exact(), 200_000);
    }
}
