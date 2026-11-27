//! Zero-dependency, runtime-agnostic completion signals and `Future` primitives.
//!
//! Built strictly in `#![no_std]` + `#![forbid(unsafe_code)]` atop [`SpinMutex`]
//! so async executors (`tokio`, `smol`, `embassy`, `wasm32`, or custom wakers) and
//! synchronous callers (`thread::park`/`unpark`) share the exact same wakeup path.

use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use no_std_tool::sync::{SpinMutex, SpinMutexGuard};

struct SignalInner<T> {
    result: Option<T>,
    waker: Option<Waker>,
    #[cfg(feature = "std")]
    waiter: Option<std::thread::Thread>,
}

/// One-shot thread-safe completion cell waking either an async [`Waker`] or a parked thread.
pub struct CompletionSignal<T> {
    inner: SpinMutex<SignalInner<T>>,
}

impl<T> Default for CompletionSignal<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> CompletionSignal<T> {
    /// Creates an incomplete signal with no registered waker or result.
    pub const fn new() -> Self {
        Self {
            inner: SpinMutex::new(SignalInner {
                result: None,
                waker: None,
                #[cfg(feature = "std")]
                waiter: None,
            }),
        }
    }

    fn lock_inner(&self) -> SpinMutexGuard<'_, SignalInner<T>> {
        loop {
            if let Ok(guard) = self.inner.lock() {
                return guard;
            }
            #[cfg(feature = "std")]
            std::thread::yield_now();
        }
    }

    /// Returns `true` if a completion value is currently stored.
    pub fn is_done(&self) -> bool {
        self.inner
            .lock()
            .map(|g| g.result.is_some())
            .unwrap_or(false)
    }

    /// Stores `value` and wakes any registered async [`Waker`] or parked [`std::thread::Thread`].
    ///
    /// Idempotent: if already completed, leaves the first result untouched.
    pub fn complete(&self, value: T) {
        let mut guard = self.lock_inner();
        if guard.result.is_some() {
            return;
        }
        guard.result = Some(value);
        let waker = guard.waker.take();
        #[cfg(feature = "std")]
        let waiter = guard.waiter.take();
        // Release spinlock BEFORE waking/unparking to prevent lock-order inversion
        // or re-entrant poll deadlocks on single-threaded executors.
        drop(guard);

        if let Some(w) = waker {
            w.wake();
        }
        #[cfg(feature = "std")]
        if let Some(t) = waiter {
            t.unpark();
        }
    }

    /// Polls for completion, registering `cx.waker()` when still pending.
    pub fn poll_take(&self, cx: &mut Context<'_>) -> Poll<T> {
        let mut guard = self.lock_inner();
        if let Some(val) = guard.result.take() {
            return Poll::Ready(val);
        }
        match &guard.waker {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            _ => guard.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    /// Parks the current OS thread cleanly until [`CompletionSignal::complete`] delivers a value.
    #[cfg(feature = "std")]
    pub fn wait(&self) -> T {
        loop {
            let mut guard = self.lock_inner();
            if let Some(val) = guard.result.take() {
                return val;
            }
            guard.waiter = Some(std::thread::current());
            drop(guard);
            std::thread::park();
        }
    }
}

impl<T> fmt::Debug for CompletionSignal<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompletionSignal")
            .field("done", &self.is_done())
            .finish()
    }
}

enum FutureState<T> {
    Ready(Option<T>),
    Pending(Arc<CompletionSignal<T>>),
    Done,
}

/// Runtime-agnostic `Future` resolving when a partition command completes durably.
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct CompletionFuture<T> {
    state: FutureState<T>,
}

impl<T> CompletionFuture<T> {
    /// Creates an immediately-ready future holding `value`.
    pub fn ready(value: T) -> Self {
        Self {
            state: FutureState::Ready(Some(value)),
        }
    }

    /// Creates a pending future backed by `signal`.
    pub fn pending(signal: Arc<CompletionSignal<T>>) -> Self {
        Self {
            state: FutureState::Pending(signal),
        }
    }
}

impl<T> Unpin for CompletionFuture<T> {}

impl<T> Future for CompletionFuture<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.state {
            FutureState::Ready(opt) => {
                let val = opt
                    .take()
                    .expect("CompletionFuture polled after completion");
                self.state = FutureState::Done;
                Poll::Ready(val)
            }
            FutureState::Pending(sig) => match sig.poll_take(cx) {
                Poll::Ready(val) => {
                    self.state = FutureState::Done;
                    Poll::Ready(val)
                }
                Poll::Pending => Poll::Pending,
            },
            FutureState::Done => panic!("CompletionFuture polled after completion"),
        }
    }
}
