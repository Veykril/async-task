use core::fmt;
use core::ptr::NonNull;
use core::sync::atomic::Ordering;
use core::task::{RawWaker, Waker};

use crate::header::Header;
use crate::raw::drop_weak;
use crate::state::*;
use crate::task::set_canceled;
use crate::utils::abort;

/// A waker that doesn't keep its task alive.
///
/// When a detached task isn't scheduled, only its [`Waker`]s keep it alive. An executor that holds
/// on to a [`Waker`] therefore keeps the task around even if nothing else can ever wake it. A
/// `WeakWaker` lets the executor reach the task for as long as it exists without affecting when it
/// gets dropped.
///
/// This is useful for canceling the remaining tasks when an executor shuts down: [`cancel()`] each
/// of them, then run or drop the [`Runnable`]s this schedules.
///
/// A `WeakWaker` doesn't keep the future, its output, the metadata, or the schedule function alive,
/// but the memory they were stored in is only freed once all `WeakWaker`s are dropped.
///
/// Created by [`Runnable::weak_waker()`].
///
/// [`cancel()`]: WeakWaker::cancel()
/// [`Runnable`]: crate::Runnable
/// [`Runnable::weak_waker()`]: crate::Runnable::weak_waker
///
/// # Examples
///
/// ```
/// use smol::future;
///
/// // A function that schedules the task when it gets woken up.
/// let (s, r) = flume::unbounded();
/// let schedule = move |runnable| s.send(runnable).unwrap();
///
/// // Create a task that never completes by itself and run it.
/// let (runnable, task) = async_task::spawn(future::pending::<()>(), schedule);
/// let weak = runnable.weak_waker();
/// runnable.run();
///
/// // Cancel the task, then let the executor drop its future.
/// weak.cancel();
/// r.recv().unwrap().run();
///
/// assert!(weak.upgrade().is_none());
/// assert_eq!(future::block_on(task.fallible()), None);
/// ```
pub struct WeakWaker {
    /// A pointer to the heap-allocated task, which may have been destroyed already.
    ptr: NonNull<()>,
}

// SAFETY: A `WeakWaker` only accesses the atomics and the vtable reference in the header. Dropping
// it may free the task's memory, but never drops the values that were stored inside. The `Waker`s
// it creates have the same requirements as those returned by `Runnable::waker()`.
unsafe impl Send for WeakWaker {}
unsafe impl Sync for WeakWaker {}

impl WeakWaker {
    /// Creates a new weak reference to a task.
    ///
    /// # Safety
    ///
    /// The task must be kept allocated during this call by a `Runnable`, `Waker`, `Task` or another
    /// `WeakWaker`.
    pub(crate) unsafe fn from_task(ptr: NonNull<()>) -> Self {
        let header = ptr.as_ptr() as *const Header;

        // Relaxed ordering is enough for the same reason as in `Header::clone_waker()`.
        let weak = (*header).weak.fetch_add(1, Ordering::Relaxed);

        // If the weak count overflowed, abort.
        if weak > i32::MAX as u32 {
            abort();
        }

        WeakWaker { ptr }
    }

    /// Returns a [`Waker`] for the task if it can still be woken.
    ///
    /// Returns [`None`] if the task has completed, has been canceled, or has been dropped because
    /// nothing could wake it anymore.
    ///
    /// The returned [`Waker`] keeps the task alive like any other. If it turns out to be the last
    /// reference to a detached task, dropping it schedules the task one more time so that the
    /// executor drops the future.
    pub fn upgrade(&self) -> Option<Waker> {
        let ptr = self.ptr.as_ptr() as *const ();
        let header = ptr as *const Header;

        // SAFETY: This weak reference keeps the header allocated.
        unsafe {
            let mut state = (*header).state.load(Ordering::Acquire);

            loop {
                // If the task is completed or closed, it can't be woken up.
                if state & (COMPLETED | CLOSED) != 0 {
                    return None;
                }

                // If there are no references left, another thread is about to close the task. It
                // overwrites the state while doing so, so we must not modify it.
                if state & (!(REFERENCE - 1) | TASK) == 0 {
                    return None;
                }

                // If the reference count overflowed, abort.
                if state > isize::MAX as usize {
                    abort();
                }

                // Increment the reference count.
                match (*header).state.compare_exchange_weak(
                    state,
                    state + REFERENCE,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Some(Waker::from_raw(RawWaker::new(
                            ptr,
                            (*header).vtable.raw_waker_vtable,
                        )));
                    }
                    Err(s) => state = s,
                }
            }
        }
    }

    /// Cancels the task, even if it was detached.
    ///
    /// Like dropping the [`Task`], this closes the task and schedules it one last time, unless it
    /// is already scheduled or running. The executor then drops the future without polling it when
    /// it runs or drops the [`Runnable`]. A task that is being polled is dropped after that poll.
    ///
    /// Does nothing if the task has completed or was already canceled.
    ///
    /// This can call the schedule function on the current thread. For a task created by
    /// [`spawn_unchecked()`] whose schedule function isn't [`Send`] and [`Sync`], only call this on
    /// the original thread.
    ///
    /// [`spawn_unchecked()`]: crate::spawn_unchecked()
    /// [`Task`]: crate::Task
    /// [`Runnable`]: crate::Runnable
    pub fn cancel(&self) {
        // Canceling schedules the task, so it needs a reference to the task that is still alive.
        if let Some(_waker) = self.upgrade() {
            set_canceled(self.ptr.as_ptr());
        }
    }
}

impl Clone for WeakWaker {
    fn clone(&self) -> Self {
        // SAFETY: `self` keeps the task allocated.
        unsafe { WeakWaker::from_task(self.ptr) }
    }
}

impl Drop for WeakWaker {
    fn drop(&mut self) {
        // SAFETY: `self` owns a weak reference and doesn't use it after this.
        unsafe { drop_weak(self.ptr.as_ptr()) }
    }
}

impl fmt::Debug for WeakWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WeakWaker").finish_non_exhaustive()
    }
}
