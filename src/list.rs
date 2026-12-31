use core::cell::UnsafeCell;
use core::fmt;
use core::marker::PhantomData;
use core::ptr::NonNull;
use core::sync::atomic::Ordering;

use alloc::sync::Arc;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::header::{Header, HeaderWithMetadata};
use crate::state::*;
use crate::Builder;

/// A list of the tasks created by its [`builder()`]s that still exist.
///
/// An executor can't otherwise enumerate its tasks: a task that isn't scheduled is only reachable
/// through its [`Waker`]s, wherever they ended up. A `TaskList` links each task into an intrusive
/// list for as long as it exists, so the tasks themselves are the only storage it needs.
///
/// A task joins the list when it is spawned. It leaves once the future or its output has been
/// dropped and the [`Runnable`], the [`Task`] and all [`Waker`]s are gone, which is just before
/// its metadata gets dropped.
///
/// Cloning a `TaskList` gives another handle to the same list. All handles have the same `M`,
/// lifetimes included:
///
/// ```compile_fail
/// use async_task::TaskList;
///
/// fn shorten<'a>(list: TaskList<&'static str>) -> TaskList<&'a str> {
///     list
/// }
///
/// shorten(TaskList::new());
/// ```
///
/// Spawning a task into the list and destroying one both take the list's lock.
///
/// [`builder()`]: TaskList::builder()
/// [`Runnable`]: crate::Runnable
/// [`Task`]: crate::Task
/// [`Waker`]: core::task::Waker
///
/// # Examples
///
/// ```
/// use async_task::TaskList;
///
/// let list = TaskList::new();
/// let (runnable, task) = list.builder("worker").spawn(|_| async {}, |_| {});
///
/// let mut names = Vec::new();
/// list.for_each(|task| {
///     assert!(task.is_scheduled());
///     names.push(*task.metadata());
/// });
/// assert_eq!(names, ["worker"]);
///
/// runnable.run();
/// drop(task);
/// list.for_each(|_| unreachable!());
/// ```
pub struct TaskList<M = ()> {
    inner: Arc<ListInner>,

    /// The list hands out `&M` for the metadata its builders took. It is invariant in `M` so
    /// that a handle with a shorter-lived `M` can't put metadata into a list that another handle
    /// reads with a longer-lived one.
    _marker: PhantomData<fn(M) -> M>,
}

// SAFETY: The list only gives shared access to the metadata of its tasks, and never drops it.
// Everything else it touches is guarded by its lock or atomic.
unsafe impl<M: Sync> Send for TaskList<M> {}
unsafe impl<M: Sync> Sync for TaskList<M> {}

impl<M> TaskList<M> {
    /// Creates an empty list.
    pub fn new() -> Self {
        TaskList {
            inner: Arc::new(ListInner {
                ends: Mutex::new(Ends {
                    head: None,
                    tail: None,
                }),
            }),
            _marker: PhantomData,
        }
    }

    /// Creates a builder whose task joins this list.
    ///
    /// The metadata has to be chosen here because the list needs to know its type. For a
    /// `TaskList<()>`, [`Builder::metadata()`] replaces it and returns a builder whose task
    /// doesn't join the list.
    pub fn builder(&self, metadata: M) -> Builder<M> {
        Builder {
            metadata,
            #[cfg(feature = "std")]
            propagate_panic: false,
            list: Some(self.inner.clone()),
        }
    }

    /// Calls `f` for each task in the list, in the order they were spawned.
    ///
    /// This holds the list's lock while it runs, and so does anything that spawns a task into
    /// this list or destroys one of its tasks. `f` must not do either, or it deadlocks or panics.
    /// A task can be destroyed by dropping, running, waking or canceling it through a
    /// [`Runnable`], [`Task`], [`Waker`] or [`WeakWaker`]. For the same reason, `f` must not wait
    /// for a lock that another thread holds while it does one of these.
    ///
    /// [`WeakWaker`]: crate::WeakWaker
    ///
    /// [`Runnable`]: crate::Runnable
    /// [`Task`]: crate::Task
    /// [`Waker`]: core::task::Waker
    pub fn for_each(&self, mut f: impl FnMut(ListedTask<'_, M>)) {
        let ends = self.inner.lock();
        let mut next = ends.head;
        while let Some(header) = next {
            // SAFETY: A task stays allocated, and keeps its metadata, until it has unlinked
            // itself, which needs the lock we hold. Every task in this list was created by
            // `builder()`, so its metadata is an `M`.
            unsafe {
                next = (*Links::pointers(header)).next;
                f(ListedTask {
                    state: (*header.as_ptr()).state.load(Ordering::Acquire),
                    metadata: &(*(header.as_ptr() as *const HeaderWithMetadata<M>)).metadata,
                });
            }
        }
    }
}

impl<M> Clone for TaskList<M> {
    fn clone(&self) -> Self {
        TaskList {
            inner: self.inner.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M> Default for TaskList<M> {
    fn default() -> Self {
        TaskList::new()
    }
}

impl<M> fmt::Debug for TaskList<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskList").finish_non_exhaustive()
    }
}

/// A task in a [`TaskList`], as seen by [`TaskList::for_each()`].
///
/// The task can change state on other threads at any time, so this describes the moment the list
/// reached it.
pub struct ListedTask<'a, M> {
    /// The state of the task when the list reached it.
    state: usize,

    /// The metadata of the task.
    metadata: &'a M,
}

impl<'a, M> ListedTask<'a, M> {
    /// The metadata of the task.
    pub fn metadata(&self) -> &'a M {
        self.metadata
    }

    /// Whether the task was scheduled: its [`Runnable`] existed or was about to, or the task had
    /// been woken while it ran and would be scheduled again after that poll.
    ///
    /// [`Runnable`]: crate::Runnable
    pub fn is_scheduled(&self) -> bool {
        self.state & SCHEDULED != 0
    }

    /// Whether the future of the task was being polled.
    pub fn is_running(&self) -> bool {
        self.state & RUNNING != 0
    }

    /// Whether the task had completed or been canceled, which includes a task whose poll
    /// panicked.
    ///
    /// Such a task stays in the list while something still refers to it. A canceled task may also
    /// be scheduled or running, because its future is only dropped when the [`Runnable`] is run or
    /// dropped, or when the current poll returns.
    ///
    /// [`Runnable`]: crate::Runnable
    pub fn is_finished(&self) -> bool {
        self.state & (COMPLETED | CLOSED) != 0
    }
}

impl<M: fmt::Debug> fmt::Debug for ListedTask<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListedTask")
            .field("scheduled", &self.is_scheduled())
            .field("running", &self.is_running())
            .field("finished", &self.is_finished())
            .field("metadata", self.metadata)
            .finish()
    }
}

/// The part of a [`TaskList`] that its handles and its tasks share.
pub(crate) struct ListInner {
    ends: Mutex<Ends>,
}

/// The first and the last task of a list.
struct Ends {
    head: Option<NonNull<Header>>,
    tail: Option<NonNull<Header>>,
}

// SAFETY: The pointers are only followed while holding the lock that guards them, and only to
// read what any thread may read: the state of a task, and its metadata as far as `TaskList` is
// `Send` and `Sync`.
unsafe impl Send for ListInner {}
unsafe impl Sync for ListInner {}

impl ListInner {
    fn lock(&self) -> MutexGuard<'_, Ends> {
        // A panic in the callback of `for_each()` poisons the lock, but nothing is being modified
        // at that point.
        self.ends.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for ListInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskList").finish_non_exhaustive()
    }
}

/// The place of a task in a [`TaskList`], stored in its header.
pub(crate) struct Links {
    /// The list the task is in, until the task gets destroyed.
    list: Option<Arc<ListInner>>,

    /// The neighbors of the task, guarded by the lock of `list`.
    pointers: UnsafeCell<Pointers>,
}

struct Pointers {
    prev: Option<NonNull<Header>>,
    next: Option<NonNull<Header>>,
}

impl Links {
    /// Creates the links of a task that `link()` then adds to `list`.
    pub(crate) fn new(list: Option<Arc<ListInner>>) -> Self {
        Links {
            list,
            pointers: UnsafeCell::new(Pointers {
                prev: None,
                next: None,
            }),
        }
    }

    /// Returns the neighbors of a task.
    ///
    /// # Safety
    ///
    /// The task must be allocated. Reading or writing through the result needs the lock of the
    /// list the task is in.
    unsafe fn pointers(header: NonNull<Header>) -> *mut Pointers {
        (*header.as_ptr()).links.pointers.get()
    }

    /// Adds a task to the end of the list its builder named, if any.
    ///
    /// # Safety
    ///
    /// The header and the metadata of the task must have been written, and this must be the only
    /// call for this task.
    pub(crate) unsafe fn link(header: NonNull<Header>) {
        let list = match &(*header.as_ptr()).links.list {
            Some(list) => list,
            None => return,
        };
        let mut ends = list.lock();
        (*Links::pointers(header)).prev = ends.tail;
        match ends.tail {
            Some(tail) => (*Links::pointers(tail)).next = Some(header),
            None => ends.head = Some(header),
        }
        ends.tail = Some(header);
    }

    /// Removes a task from its list, if it is in one.
    ///
    /// Once this returns, the list no longer reaches the task, so its metadata can be dropped.
    ///
    /// # Safety
    ///
    /// The task must be allocated and about to be destroyed, and this must be the only call for
    /// this task.
    pub(crate) unsafe fn unlink(header: NonNull<Header>) {
        // Only `link()` and this function access the field, and both are done with it by the time
        // another thread can reach the task through a `WeakWaker`, which is all that may remain.
        let list = match (*core::ptr::addr_of_mut!((*header.as_ptr()).links.list)).take() {
            Some(list) => list,
            None => return,
        };
        let mut ends = list.lock();
        let Pointers { prev, next } = *Links::pointers(header);
        match prev {
            Some(prev) => (*Links::pointers(prev)).next = next,
            None => ends.head = next,
        }
        match next {
            Some(next) => (*Links::pointers(next)).prev = prev,
            None => ends.tail = prev,
        }
    }
}
