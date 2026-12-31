use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::task::{Context, Poll};

use async_task::{Builder, RunKind, Runnable, Task};
use smol::future;

/// What happened to a task, in order.
#[derive(Default)]
struct Log(Mutex<Vec<&'static str>>);

impl Log {
    fn push(&self, event: &'static str) {
        self.0.lock().unwrap().push(event);
    }

    fn take(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// A future that logs its polls and its drop, and completes on the second poll.
struct Logged {
    log: &'static Log,
    polled: bool,
    panic: bool,
}

impl Future for Logged {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.log.push("poll");
        if self.panic {
            panic!("poll panics");
        }
        if std::mem::replace(&mut self.polled, true) {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl Drop for Logged {
    fn drop(&mut self) {
        self.log.push("drop");
    }
}

struct Parts {
    log: &'static Log,
    runnable: Runnable<&'static Log>,
    task: Task<(), &'static Log>,
    queue: flume::Receiver<Runnable<&'static Log>>,
}

fn logged(builder: Builder<()>, panic: bool) -> Parts {
    let log: &'static Log = Box::leak(Box::default());
    let (schedule, queue) = flume::unbounded();
    let (runnable, task) = builder.metadata(log).spawn(
        move |_| Logged {
            log,
            polled: false,
            panic,
        },
        move |runnable| schedule.send(runnable).unwrap(),
    );
    Parts {
        log,
        runnable,
        task,
        queue,
    }
}

fn run_logged(runnable: Runnable<&'static Log>) -> bool {
    runnable.run_with(
        |log, kind| {
            log.push(match kind {
                RunKind::Poll => "before poll",
                RunKind::Cancel => "before cancel",
            });
            7
        },
        |log, value| {
            assert_eq!(value, 7);
            log.push("after");
        },
    )
}

#[test]
fn hooks_surround_each_poll() {
    let parts = logged(Builder::new(), false);

    assert!(run_logged(parts.runnable));
    assert_eq!(parts.log.take(), ["before poll", "poll", "after"]);

    // The future is dropped once it has completed.
    assert!(!run_logged(parts.queue.recv().unwrap()));
    assert_eq!(parts.log.take(), ["before poll", "poll", "drop", "after"]);
    future::block_on(parts.task);
}

#[test]
fn hooks_surround_the_drop_of_a_canceled_future() {
    let parts = logged(Builder::new(), false);
    drop(parts.task);

    assert!(!run_logged(parts.runnable));
    assert_eq!(parts.log.take(), ["before cancel", "drop", "after"]);
}

#[test]
fn after_follows_the_drop_of_a_future_canceled_during_its_poll() {
    let log: &'static Log = Box::leak(Box::default());
    let (cancel, canceled) = flume::bounded::<Task<(), &'static Log>>(1);
    let (runnable, task) = Builder::new().metadata(log).spawn(
        move |_| {
            let inner = Logged {
                log,
                polled: false,
                panic: false,
            };
            async move {
                // Dropping the `Task` cancels the task this future belongs to.
                drop(canceled.recv().unwrap());
                inner.await
            }
        },
        |_| {},
    );
    cancel.send(task).unwrap();

    assert!(!run_logged(runnable));
    assert_eq!(log.take(), ["before poll", "poll", "drop", "after"]);
}

#[test]
fn panicking_before_still_drops_a_canceled_future() {
    let parts = logged(Builder::new(), false);
    let task = parts.task.fallible();
    let mut task = Box::pin(task);
    assert!(future::block_on(future::poll_once(&mut task)).is_none());
    drop(task);

    let run = || {
        parts
            .runnable
            .run_with(|_, _| panic!("before panics"), |_, ()| {})
    };
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(parts.log.take(), ["drop"]);
}

#[test]
fn panicking_after_still_finishes_a_canceled_task() {
    let parts = logged(Builder::new(), false);
    // Canceling takes effect with the first poll, which also registers the awaiter.
    let mut cancel = Box::pin(parts.task.cancel());
    assert!(future::block_on(future::poll_once(&mut cancel)).is_none());

    let run = || {
        parts
            .runnable
            .run_with(|_, _| {}, |_, ()| panic!("after panics"))
    };
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(parts.log.take(), ["drop"]);
    // The awaiter of the cancellation is notified, so this returns.
    assert_eq!(future::block_on(cancel), None);
}

#[test]
fn panicking_poll_skips_after() {
    let parts = logged(Builder::new(), true);

    assert!(catch_unwind(AssertUnwindSafe(|| run_logged(parts.runnable))).is_err());
    assert_eq!(parts.log.take(), ["before poll", "poll", "drop"]);
}

#[test]
fn caught_poll_panic_still_calls_after() {
    let parts = logged(Builder::new().propagate_panic(true), true);

    assert!(!run_logged(parts.runnable));
    assert_eq!(parts.log.take(), ["before poll", "poll", "drop", "after"]);
}

#[test]
fn panicking_before_cancels_the_task_without_polling() {
    let parts = logged(Builder::new().propagate_panic(true), false);

    let run = || {
        parts
            .runnable
            .run_with(|_, _| panic!("before panics"), |_, ()| {})
    };
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(parts.log.take(), ["drop"]);
    assert_eq!(future::block_on(parts.task.fallible()), None);
}

#[test]
fn panicking_after_cancels_the_task() {
    let parts = logged(Builder::new(), false);

    let run = || {
        parts
            .runnable
            .run_with(|_, _| {}, |_, ()| panic!("after panics"))
    };
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(parts.log.take(), ["poll", "drop"]);
    // The poll woke the task, but a canceled task isn't scheduled again.
    assert!(parts.queue.try_recv().is_err());
    assert_eq!(future::block_on(parts.task.fallible()), None);
}

#[test]
fn panicking_after_drops_a_finished_output() {
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    struct Output;
    impl Drop for Output {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }

    let (runnable, task) = async_task::spawn(async { Output }, |_| {});
    let run = || runnable.run_with(|_, _| {}, |_, ()| panic!("after panics"));
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());

    assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    assert!(future::block_on(task.fallible()).is_none());
}

#[test]
fn metadata_is_alive_in_after_for_a_detached_task_that_completes() {
    let (runnable, task) = Builder::new()
        .metadata(String::from("metadata"))
        .spawn(|_| async {}, |_| {});
    task.detach();

    let mut seen = String::new();
    runnable.run_with(|_, _| {}, |metadata, ()| seen.push_str(metadata));
    assert_eq!(seen, "metadata");
}

/// A waker that logs when it is woken.
fn logging_waker(log: &'static Log) -> std::task::Waker {
    struct LogWake(&'static Log);
    impl std::task::Wake for LogWake {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.push("wake");
        }
    }
    std::sync::Arc::new(LogWake(log)).into()
}

#[test]
fn panicking_after_drops_the_output_before_it_wakes_the_awaiter() {
    struct Output(&'static Log);
    impl Drop for Output {
        fn drop(&mut self) {
            self.0.push("drop output");
        }
    }

    let log: &'static Log = Box::leak(Box::default());
    let (runnable, task) = async_task::spawn(async move { Output(log) }, |_| {});
    let mut task = Box::pin(task.fallible());
    let waker = logging_waker(log);
    assert!(task
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());

    let run = || runnable.run_with(|_, _| {}, |_, ()| panic!("after panics"));
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(log.take(), ["drop output", "wake"]);
    assert!(future::block_on(task).is_none());
}

#[test]
fn panicking_after_drops_the_output_before_the_metadata() {
    struct Metadata(&'static Log);
    impl Drop for Metadata {
        fn drop(&mut self) {
            self.0.push("drop metadata");
        }
    }
    struct Output(&'static Log);
    impl Drop for Output {
        fn drop(&mut self) {
            self.0.push("drop output");
        }
    }

    let log: &'static Log = Box::leak(Box::default());
    let (runnable, task) = Builder::new()
        .metadata(Metadata(log))
        .spawn(move |_| async move { Output(log) }, |_| {});
    task.detach();

    let run = || runnable.run_with(|_, _| {}, |_, ()| panic!("after panics"));
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    assert_eq!(log.take(), ["drop output", "drop metadata"]);
}

#[test]
fn panicking_after_finishes_a_task_canceled_during_its_poll() {
    struct Metadata(&'static Log);
    impl Drop for Metadata {
        fn drop(&mut self) {
            self.0.push("drop metadata");
        }
    }

    let log: &'static Log = Box::leak(Box::default());
    let (cancel, canceled) = flume::bounded::<Task<(), Metadata>>(1);
    let (runnable, task) = Builder::new().metadata(Metadata(log)).spawn(
        move |_| {
            let inner = Logged {
                log,
                polled: false,
                panic: false,
            };
            async move {
                // Dropping the `Task` cancels the task this future belongs to.
                drop(canceled.recv().unwrap());
                inner.await
            }
        },
        |_| {},
    );
    cancel.send(task).unwrap();

    let run = || runnable.run_with(|_, _| {}, |_, ()| panic!("after panics"));
    assert!(catch_unwind(AssertUnwindSafe(run)).is_err());
    // The task gave up its last reference, so nothing of it is left.
    assert_eq!(log.take(), ["poll", "drop", "drop metadata"]);
}
