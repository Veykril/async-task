use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_task::{Builder, Runnable, Task};
use easy_parallel::Parallel;
use smol::future;

/// Counts how often it gets dropped.
#[derive(Clone, Default)]
struct Drops(Arc<AtomicUsize>);

struct CountDrop(Drops);

impl Drops {
    fn guard(&self) -> CountDrop {
        CountDrop(self.clone())
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Drop for CountDrop {
    fn drop(&mut self) {
        (self.0).0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A future that sends its waker away each time it gets polled.
struct Parked {
    wakers: flume::Sender<Waker>,
    _guard: CountDrop,
}

impl Future for Parked {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.wakers.send(cx.waker().clone()).unwrap();
        Poll::Pending
    }
}

struct Parts {
    runnable: Runnable,
    task: Task<()>,
    drops: Drops,
    wakers: flume::Receiver<Waker>,
    queue: flume::Receiver<Runnable>,
}

fn parked() -> Parts {
    let drops = Drops::default();
    let (sender, wakers) = flume::unbounded();
    let (schedule, queue) = flume::unbounded();
    let future = Parked {
        wakers: sender,
        _guard: drops.guard(),
    };
    let (runnable, task) = async_task::spawn(future, move |runnable| {
        schedule.send(runnable).unwrap();
    });
    Parts {
        runnable,
        task,
        drops,
        wakers,
        queue,
    }
}

#[test]
fn cancel_parked_task_before_late_wake() {
    let parts = parked();
    let weak = parts.runnable.weak_waker();
    parts.task.detach();
    parts.runnable.run();
    let late = parts.wakers.recv().unwrap();

    weak.upgrade().unwrap().wake();
    assert_eq!(parts.drops.get(), 0);
    drop(parts.queue.try_recv().unwrap());
    assert_eq!(parts.drops.get(), 1);
    assert!(weak.upgrade().is_none());

    late.wake();
    assert!(parts.queue.try_recv().is_err());
    assert_eq!(parts.drops.get(), 1);
}

#[test]
fn upgrade_with_only_the_task_left() {
    let parts = parked();
    let weak = parts.runnable.weak_waker();
    parts.runnable.run();
    drop(parts.wakers.recv().unwrap());

    // Dropping an upgraded waker without waking has no effect.
    drop(weak.upgrade().unwrap());
    assert!(parts.queue.try_recv().is_err());

    weak.upgrade().unwrap().wake();
    drop(parts.queue.try_recv().unwrap());
    assert_eq!(parts.drops.get(), 1);
    assert_eq!(future::block_on(parts.task.fallible()), None);
}

#[test]
fn does_not_keep_the_task_alive() {
    let parts = parked();
    let weak = parts.runnable.weak_waker();
    parts.task.detach();
    parts.runnable.run();
    assert!(parts.queue.try_recv().is_err());

    drop(parts.wakers.recv().unwrap());
    assert!(weak.upgrade().is_none());
    drop(parts.queue.try_recv().unwrap());
    assert_eq!(parts.drops.get(), 1);
}

#[test]
fn upgraded_waker_keeps_the_task_alive() {
    let parts = parked();
    let weak = parts.runnable.weak_waker();
    parts.task.detach();
    parts.runnable.run();

    let upgraded = weak.upgrade().unwrap();
    let original = parts.wakers.recv().unwrap();
    assert!(upgraded.will_wake(&original));
    drop(original);
    assert!(parts.queue.try_recv().is_err());

    drop(upgraded);
    drop(parts.queue.try_recv().unwrap());
    assert_eq!(parts.drops.get(), 1);
}

#[test]
fn upgrade_scheduled_and_running() {
    let (sender, receiver) = flume::bounded::<async_task::WeakWaker>(1);
    let (schedule, queue) = flume::unbounded();
    let future = async move {
        receiver.recv().unwrap().upgrade().unwrap().wake();
        future::yield_now().await;
    };
    let (runnable, task) = async_task::spawn(future, move |runnable| {
        schedule.send(runnable).unwrap();
    });

    let weak = runnable.weak_waker();
    weak.upgrade().unwrap().wake();
    assert!(queue.try_recv().is_err());

    sender.send(weak.clone()).unwrap();
    assert!(runnable.run());
    assert!(!queue.try_recv().unwrap().run());

    // The task has completed, but its output has not been taken.
    assert!(weak.upgrade().is_none());
    future::block_on(task);
    assert!(weak.upgrade().is_none());
}

#[test]
fn outlives_everything_else() {
    let (future, schedule, metadata) = (Drops::default(), Drops::default(), Drops::default());
    let future_guard = future.guard();
    let schedule_guard = schedule.guard();
    let (runnable, task) = Builder::new().metadata(metadata.guard()).spawn(
        move |_| async move { drop(future_guard) },
        move |_runnable: Runnable<CountDrop>| {
            let _ = &schedule_guard;
        },
    );

    let weak = runnable.weak_waker();
    drop(runnable);
    drop(task);
    for drops in [&future, &schedule, &metadata] {
        assert_eq!(drops.get(), 1);
    }

    let clone = weak.clone();
    drop(weak);
    assert!(clone.upgrade().is_none());
}

#[test]
fn upgrade_races_with_last_reference() {
    let iterations = if cfg!(miri) { 50 } else { 10_000 };
    for i in 0..iterations {
        let parts = parked();
        let weak = parts.runnable.weak_waker();
        let mut task = Some(parts.task);
        if i % 2 == 0 {
            task.take().unwrap().detach();
        }
        parts.runnable.run();
        let waker = parts.wakers.recv().unwrap();
        let racing = weak.clone();

        Parallel::new()
            .add(move || {
                if i % 3 == 0 {
                    waker.wake();
                } else {
                    drop(waker);
                }
                drop(task);
            })
            .add(move || drop(weak.upgrade()))
            .add(move || {
                if let Some(waker) = racing.upgrade() {
                    waker.wake();
                }
            })
            .run();

        // The future is dropped by exactly one of the runnables, and only by the executor.
        assert_eq!(parts.drops.get(), 0);
        for runnable in parts.queue.try_iter() {
            drop(runnable);
        }
        assert_eq!(parts.drops.get(), 1);
        assert_eq!(parts.queue.len(), 0);
    }
}

#[test]
fn upgrade_races_with_dropping_the_last_waker() {
    let iterations = if cfg!(miri) { 50 } else { 10_000 };
    for _ in 0..iterations {
        let parts = parked();
        let weak = parts.runnable.weak_waker();
        parts.task.detach();
        parts.runnable.run();
        let waker = parts.wakers.recv().unwrap();

        Parallel::new()
            .add(move || drop(waker))
            .add(move || while weak.upgrade().is_some() {})
            .run();

        // Whichever thread dropped the last waker scheduled the task exactly once.
        drop(parts.queue.try_recv().unwrap());
        assert!(parts.queue.try_recv().is_err());
        assert_eq!(parts.drops.get(), 1);
    }
}

#[test]
fn upgrade_races_with_destruction() {
    let iterations = if cfg!(miri) { 50 } else { 10_000 };
    for _ in 0..iterations {
        let parts = parked();
        let weak = parts.runnable.weak_waker();
        parts.task.detach();
        let runnable = parts.runnable;

        // Dropping the only reference destroys everything but the allocation.
        Parallel::new()
            .add(move || drop(runnable))
            .add(move || while weak.upgrade().is_some() {})
            .run();

        assert!(parts.queue.try_recv().is_err());
        assert_eq!(parts.drops.get(), 1);
    }
}

#[test]
fn cancel_scheduled_or_parked_task() {
    for detach in [false, true] {
        for park in [false, true] {
            let parts = parked();
            let weak = parts.runnable.weak_waker();
            let mut task = Some(parts.task);
            if detach {
                task.take().unwrap().detach();
            }
            let runnable = if park {
                parts.runnable.run();
                weak.cancel();
                parts.queue.try_recv().unwrap()
            } else {
                weak.cancel();
                parts.runnable
            };
            // Canceling again, and waking the task late, have no effect.
            weak.cancel();
            parts.wakers.try_iter().for_each(Waker::wake);
            assert!(parts.queue.try_recv().is_err());

            assert_eq!(parts.drops.get(), 0);
            assert!(!runnable.run());
            assert_eq!(parts.drops.get(), 1);
            assert!(parts.wakers.try_recv().is_err());
            if let Some(task) = task {
                assert_eq!(future::block_on(task.fallible()), None);
            }
        }
    }
}

#[test]
fn cancel_running_task() {
    let (sender, receiver) = flume::bounded::<async_task::WeakWaker>(1);
    let (schedule, queue) = flume::unbounded::<Runnable>();
    let drops = Drops::default();
    let guard = drops.guard();
    let in_poll = drops.clone();
    let future = async move {
        let _guard = guard;
        receiver.recv().unwrap().cancel();
        assert_eq!(in_poll.get(), 0);
        future::pending::<()>().await;
    };
    let (runnable, task) = async_task::spawn(future, move |runnable| {
        schedule.send(runnable).unwrap();
    });
    sender.send(runnable.weak_waker()).unwrap();
    runnable.run();
    assert_eq!(drops.get(), 1);
    assert!(queue.try_recv().is_err());
    assert_eq!(future::block_on(task.fallible()), None);
}

#[test]
fn cancel_does_not_discard_a_finished_output() {
    let (runnable, task) = async_task::spawn(async { 42 }, |_| unreachable!());
    let weak = runnable.weak_waker();
    runnable.run();
    weak.cancel();
    assert_eq!(future::block_on(task), 42);
}

#[test]
fn cancel_wakes_the_awaiter() {
    let parts = parked();
    let weak = parts.runnable.weak_waker();
    parts.runnable.run();
    let queue = parts.queue;
    let task = parts.task.fallible();
    Parallel::new()
        .add(move || assert_eq!(future::block_on(task), None))
        .add(move || {
            weak.cancel();
            queue.recv().unwrap().run();
        })
        .run();
}

#[test]
fn cancel_races_with_wakes_and_drops() {
    let iterations = if cfg!(miri) { 50 } else { 10_000 };
    for i in 0..iterations {
        let parts = parked();
        let weak = parts.runnable.weak_waker();
        let mut task = Some(parts.task);
        if i % 2 == 0 {
            task.take().unwrap().detach();
        }
        parts.runnable.run();
        let waker = parts.wakers.recv().unwrap();
        let racing = weak.clone();

        Parallel::new()
            .add(move || {
                if i % 3 == 0 {
                    waker.wake();
                } else {
                    drop(waker);
                }
                drop(task);
            })
            .add(move || weak.cancel())
            .add(move || racing.cancel())
            .run();

        // The task is scheduled exactly once, and never polled again.
        parts.queue.try_recv().unwrap().run();
        assert!(parts.queue.try_recv().is_err());
        assert!(parts.wakers.try_recv().is_err());
        assert_eq!(parts.drops.get(), 1);
    }
}
