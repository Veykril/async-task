#![cfg(feature = "task-list")]

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_task::{Builder, Runnable, Task, TaskList};
use easy_parallel::Parallel;
use smol::future;

/// What a list says about one of its tasks.
#[derive(Debug, PartialEq)]
struct Listed {
    name: &'static str,
    scheduled: bool,
    running: bool,
    finished: bool,
}

fn listed(name: &'static str) -> Listed {
    Listed {
        name,
        scheduled: false,
        running: false,
        finished: false,
    }
}

fn snapshot(list: &TaskList<&'static str>) -> Vec<Listed> {
    let mut tasks = Vec::new();
    list.for_each(|task| {
        tasks.push(Listed {
            name: task.metadata(),
            scheduled: task.is_scheduled(),
            running: task.is_running(),
            finished: task.is_finished(),
        })
    });
    tasks
}

fn names(list: &TaskList<&'static str>) -> Vec<&'static str> {
    snapshot(list).into_iter().map(|task| task.name).collect()
}

/// A future that sends its waker away each time it gets polled.
struct Parked(flume::Sender<Waker>);

impl Future for Parked {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.send(cx.waker().clone()).unwrap();
        Poll::Pending
    }
}

struct Parts {
    runnable: Runnable<&'static str>,
    task: Task<(), &'static str>,
    wakers: flume::Receiver<Waker>,
    queue: flume::Receiver<Runnable<&'static str>>,
}

fn parked(list: &TaskList<&'static str>, name: &'static str) -> Parts {
    let (sender, wakers) = flume::unbounded();
    let (schedule, queue) = flume::unbounded();
    let (runnable, task) = list.builder(name).spawn(
        move |_| Parked(sender),
        move |runnable| schedule.send(runnable).unwrap(),
    );
    Parts {
        runnable,
        task,
        wakers,
        queue,
    }
}

#[test]
fn lists_tasks_in_spawn_order() {
    let list = TaskList::new();
    let a = parked(&list, "a");
    let b = parked(&list, "b");
    let c = parked(&list, "c");

    assert_eq!(names(&list), ["a", "b", "c"]);
    drop((a, b, c));
    assert_eq!(names(&list), [""; 0]);
}

#[test]
fn reports_the_state_of_each_task() {
    let list = TaskList::new();
    let seen_while_running = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (schedule, queue) = flume::unbounded();
    let (runnable, task) = list.builder("task").spawn(
        {
            let list = list.clone();
            let seen = seen_while_running.clone();
            move |_| async move {
                seen.lock().unwrap().extend(snapshot(&list));
                future::yield_now().await;
                seen.lock().unwrap().extend(snapshot(&list));
            }
        },
        move |runnable| schedule.send(runnable).unwrap(),
    );

    assert_eq!(
        snapshot(&list),
        [Listed {
            scheduled: true,
            ..listed("task")
        }]
    );

    // The first poll wakes itself, so it finds itself scheduled only after it yielded.
    runnable.run();
    queue.recv().unwrap().run();
    assert_eq!(
        *seen_while_running.lock().unwrap(),
        [
            Listed {
                running: true,
                ..listed("task")
            },
            Listed {
                running: true,
                ..listed("task")
            }
        ]
    );

    // The output is still waiting for the `Task`.
    assert_eq!(
        snapshot(&list),
        [Listed {
            finished: true,
            ..listed("task")
        }]
    );
    drop(task);
    assert_eq!(snapshot(&list), []);
}

#[test]
fn woken_while_running_is_scheduled_and_running() {
    let list = TaskList::new();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (runnable, _task) = list.builder("task").spawn(
        {
            let list = list.clone();
            let seen = seen.clone();
            move |_| {
                future::poll_fn(move |cx| {
                    cx.waker().wake_by_ref();
                    seen.lock().unwrap().extend(snapshot(&list));
                    Poll::Ready(())
                })
            }
        },
        |_| {},
    );
    runnable.run();

    assert_eq!(
        *seen.lock().unwrap(),
        [Listed {
            scheduled: true,
            running: true,
            ..listed("task")
        }]
    );
}

#[test]
fn parked_task_is_neither_scheduled_nor_running() {
    let list = TaskList::new();
    let parts = parked(&list, "task");
    parts.runnable.run();

    assert_eq!(snapshot(&list), [listed("task")]);
}

#[test]
fn unlinks_from_any_position() {
    for removed in 0..3 {
        let list = TaskList::new();
        let mut tasks: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .map(|name| Some(parked(&list, name)))
            .collect();

        tasks[removed] = None;
        let mut expected = vec!["a", "b", "c"];
        expected.remove(removed);
        assert_eq!(names(&list), expected);

        // The ends are still right for a task that joins afterwards.
        let _d = parked(&list, "d");
        expected.push("d");
        assert_eq!(names(&list), expected);

        tasks.clear();
        assert_eq!(names(&list), ["d"]);
    }
}

#[test]
fn canceled_task_stays_until_its_future_is_dropped() {
    let list = TaskList::new();
    let parts = parked(&list, "task");
    parts.runnable.run();
    let waker = parts.wakers.recv().unwrap();

    // Canceling schedules the task so that the executor drops the future.
    drop(parts.task);
    assert_eq!(
        snapshot(&list),
        [Listed {
            scheduled: true,
            finished: true,
            ..listed("task")
        }]
    );

    // The waker still refers to the task.
    drop(parts.queue.recv().unwrap());
    assert_eq!(
        snapshot(&list),
        [Listed {
            finished: true,
            ..listed("task")
        }]
    );

    drop(waker);
    assert_eq!(snapshot(&list), []);
}

#[test]
fn detached_task_leaves_with_its_last_waker() {
    let list = TaskList::new();
    let parts = parked(&list, "task");
    parts.task.detach();
    parts.runnable.run();
    assert_eq!(names(&list), ["task"]);

    drop(parts.wakers.recv().unwrap());
    drop(parts.queue.recv().unwrap());
    assert_eq!(names(&list), [""; 0]);
}

#[test]
fn weak_waker_does_not_keep_the_task_in_the_list() {
    let drops = Arc::new(AtomicUsize::new(0));
    struct CountDrop(Arc<AtomicUsize>);
    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let list = TaskList::new();
    let (runnable, task) = list
        .builder(CountDrop(drops.clone()))
        .spawn(|_| async {}, |_| {});
    let weak = runnable.weak_waker();
    drop((runnable, task));

    assert_eq!(drops.load(Ordering::SeqCst), 1);
    list.for_each(|_| unreachable!());
    drop(weak);
}

#[test]
fn tasks_outlive_the_handles_of_their_list() {
    let list = TaskList::new();
    let a = parked(&list, "a");
    let b = parked(&list, "b");
    drop(list);
    drop(a);
    drop(b);
}

#[test]
fn replacing_the_metadata_leaves_the_list() {
    let list = TaskList::new();
    let (_runnable, _task) = list.builder(()).metadata(1).spawn(|_| async {}, |_| {});
    let (_runnable, _task) = Builder::new().spawn(|_| async {}, |_| {});

    list.for_each(|_| unreachable!());
}

#[test]
fn propagate_panic_keeps_the_list() {
    let list = TaskList::new();
    let (_runnable, _task) = list
        .builder("task")
        .propagate_panic(true)
        .spawn(|_| async {}, |_| {});

    assert_eq!(names(&list), ["task"]);
}

#[test]
fn list_survives_a_panicking_callback() {
    let list = TaskList::new();
    let a = parked(&list, "a");

    assert!(catch_unwind(AssertUnwindSafe(|| list.for_each(|_| panic!()))).is_err());

    let _b = parked(&list, "b");
    drop(a);
    assert_eq!(names(&list), ["b"]);
}

#[test]
fn lists_tasks_while_other_threads_spawn_and_drop_them() {
    const THREADS: usize = 4;
    const TASKS: usize = if cfg!(miri) { 20 } else { 2_000 };

    let list = TaskList::<usize>::new();
    let live = AtomicUsize::new(THREADS);

    Parallel::new()
        .each(0..THREADS, |thread| {
            for _ in 0..TASKS {
                let (runnable, task) = list.builder(thread).spawn(|_| future::yield_now(), drop);
                runnable.run();
                drop(task);
            }
            live.fetch_sub(1, Ordering::SeqCst);
        })
        .add(|| {
            while live.load(Ordering::SeqCst) > 0 {
                let mut previous = [false; THREADS];
                list.for_each(|task| {
                    // Each thread has at most one task at a time.
                    let thread = *task.metadata();
                    assert!(!std::mem::replace(&mut previous[thread], true));
                });
                std::thread::yield_now();
            }
        })
        .run();

    list.for_each(|_| unreachable!());
}
