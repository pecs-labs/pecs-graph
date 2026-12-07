use pecs_graph::{CancellationToken, MemoryStore, dag::*};
use std::{
    convert::Infallible,
    io,
    num::NonZeroUsize,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn node(id: &str, deps: &[&str]) -> DagNode<()> {
    DagNode {
        id: id.into(),
        depends_on: deps.iter().map(|d| (*d).into()).collect(),
        payload: (),
    }
}

#[test]
fn rejects_invalid_plans_before_execution() {
    let l = DagLimits::default();
    assert!(matches!(
        Dag::<()>::new(vec![], &l),
        Err(DagPlanError::Empty)
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &[]), node("a", &[])], &l),
        Err(DagPlanError::DuplicateNode(_))
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &["b"])], &l),
        Err(DagPlanError::MissingDependency { .. })
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &["a"])], &l),
        Err(DagPlanError::Cycle)
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &["b"]), node("b", &["a"])], &l),
        Err(DagPlanError::Cycle)
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &[]), node("b", &["a", "a"])], &l),
        Err(DagPlanError::DuplicateDependency { .. })
    ));
    assert!(matches!(
        Dag::new(vec![node("bad/id", &[])], &l),
        Err(DagPlanError::InvalidId(_))
    ));
    assert!(matches!(
        Dag::new(
            vec![node("a", &[]), node("b", &["a"])],
            &DagLimits { max_edges: 0, ..l }
        ),
        Err(DagPlanError::Limit)
    ));
    assert!(matches!(
        Dag::new(vec![node("a", &[])], &DagLimits { max_nodes: 0, ..l }),
        Err(DagPlanError::Limit)
    ));
}

#[tokio::test(start_paused = true)]
async fn schedules_ready_child_before_unrelated_slow_root_and_merges_results() {
    let l = DagLimits {
        concurrency: NonZeroUsize::new(2).unwrap(),
        ..Default::default()
    };
    let dag = Dag::new(
        vec![
            node("slow", &[]),
            node("fast", &[]),
            node("child", &["fast"]),
            node("join", &["slow", "child"]),
        ],
        &l,
    )
    .unwrap();
    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let finished = Mutex::new(Vec::new());
    let outputs = run_dag(
        &dag,
        l,
        &CancellationToken::new(),
        |input: DagInput<'_, (), i64>| {
            let (active, peak, finished) = (&active, &peak, &finished);
            async move {
                let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(n, Ordering::SeqCst);
                let output = match input.id {
                    "slow" => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        10
                    }
                    "fast" => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        2
                    }
                    "child" => {
                        assert_eq!(input.dependencies.len(), 1);
                        *input.dependencies["fast"] * 3
                    }
                    "join" => *input.dependencies["slow"] + *input.dependencies["child"],
                    _ => unreachable!(),
                };
                finished.lock().unwrap().push(input.id);
                active.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, Infallible>(output)
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(*outputs["join"], 16);
    assert_eq!(*finished.lock().unwrap(), ["fast", "child", "slow", "join"]);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn retries_only_unsaved_nodes_and_never_runs_blocked_descendants() {
    let l = DagLimits {
        concurrency: NonZeroUsize::MIN,
        ..Default::default()
    };
    let dag = Dag::new(
        vec![node("a", &[]), node("b", &["a"]), node("c", &["b"])],
        &l,
    )
    .unwrap();
    let store = MemoryStore::default();
    let cancel = CancellationToken::new();
    let executed = Mutex::new(Vec::new());
    let first = run_stored_dag(
        &store,
        "run",
        "plan-v1",
        &dag,
        l,
        &cancel,
        |input: DagInput<'_, (), i64>| {
            let executed = &executed;
            async move {
                executed.lock().unwrap().push(input.id);
                if input.id == "b" {
                    return Err(io::Error::other("fixture failure"));
                }
                Ok(5_i64)
            }
        },
    )
    .await;
    assert!(matches!(first, Err(DagError::Task { node_id, .. }) if node_id == "b"));
    assert_eq!(*executed.lock().unwrap(), ["a", "b"]);
    assert_eq!(store.len().unwrap(), 1);
    let result = run_stored_dag(
        &store,
        "run",
        "plan-v1",
        &dag,
        l,
        &cancel,
        |input: DagInput<'_, (), i64>| {
            let executed = &executed;
            async move {
                executed.lock().unwrap().push(input.id);
                Ok::<_, io::Error>(input.dependencies.values().map(|v| **v).sum::<i64>() + 1)
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(*result["c"], 7);
    assert_eq!(*executed.lock().unwrap(), ["a", "b", "b", "c"]);
}

#[tokio::test(start_paused = true)]
async fn timeout_and_cancel_bound_the_whole_dag() {
    let l = DagLimits {
        timeout: Duration::from_millis(10),
        ..Default::default()
    };
    let dag = Dag::new(vec![node("a", &[])], &l).unwrap();
    let result = run_dag(&dag, l, &CancellationToken::new(), |_| async {
        std::future::pending::<Result<(), Infallible>>().await
    })
    .await;
    assert!(matches!(result, Err(DagError::TimedOut)));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let result = run_dag(&dag, l, &cancel, |_| async {
        panic!("pre-cancelled DAG must not run");
        #[allow(unreachable_code)]
        Ok::<_, Infallible>(())
    })
    .await;
    assert!(matches!(result, Err(DagError::Cancelled)));
    let result = run_dag(
        &dag,
        DagLimits { max_nodes: 0, ..l },
        &CancellationToken::new(),
        |_| async { Ok::<_, Infallible>(()) },
    )
    .await;
    assert!(matches!(result, Err(DagError::Plan(DagPlanError::Limit))));
}

#[tokio::test]
async fn cancellation_during_work_signals_child_token_and_blocks_descendants() {
    let limits = DagLimits::default();
    let dag = Dag::new(vec![node("a", &[]), node("b", &["a"])], &limits).unwrap();
    let cancel = CancellationToken::new();
    let entered = tokio::sync::Notify::new();
    let captured = Mutex::new(None);
    let (result, ()) = tokio::join!(
        run_dag(&dag, limits, &cancel, |input: DagInput<'_, (), ()>| {
            let (entered, captured) = (&entered, &captured);
            async move {
                assert_eq!(input.id, "a");
                *captured.lock().unwrap() = Some(input.cancel.clone());
                entered.notify_one();
                std::future::pending::<Result<(), Infallible>>().await
            }
        }),
        async {
            entered.notified().await;
            cancel.cancel();
        }
    );
    assert!(matches!(result, Err(DagError::Cancelled)));
    assert!(captured.lock().unwrap().as_ref().unwrap().is_cancelled());
}

#[tokio::test]
async fn ready_node_crossing_deadline_cannot_release_descendants() {
    let l = DagLimits {
        timeout: Duration::from_millis(10),
        concurrency: NonZeroUsize::MIN,
        ..Default::default()
    };
    let dag = Dag::new(vec![node("a", &[]), node("b", &["a"])], &l).unwrap();
    let entered = AtomicUsize::new(0);
    let result = run_dag(
        &dag,
        l,
        &CancellationToken::new(),
        |input: DagInput<'_, (), ()>| {
            let entered = &entered;
            async move {
                assert_eq!(input.id, "a");
                entered.fetch_add(1, Ordering::SeqCst);
                // Deliberately block without yielding to the timer. The runtime
                // cannot preempt this callback, but must reject a late completion.
                std::thread::sleep(Duration::from_millis(30));
                Ok::<_, Infallible>(())
            }
        },
    )
    .await;
    assert!(matches!(result, Err(DagError::TimedOut)));
    assert_eq!(entered.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_from_ready_node_cannot_release_descendants() {
    let l = DagLimits {
        concurrency: NonZeroUsize::MIN,
        ..Default::default()
    };
    let dag = Dag::new(vec![node("a", &[]), node("b", &["a"])], &l).unwrap();
    let cancel = CancellationToken::new();
    let result = run_dag(&dag, l, &cancel, |input: DagInput<'_, (), ()>| {
        let cancel = &cancel;
        async move {
            assert_eq!(input.id, "a");
            cancel.cancel();
            Ok::<_, Infallible>(())
        }
    })
    .await;
    assert!(matches!(result, Err(DagError::Cancelled)));
}

#[tokio::test]
async fn events_distinguish_saved_results_and_failure() {
    let l = DagLimits {
        concurrency: NonZeroUsize::MIN,
        ..Default::default()
    };
    let graph = Dag::new(vec![node("a", &[]), node("b", &["a"])], &l).unwrap();
    let store = MemoryStore::default();
    let events = Mutex::new(Vec::new());
    let observer = |e: &DagEvent| events.lock().unwrap().push(e.clone());
    let cancel = CancellationToken::new();
    for fail in [true, false] {
        let result = run_stored_dag_with_events(
            &store,
            "run",
            "events",
            &graph,
            l,
            &cancel,
            |input: DagInput<'_, (), u32>| async move {
                if fail && input.id == "b" {
                    return Err(io::Error::other("fixture"));
                }
                Ok(1)
            },
            &observer,
        )
        .await;
        assert_eq!(result.is_err(), fail);
    }
    let events = events.into_inner().unwrap();
    assert!(events.contains(&DagEvent::NodeFailed {
        node_id: "b".into()
    }));
    assert!(events.contains(&DagEvent::NodeReused {
        node_id: "a".into()
    }));
    assert_eq!(
        events.last(),
        Some(&DagEvent::RunFinished {
            ok: true,
            error: None
        })
    );
}
