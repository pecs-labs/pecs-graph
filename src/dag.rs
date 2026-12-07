//! Finite dependency graphs. Cyclic workflows belong to the state-machine API.
use crate::{CancellationToken, Store, StoreError, TaskKey};
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    convert::Infallible,
    future::Future,
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

/// Public topology-only view of a DAG node (no payload, SQL, credentials, or user data).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DagNodeSummary {
    pub id: String,
    pub depends_on: Vec<String>,
}

/// A declarative task. Payload interpretation and authorization belong to the host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DagNode<P> {
    pub id: String,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub payload: P,
}

#[derive(Clone, Copy, Debug)]
pub struct DagLimits {
    pub max_nodes: usize,
    pub max_edges: usize,
    pub concurrency: NonZeroUsize,
    /// Whole execution segment, including store I/O. Resuming starts a new segment.
    pub timeout: Duration,
}

impl Default for DagLimits {
    fn default() -> Self {
        Self {
            max_nodes: 128,
            max_edges: 1024,
            concurrency: NonZeroUsize::new(4).unwrap(),
            timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DagPlanError {
    #[error("DAG has no nodes")]
    Empty,
    #[error("DAG node or edge limit exceeded")]
    Limit,
    #[error("invalid node ID: {0}")]
    InvalidId(String),
    #[error("duplicate node: {0}")]
    DuplicateNode(String),
    #[error("node {node} has unknown dependency {dependency}")]
    MissingDependency { node: String, dependency: String },
    #[error("node {node} repeats dependency {dependency}")]
    DuplicateDependency { node: String, dependency: String },
    #[error("DAG contains a cycle")]
    Cycle,
    #[error("invalid execution timeout")]
    InvalidTimeout,
    #[error("invalid run or DAG ID")]
    InvalidKey,
}

/// Validated graph. Dependency indexes are private so execution cannot see an invalid graph.
#[derive(Debug)]
pub struct Dag<P> {
    nodes: Vec<DagNode<P>>,
    parents: Vec<Vec<usize>>,
    children: Vec<Vec<usize>>,
    edges: usize,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

impl<P> Dag<P> {
    /// Validate all references and cycles before any job is allowed to run.
    /// Bound untrusted serialized input separately, before deserializing it.
    pub fn new(nodes: Vec<DagNode<P>>, limits: &DagLimits) -> Result<Self, DagPlanError> {
        if nodes.is_empty() {
            return Err(DagPlanError::Empty);
        }
        if nodes.len() > limits.max_nodes {
            return Err(DagPlanError::Limit);
        }
        let mut edges = 0usize;
        let mut ids = BTreeMap::new();
        for (i, node) in nodes.iter().enumerate() {
            edges = edges
                .checked_add(node.depends_on.len())
                .ok_or(DagPlanError::Limit)?;
            if edges > limits.max_edges {
                return Err(DagPlanError::Limit);
            }
            if !valid_id(&node.id) {
                return Err(DagPlanError::InvalidId(node.id.clone()));
            }
            if ids.insert(node.id.as_str(), i).is_some() {
                return Err(DagPlanError::DuplicateNode(node.id.clone()));
            }
        }
        let mut parents = vec![Vec::new(); nodes.len()];
        let mut children = vec![Vec::new(); nodes.len()];
        for (i, node) in nodes.iter().enumerate() {
            let mut seen = BTreeSet::new();
            for dep in &node.depends_on {
                let &parent =
                    ids.get(dep.as_str())
                        .ok_or_else(|| DagPlanError::MissingDependency {
                            node: node.id.clone(),
                            dependency: dep.clone(),
                        })?;
                if !seen.insert(parent) {
                    return Err(DagPlanError::DuplicateDependency {
                        node: node.id.clone(),
                        dependency: dep.clone(),
                    });
                }
                parents[i].push(parent);
                children[parent].push(i);
            }
        }
        // Kahn's algorithm: if any nodes remain, at least one cycle exists.
        let mut remaining: Vec<_> = parents.iter().map(Vec::len).collect();
        let mut ready: VecDeque<_> = remaining
            .iter()
            .enumerate()
            .filter_map(|(i, &n)| (n == 0).then_some(i))
            .collect();
        let mut visited = 0;
        while let Some(i) = ready.pop_front() {
            visited += 1;
            for &child in &children[i] {
                remaining[child] -= 1;
                if remaining[child] == 0 {
                    ready.push_back(child);
                }
            }
        }
        if visited != nodes.len() {
            return Err(DagPlanError::Cycle);
        }
        drop(ids);
        Ok(Self {
            nodes,
            parents,
            children,
            edges,
        })
    }

    pub fn nodes(&self) -> &[DagNode<P>] {
        &self.nodes
    }

    /// Export topology metadata (`id` and `depends_on`) without exposing node payloads.
    pub fn topology(&self) -> Vec<DagNodeSummary> {
        self.nodes
            .iter()
            .map(|n| DagNodeSummary {
                id: n.id.clone(),
                depends_on: n.depends_on.clone(),
            })
            .collect()
    }
}

/// A job sees only its direct dependency outputs. Arc avoids copying large outputs
/// for fan-out. Use application artifact references for very large results.
pub struct DagInput<'a, P, O> {
    pub id: &'a str,
    pub payload: &'a P,
    pub dependencies: BTreeMap<String, Arc<O>>,
    pub cancel: CancellationToken,
}

pub type DagOutputs<O> = BTreeMap<String, Arc<O>>;

#[derive(Debug, thiserror::Error)]
pub enum DagError<E, C = Infallible> {
    #[error(transparent)]
    Plan(#[from] DagPlanError),
    #[error("DAG was cancelled")]
    Cancelled,
    #[error("DAG execution timed out")]
    TimedOut,
    #[error("node {node_id} failed: {error}")]
    Task { node_id: String, error: E },
    #[error("could not load node {node_id}: {error}")]
    Load { node_id: String, error: C },
    #[error("could not save node {node_id}: {error}")]
    Save {
        node_id: String,
        error: StoreError<C>,
    },
}

/// Metadata only; the observer must be quick, nonblocking and must not panic.
/// NodeStarted means the node was polled (including a stored-result lookup).
/// On fail-fast interruption some started nodes may have no individual terminal event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum DagEvent {
    NodeStarted {
        node_id: String,
    },
    NodeCompleted {
        node_id: String,
    },
    NodeReused {
        node_id: String,
    },
    NodeFailed {
        node_id: String,
    },
    RunFinished {
        ok: bool,
        error: Option<&'static str>,
    },
}

impl<E, C> DagError<E, C> {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Plan(_) => "INVALID_PLAN",
            Self::Cancelled => "CANCELLED",
            Self::TimedOut => "TIMED_OUT",
            Self::Task { .. } => "NODE_FAILED",
            Self::Load { .. } => "LOAD_FAILED",
            Self::Save { .. } => "SAVE_FAILED",
        }
    }
}

type Observer<'a> = &'a (dyn Fn(&DagEvent) + Send + Sync);

fn finish<O, E, C>(
    result: Result<DagOutputs<O>, DagError<E, C>>,
    observe: Observer<'_>,
) -> Result<DagOutputs<O>, DagError<E, C>> {
    observe(&DagEvent::RunFinished {
        ok: result.is_ok(),
        error: result.as_ref().err().map(DagError::code),
    });
    result
}

/// Run without external storage. Results exist only for this invocation.
pub async fn run_dag<'a, P, O, E, F, Fut>(
    dag: &'a Dag<P>,
    limits: DagLimits,
    cancel: &CancellationToken,
    job: F,
) -> Result<DagOutputs<O>, DagError<E>>
where
    F: Fn(DagInput<'a, P, O>) -> Fut,
    Fut: Future<Output = Result<O, E>>,
{
    run_dag_with_events(dag, limits, cancel, job, &|_| {}).await
}

/// Same execution path, with live metadata for logs or UI.
pub async fn run_dag_with_events<'a, P, O, E, F, Fut>(
    dag: &'a Dag<P>,
    limits: DagLimits,
    cancel: &CancellationToken,
    job: F,
    observe: Observer<'_>,
) -> Result<DagOutputs<O>, DagError<E>>
where
    F: Fn(DagInput<'a, P, O>) -> Fut,
    Fut: Future<Output = Result<O, E>>,
{
    let result = schedule(
        dag,
        limits,
        cancel,
        |input| {
            let node_id = input.id.to_owned();
            let future = job(input);
            async move {
                future
                    .await
                    .map(|output| (output, false))
                    .map_err(|error| DagError::<E, Infallible>::Task { node_id, error })
            }
        },
        observe,
    )
    .await;
    finish(result, observe)
}

/// Run with per-node results saved through the existing Store API.
/// A retry uses the same run_id, dag_id, node IDs, payloads, dependencies and
/// implementation version. Use a new dag_id for changed plans or inputs.
/// Reserve this key namespace for this DAG (do not reuse it for another batch).
/// CAS protects writes, not execution ownership or external side effects.
pub async fn run_stored_dag<'a, P, O, E, D, F, Fut>(
    store: &D,
    run_id: &str,
    dag_id: &str,
    dag: &'a Dag<P>,
    limits: DagLimits,
    cancel: &CancellationToken,
    job: F,
) -> Result<DagOutputs<O>, DagError<E, D::Error>>
where
    D: Store<TaskKey, O>,
    F: Fn(DagInput<'a, P, O>) -> Fut,
    Fut: Future<Output = Result<O, E>>,
{
    run_stored_dag_with_events(store, run_id, dag_id, dag, limits, cancel, job, &|_| {}).await
}

/// Stored execution with explicit cache-hit events.
#[allow(clippy::too_many_arguments)]
pub async fn run_stored_dag_with_events<'a, P, O, E, D, F, Fut>(
    store: &D,
    run_id: &str,
    dag_id: &str,
    dag: &'a Dag<P>,
    limits: DagLimits,
    cancel: &CancellationToken,
    job: F,
    observe: Observer<'_>,
) -> Result<DagOutputs<O>, DagError<E, D::Error>>
where
    D: Store<TaskKey, O>,
    F: Fn(DagInput<'a, P, O>) -> Fut,
    Fut: Future<Output = Result<O, E>>,
{
    if !valid_id(run_id) || !valid_id(dag_id) {
        return finish(Err(DagPlanError::InvalidKey.into()), observe);
    }
    let result = schedule(
        dag,
        limits,
        cancel,
        |input| {
            let key = TaskKey::new(run_id, dag_id, input.id);
            let job = &job;
            async move {
                if let Some(saved) = store.load(&key).await.map_err(|error| DagError::Load {
                    node_id: key.task_id.clone(),
                    error,
                })? {
                    return Ok((saved.value, true));
                }
                let output = job(input).await.map_err(|error| DagError::Task {
                    node_id: key.task_id.clone(),
                    error,
                })?;
                store
                    .compare_and_put(&key, None, &output)
                    .await
                    .map_err(|error| DagError::Save {
                        node_id: key.task_id,
                        error,
                    })?;
                Ok((output, false))
            }
        },
        observe,
    )
    .await;
    finish(result, observe)
}

async fn schedule<'a, P, O, E, C, F, Fut>(
    dag: &'a Dag<P>,
    limits: DagLimits,
    cancel: &CancellationToken,
    job: F,
    observe: Observer<'_>,
) -> Result<DagOutputs<O>, DagError<E, C>>
where
    F: Fn(DagInput<'a, P, O>) -> Fut,
    Fut: Future<Output = Result<(O, bool), DagError<E, C>>>,
{
    if dag.nodes.len() > limits.max_nodes || dag.edges > limits.max_edges {
        return Err(DagPlanError::Limit.into());
    }
    if limits.timeout.is_zero() {
        return Err(DagPlanError::InvalidTimeout.into());
    }
    let started = tokio::time::Instant::now();
    // A ready future can run past the deadline without yielding to the timer.
    // Match the state-machine API: recheck at scheduling/completion boundaries.
    let check_interrupted = || {
        if cancel.is_cancelled() {
            Err(DagError::<E, C>::Cancelled)
        } else if started.elapsed() >= limits.timeout {
            Err(DagError::<E, C>::TimedOut)
        } else {
            Ok(())
        }
    };
    let child = cancel.child_token();
    let _guard = child.clone().drop_guard();
    let execution = async {
        let mut remaining: Vec<_> = dag.parents.iter().map(Vec::len).collect();
        let mut ready: VecDeque<_> = remaining
            .iter()
            .enumerate()
            .filter_map(|(i, &n)| (n == 0).then_some(i))
            .collect();
        let mut outputs: Vec<Option<Arc<O>>> = (0..dag.nodes.len()).map(|_| None).collect();
        let mut running = FuturesUnordered::new();

        loop {
            // A free slot starts any ready node, without waiting for an entire layer.
            while running.len() < limits.concurrency.get() {
                let Some(i) = ready.pop_front() else {
                    break;
                };
                tokio::task::consume_budget().await;
                check_interrupted()?;
                let node = &dag.nodes[i];
                let dependencies = dag.parents[i]
                    .iter()
                    .map(|&p| {
                        (
                            dag.nodes[p].id.clone(),
                            Arc::clone(
                                outputs[p].as_ref().expect("validated dependency completed"),
                            ),
                        )
                    })
                    .collect();
                let input = DagInput {
                    id: &node.id,
                    payload: &node.payload,
                    dependencies,
                    cancel: child.clone(),
                };
                let job = &job;
                let check_interrupted = &check_interrupted;
                running.push(async move {
                    // A queued future may be polled after an earlier job used its time.
                    let result = match check_interrupted() {
                        Ok(()) => {
                            observe(&DagEvent::NodeStarted {
                                node_id: input.id.to_owned(),
                            });
                            job(input).await
                        }
                        Err(err) => Err(err),
                    };
                    (i, result)
                });
            }
            let Some((i, result)) = running.next().await else {
                break;
            };
            // Never release descendants after cancellation or deadline expiry.
            // A stored result may already be acknowledged; it remains reusable.
            check_interrupted()?;
            // A failed node never releases its descendants. Drop all in-flight futures.
            let node_id = dag.nodes[i].id.clone();
            let (output, reused) = match result {
                Ok(value) => value,
                Err(err) => {
                    observe(&DagEvent::NodeFailed { node_id });
                    return Err(err);
                }
            };
            outputs[i] = Some(Arc::new(output));
            observe(&if reused {
                DagEvent::NodeReused { node_id }
            } else {
                DagEvent::NodeCompleted { node_id }
            });
            for &next in &dag.children[i] {
                remaining[next] -= 1;
                if remaining[next] == 0 {
                    ready.push_back(next);
                }
            }
        }
        check_interrupted()?;
        Ok(dag
            .nodes
            .iter()
            .zip(outputs)
            .map(|(node, output)| (node.id.clone(), output.expect("validated DAG completed")))
            .collect())
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DagError::Cancelled),
        _ = tokio::time::sleep(limits.timeout) => Err(DagError::TimedOut),
        result = execution => result,
    }
}
