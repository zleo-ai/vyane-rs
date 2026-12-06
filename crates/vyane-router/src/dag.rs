//! Dependency waves for a directed graph.
//!
//! [`topological_layers`] is Kahn's algorithm: every node whose dependencies are
//! already satisfied forms one wave, and a later wave starts only after that
//! wave is removed. The same walk reports a missing dependency, drops it, or
//! leaves the node blocked, and either rejects a cycle or emits the remainder
//! as one last wave.
//!
//! [`crate::route_task`], the CLI, and the daemon do not call this module.
//! `vyane-workflow` uses [`topological_layers`] when it compiles a
//! decomposition into a workflow plan.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

/// What to do when a dependency names a node that is not in the graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnknownDependencyMode {
    /// Stop and return [`DagError::UnknownDependency`].
    Error,
    /// Drop the missing edge and keep walking.
    Ignore,
    /// Count the missing edge. The node stays blocked until the cycle rule runs.
    Block,
}

/// What to do when a wave has no node whose remaining dependency count is zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CycleMode {
    /// Stop and return [`DagError::Cycle`]. The remaining ids are sorted.
    Error,
    /// Emit every remaining node as one last wave.
    Remaining,
}

/// A graph that cannot be turned into dependency waves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagError {
    /// `node_ids` listed this id more than once.
    DuplicateNode(String),
    /// `node` depends on `dependency`, and that id is not in the graph.
    UnknownDependency {
        /// Node that declared the missing dependency.
        node: String,
        /// Dependency id that is not in the graph.
        dependency: String,
    },
    /// No further wave can start. `remaining` is sorted.
    Cycle {
        /// Node ids that were still waiting, in sorted order.
        remaining: Vec<String>,
    },
}

impl fmt::Display for DagError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DagError::DuplicateNode(node) => {
                write!(formatter, "duplicate DAG node {node:?}")
            }
            DagError::UnknownDependency { node, dependency } => {
                write!(
                    formatter,
                    "node {node:?} depends on unknown node {dependency:?}"
                )
            }
            DagError::Cycle { remaining } => {
                write!(formatter, "DAG has cycle: remaining nodes {remaining:?}")
            }
        }
    }
}

impl std::error::Error for DagError {}

/// Group `node_ids` into waves. Each wave can run together.
///
/// `deps_by_id` maps a node id to the ids it waits for. A node with no entry
/// has no dependencies. Ids are copied into owned strings. Input order is the
/// order of `node_ids`. When `sort_layers` is false, each wave keeps that
/// order. A repeated dependency is a separate edge: it raises the count and
/// is decremented once when the dependency finishes.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use vyane_router::{CycleMode, UnknownDependencyMode, topological_layers};
///
/// let mut deps = BTreeMap::new();
/// deps.insert("b".to_string(), vec!["a".to_string()]);
/// deps.insert("a".to_string(), Vec::new());
/// let layers = topological_layers(
///     ["a", "b"],
///     &deps,
///     UnknownDependencyMode::Error,
///     CycleMode::Error,
///     true,
/// );
/// assert_eq!(
///     layers.ok(),
///     Some(vec![vec!["a".to_string()], vec!["b".to_string()]]),
/// );
/// ```
pub fn topological_layers<I, S, D, DS>(
    node_ids: I,
    deps_by_id: &BTreeMap<String, D>,
    unknown_mode: UnknownDependencyMode,
    cycle_mode: CycleMode,
    sort_layers: bool,
) -> Result<Vec<Vec<String>>, DagError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
    D: AsRef<[DS]>,
    DS: AsRef<str>,
{
    let (ordered, node_set) = collect_ordered(node_ids)?;
    let edges = index_edges(&ordered, &node_set, deps_by_id, unknown_mode)?;
    collect_waves(ordered, edges, cycle_mode, sort_layers)
}

fn as_text(value: &impl AsRef<str>) -> &str {
    value.as_ref()
}

fn collect_ordered<I, S>(node_ids: I) -> Result<(Vec<String>, HashSet<String>), DagError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    for node_id in node_ids {
        let node_id = as_text(&node_id).to_string();
        if !seen.insert(node_id.clone()) {
            return Err(DagError::DuplicateNode(node_id));
        }
        ordered.push(node_id);
    }
    Ok((ordered, seen))
}

struct IndexedEdges {
    in_degree: HashMap<String, usize>,
    children: HashMap<String, Vec<String>>,
}

fn index_edges<D, DS>(
    ordered: &[String],
    node_set: &HashSet<String>,
    deps_by_id: &BTreeMap<String, D>,
    unknown_mode: UnknownDependencyMode,
) -> Result<IndexedEdges, DagError>
where
    D: AsRef<[DS]>,
    DS: AsRef<str>,
{
    let mut in_degree = HashMap::with_capacity(ordered.len());
    let mut children = HashMap::with_capacity(ordered.len());
    for node_id in ordered {
        in_degree.insert(node_id.clone(), 0);
        children.insert(node_id.clone(), Vec::new());
    }

    for node_id in ordered {
        let Some(deps) = deps_by_id.get(node_id.as_str()) else {
            continue;
        };
        let deps: &[DS] = AsRef::<[DS]>::as_ref(deps);
        for dep in deps {
            let dep = as_text(dep);
            if !node_set.contains(dep) {
                match unknown_mode {
                    UnknownDependencyMode::Error => {
                        return Err(DagError::UnknownDependency {
                            node: node_id.clone(),
                            dependency: dep.to_string(),
                        });
                    }
                    UnknownDependencyMode::Ignore => continue,
                    UnknownDependencyMode::Block => {
                        bump(&mut in_degree, node_id);
                        continue;
                    }
                }
            }
            bump(&mut in_degree, node_id);
            if let Some(children) = children.get_mut(dep) {
                children.push(node_id.clone());
            }
        }
    }

    Ok(IndexedEdges {
        in_degree,
        children,
    })
}

fn bump(in_degree: &mut HashMap<String, usize>, node_id: &str) {
    if let Some(degree) = in_degree.get_mut(node_id) {
        *degree = degree.saturating_add(1);
    }
}

fn collect_waves(
    ordered: Vec<String>,
    mut edges: IndexedEdges,
    cycle_mode: CycleMode,
    sort_layers: bool,
) -> Result<Vec<Vec<String>>, DagError> {
    let mut remaining = ordered;
    let mut layers = Vec::new();

    while !remaining.is_empty() {
        let mut layer_ids: Vec<String> = remaining
            .iter()
            .filter(|node_id| edges.in_degree.get(node_id.as_str()).copied().unwrap_or(0) == 0)
            .cloned()
            .collect();
        if sort_layers {
            layer_ids.sort();
        }
        if layer_ids.is_empty() {
            match cycle_mode {
                CycleMode::Error => {
                    remaining.sort();
                    return Err(DagError::Cycle { remaining });
                }
                CycleMode::Remaining => {
                    layer_ids = remaining.clone();
                    if sort_layers {
                        layer_ids.sort();
                    }
                }
            }
        }

        let layer_set: HashSet<&str> = layer_ids.iter().map(String::as_str).collect();
        remaining.retain(|node_id| !layer_set.contains(node_id.as_str()));
        for node_id in &layer_ids {
            let Some(children) = edges.children.get(node_id) else {
                continue;
            };
            for child in children {
                if let Some(degree) = edges.in_degree.get_mut(child) {
                    *degree = degree.saturating_sub(1);
                }
            }
        }
        layers.push(layer_ids);
    }

    Ok(layers)
}

#[cfg(test)]
mod tests {
    use super::{CycleMode, DagError, UnknownDependencyMode, topological_layers};
    use std::collections::BTreeMap;

    fn deps(edges: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
        edges
            .iter()
            .map(|(id, deps)| {
                (
                    (*id).to_string(),
                    deps.iter().map(|dep| (*dep).to_string()).collect(),
                )
            })
            .collect()
    }

    fn wave(
        ids: &[&str],
        edges: &[(&str, &[&str])],
        unknown_mode: UnknownDependencyMode,
        cycle_mode: CycleMode,
        sort_layers: bool,
    ) -> Result<Vec<Vec<String>>, DagError> {
        topological_layers(ids, &deps(edges), unknown_mode, cycle_mode, sort_layers)
    }

    fn names(layers: &[&[&str]]) -> Vec<Vec<String>> {
        layers
            .iter()
            .map(|layer| layer.iter().map(|id| (*id).to_string()).collect())
            .collect()
    }

    #[test]
    fn mode_matrix_matches_each_unknown_and_cycle_rule() {
        let blocked = &[("ready", &[][..]), ("blocked", &["missing"][..])];
        assert_eq!(
            wave(
                &["ready", "blocked"],
                blocked,
                UnknownDependencyMode::Block,
                CycleMode::Error,
                false,
            ),
            Err(DagError::Cycle {
                remaining: vec!["blocked".to_string()],
            }),
        );
        assert_eq!(
            wave(
                &["blocked", "ready"],
                blocked,
                UnknownDependencyMode::Block,
                CycleMode::Remaining,
                false,
            ),
            Ok(names(&[&["ready"], &["blocked"]])),
        );
        assert_eq!(
            wave(
                &["child"],
                &[("child", &["outside"])],
                UnknownDependencyMode::Ignore,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["child"]])),
        );
        assert_eq!(
            wave(
                &["n"],
                &[("n", &["missing"])],
                UnknownDependencyMode::Error,
                CycleMode::Remaining,
                false,
            ),
            Err(DagError::UnknownDependency {
                node: "n".to_string(),
                dependency: "missing".to_string(),
            }),
        );
    }

    #[test]
    fn rejects_duplicate_nodes_and_reports_cycles() {
        assert_eq!(
            wave(
                &["a", "b", "a"],
                &[],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Err(DagError::DuplicateNode("a".to_string())),
        );
        assert_eq!(
            wave(
                &["a"],
                &[("a", &["a"])],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Err(DagError::Cycle {
                remaining: vec!["a".to_string()],
            }),
        );
        assert_eq!(
            wave(
                &["b", "a"],
                &[("a", &["b"]), ("b", &["a"])],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                false,
            ),
            Err(DagError::Cycle {
                remaining: vec!["a".to_string(), "b".to_string()],
            }),
        );
        assert_eq!(
            wave(
                &["c", "a", "b"],
                &[("a", &["c"]), ("b", &["a"]), ("c", &["b"])],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Err(DagError::Cycle {
                remaining: vec!["a".to_string(), "b".to_string(), "c".to_string()],
            }),
        );
    }

    #[test]
    fn duplicate_edges_resolve_and_self_loop_can_fall_back() {
        let repeated: &[&str] = &["a", "a"];
        assert_eq!(
            wave(
                &["a", "b"],
                &[("b", repeated)],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                false,
            ),
            Ok(names(&[&["a"], &["b"]])),
        );
        assert_eq!(
            wave(
                &["a"],
                &[("a", &["a", "a"])],
                UnknownDependencyMode::Error,
                CycleMode::Remaining,
                true,
            ),
            Ok(names(&[&["a"]])),
        );
    }

    #[test]
    fn topologies_keep_or_sort_wave_order() {
        let empty: BTreeMap<String, Vec<String>> = BTreeMap::new();
        assert_eq!(
            topological_layers(
                std::iter::empty::<&str>(),
                &empty,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Ok(Vec::new()),
        );
        assert_eq!(
            wave(
                &["solo"],
                &[],
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["solo"]])),
        );

        let pipeline = &[("b", &["a"][..]), ("c", &["b"][..]), ("d", &["c"][..])];
        assert_eq!(
            wave(
                &["a", "b", "c", "d"],
                pipeline,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["a"], &["b"], &["c"], &["d"]])),
        );

        let star = &[
            ("L3", &["center"][..]),
            ("L1", &["center"][..]),
            ("L2", &["center"][..]),
        ];
        assert_eq!(
            wave(
                &["center", "L3", "L1", "L2"],
                star,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                false,
            ),
            Ok(names(&[&["center"], &["L3", "L1", "L2"]])),
        );
        assert_eq!(
            wave(
                &["center", "L3", "L1", "L2"],
                star,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["center"], &["L1", "L2", "L3"]])),
        );

        let diamond = &[("c", &["a"][..]), ("b", &["a"][..]), ("d", &["b", "c"][..])];
        assert_eq!(
            wave(
                &["a", "c", "b", "d"],
                diamond,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                false,
            ),
            Ok(names(&[&["a"], &["c", "b"], &["d"]])),
        );
        assert_eq!(
            wave(
                &["a", "c", "b", "d"],
                diamond,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["a"], &["b", "c"], &["d"]])),
        );

        let mesh = &[("c", &["b", "a"][..]), ("d", &["c"][..])];
        assert_eq!(
            wave(
                &["b", "a", "d", "c"],
                mesh,
                UnknownDependencyMode::Ignore,
                CycleMode::Error,
                false,
            ),
            Ok(names(&[&["b", "a"], &["c"], &["d"]])),
        );
        assert_eq!(
            wave(
                &["b", "a"],
                &[("a", &["b"]), ("b", &["a"])],
                UnknownDependencyMode::Error,
                CycleMode::Remaining,
                false,
            ),
            Ok(names(&[&["b", "a"]])),
        );
        assert_eq!(
            wave(
                &["b", "a"],
                &[("a", &["b"]), ("b", &["a"])],
                UnknownDependencyMode::Error,
                CycleMode::Remaining,
                true,
            ),
            Ok(names(&[&["a", "b"]])),
        );
    }

    #[test]
    fn string_and_str_collections_share_one_signature() {
        let ids = vec!["a".to_string(), "b".to_string()];
        let mut owned: BTreeMap<String, Vec<&str>> = BTreeMap::new();
        owned.insert("a".to_string(), Vec::new());
        owned.insert("b".to_string(), vec!["a"]);
        assert_eq!(
            topological_layers(
                &ids,
                &owned,
                UnknownDependencyMode::Error,
                CycleMode::Error,
                false,
            ),
            Ok(names(&[&["a"], &["b"]])),
        );

        let slice: &[&str] = &["b", "a"];
        let none: &[&str] = &[];
        let repeated: &[&str] = &["a", "a"];
        let mut borrowed: BTreeMap<String, &[&str]> = BTreeMap::new();
        borrowed.insert("a".to_string(), none);
        borrowed.insert("b".to_string(), repeated);
        assert_eq!(
            topological_layers(
                slice,
                &borrowed,
                UnknownDependencyMode::Block,
                CycleMode::Error,
                true,
            ),
            Ok(names(&[&["a"], &["b"]])),
        );
    }
}
