//! [`SharedMap`]: a dependency-free persistent (structurally shared) B+-tree
//! with a `BTreeMap`-compatible API subset (#3220).
//!
//! `Engine::snapshot()` clones the whole [`crate::State`] on the engine actor.
//! With `std::collections::BTreeMap` that clone is O(live state). A
//! `SharedMap` keeps its nodes behind `Arc`, so `clone()` is O(1): the two
//! copies share every node until one of them is written, and a write copies
//! only the root-to-leaf path it touches (`Arc::make_mut`), O(log n) nodes.
//!
//! Semantics are those of `BTreeMap`: keys are unique and iterate in ascending
//! `Ord` order. `tests/shared_map_refinement.rs` pins that with a property test
//! that runs random operation sequences against both maps. Under the `serde`
//! feature the map serializes exactly like a `BTreeMap` (an ordered map of its
//! entries), so a snapshot written with either type is byte-identical.
//!
//! This is a storage collection for engine state, not a kernel input: kernels
//! keep taking dense slices (see the provable-code guidance in `AGENTS.md`).

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

/// Maximum entries in a leaf / children in an internal node.
const MAX: usize = 32;
/// Minimum occupancy of a non-root node; below it the node is merged with
/// (or refilled from) a sibling.
const MIN: usize = MAX / 4;

#[derive(Clone)]
enum Node<K, V> {
    /// Each value sits behind its own `Arc`, so copying a shared leaf on
    /// write bumps refcounts instead of deep-cloning unrelated (possibly
    /// large) neighbour values; only the value actually written is cloned.
    Leaf(Vec<(K, Arc<V>)>),
    /// `keys[i]` is the smallest key reachable through `children[i + 1]`;
    /// `keys.len() + 1 == children.len()`.
    Internal {
        keys: Vec<K>,
        children: Vec<Arc<Node<K, V>>>,
    },
}

impl<K, V> Node<K, V> {
    fn width(&self) -> usize {
        match self {
            Node::Leaf(e) => e.len(),
            Node::Internal { children, .. } => children.len(),
        }
    }
}

impl<K: Ord + fmt::Debug, V> SharedMap<K, V> {
    /// Checks the structural B+-tree invariants (#3578): keys strictly
    /// ascending; every separator `keys[i]` bounds its neighbours
    /// (`children[i]` < `keys[i]` <= `children[i + 1]`); `keys.len() + 1 ==
    /// children.len()`; every node holds at most `MAX` entries/children and
    /// every non-root node at least `MIN`; an internal root has at least two
    /// children; all leaves sit at the same depth; no node is empty; and the
    /// cached `len` equals the entry count. Returns the first violation.
    ///
    /// Test-only: the refinement test asserts it after every operation.
    #[doc(hidden)]
    pub fn check_invariants(&self) -> Result<(), String> {
        let Some(root) = self.root.as_deref() else {
            return if self.len == 0 {
                Ok(())
            } else {
                Err(format!("empty tree but len = {}", self.len))
            };
        };
        if let Node::Internal { children, .. } = root {
            if children.len() < 2 {
                return Err(format!("internal root has {} children", children.len()));
            }
        }
        let mut leaf_depth = None;
        let mut count = 0usize;
        check_node(root, true, 0, None, None, &mut leaf_depth, &mut count)?;
        if count != self.len {
            return Err(format!("len = {} but tree holds {count}", self.len));
        }
        Ok(())
    }
}

/// Recursive worker for [`SharedMap::check_invariants`]: `lo` is an inclusive
/// lower bound and `hi` an exclusive upper bound on every key in `node`.
fn check_node<K: Ord + fmt::Debug, V>(
    node: &Node<K, V>,
    is_root: bool,
    depth: usize,
    lo: Option<&K>,
    hi: Option<&K>,
    leaf_depth: &mut Option<usize>,
    count: &mut usize,
) -> Result<(), String> {
    let width = node.width();
    if width == 0 {
        return Err(format!("empty node at depth {depth}"));
    }
    if width > MAX {
        return Err(format!("node at depth {depth} overfull: {width} > {MAX}"));
    }
    if !is_root && width < MIN {
        return Err(format!("node at depth {depth} underfull: {width} < {MIN}"));
    }
    let in_bounds = |k: &K| lo.is_none_or(|l| k >= l) && hi.is_none_or(|h| k < h);
    match node {
        Node::Leaf(entries) => {
            match *leaf_depth {
                None => *leaf_depth = Some(depth),
                Some(d) if d != depth => {
                    return Err(format!("leaves at depths {d} and {depth}"));
                }
                Some(_) => {}
            }
            for w in entries.windows(2) {
                if w[0].0 >= w[1].0 {
                    return Err(format!(
                        "leaf keys not ascending: {:?} >= {:?}",
                        w[0].0, w[1].0
                    ));
                }
            }
            for (k, _) in entries {
                if !in_bounds(k) {
                    return Err(format!("leaf key {k:?} outside [{lo:?}, {hi:?})"));
                }
            }
            *count = count.saturating_add(entries.len());
        }
        Node::Internal { keys, children } => {
            if keys.len().saturating_add(1) != children.len() {
                return Err(format!(
                    "{} separators for {} children",
                    keys.len(),
                    children.len()
                ));
            }
            for w in keys.windows(2) {
                if w[0] >= w[1] {
                    return Err(format!(
                        "separators not ascending: {:?} >= {:?}",
                        w[0], w[1]
                    ));
                }
            }
            for k in keys {
                if !in_bounds(k) {
                    return Err(format!("separator {k:?} outside [{lo:?}, {hi:?})"));
                }
            }
            for (i, child) in children.iter().enumerate() {
                let clo = if i == 0 { lo } else { keys.get(i - 1) };
                let chi = if i == keys.len() { hi } else { keys.get(i) };
                check_node(
                    child,
                    false,
                    depth.saturating_add(1),
                    clo,
                    chi,
                    leaf_depth,
                    count,
                )?;
            }
        }
    }
    Ok(())
}

/// Index of the child of an internal node that may hold `key`.
fn child_index<K: Borrow<Q>, Q: Ord + ?Sized>(keys: &[K], key: &Q) -> usize {
    // Number of separators <= key.
    keys.partition_point(|k| k.borrow() <= key)
}

/// A persistent ordered map; see the module docs.
pub struct SharedMap<K, V> {
    root: Option<Arc<Node<K, V>>>,
    len: usize,
}

impl<K, V> Clone for SharedMap<K, V> {
    fn clone(&self) -> Self {
        SharedMap {
            root: self.root.clone(),
            len: self.len,
        }
    }
}

impl<K, V> Default for SharedMap<K, V> {
    fn default() -> Self {
        SharedMap { root: None, len: 0 }
    }
}

impl<K, V> SharedMap<K, V> {
    /// An empty map.
    pub const fn new() -> Self {
        SharedMap { root: None, len: 0 }
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the map has no entries.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of internal levels above the leaves (0 for a single leaf or an
    /// empty map). Test-only introspection for boundary tests (#3578).
    #[doc(hidden)]
    pub fn depth(&self) -> usize {
        let mut d = 0usize;
        let mut node = self.root.as_deref();
        while let Some(Node::Internal { children, .. }) = node {
            d = d.saturating_add(1);
            node = children.first().map(|c| &**c);
        }
        d
    }

    /// Remove every entry.
    pub fn clear(&mut self) {
        self.root = None;
        self.len = 0;
    }

    /// Ascending iterator over the entries.
    pub fn iter(&self) -> Iter<'_, K, V> {
        let mut it = Iter {
            stack: Vec::new(),
            back: Vec::new(),
            remaining: self.len,
        };
        if let Some(root) = &self.root {
            it.stack.push(Frame {
                node: root,
                lo: 0,
                hi: root.width(),
            });
            it.back.push(Frame {
                node: root,
                lo: 0,
                hi: root.width(),
            });
        }
        it
    }

    /// Ascending iterator over the keys.
    pub fn keys(&self) -> Keys<'_, K, V> {
        Keys(self.iter())
    }

    /// Ascending iterator over the values.
    pub fn values(&self) -> Values<'_, K, V> {
        Values(self.iter())
    }

    /// The entry with the smallest key.
    pub fn first_key_value(&self) -> Option<(&K, &V)> {
        self.iter().next()
    }

    /// The entry with the largest key.
    pub fn last_key_value(&self) -> Option<(&K, &V)> {
        self.iter().next_back()
    }
}

impl<K: Ord, V> SharedMap<K, V> {
    /// The value for `key`.
    pub fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.get_key_value(key).map(|(_, v)| v)
    }

    /// The stored key and value for `key`.
    pub fn get_key_value<Q: Ord + ?Sized>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
    {
        let mut node = self.root.as_deref()?;
        loop {
            match node {
                Node::Internal { keys, children } => node = children.get(child_index(keys, key))?,
                Node::Leaf(entries) => {
                    let i = entries
                        .binary_search_by(|(k, _)| k.borrow().cmp(key))
                        .ok()?;
                    return entries.get(i).map(|(k, v)| (k, &**v));
                }
            }
        }
    }

    /// Whether `key` is present.
    pub fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.get(key).is_some()
    }

    /// Ascending iterator over the entries whose keys fall in `range`.
    pub fn range<Q: Ord + ?Sized, R: RangeBounds<Q>>(&self, range: R) -> Range<'_, K, V>
    where
        K: Borrow<Q>,
    {
        let Some(root) = self.root.as_deref() else {
            // Like `BTreeMap`, an empty map answers any bounds with nothing.
            return Range {
                front: Vec::new(),
                back: Vec::new(),
                front_stop: None,
                back_stop: None,
            };
        };
        check_range_bounds(range.start_bound(), range.end_bound());
        // Position of the first entry in range (a gap between entries).
        let start = |keys: &[K]| match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(s) | Bound::Excluded(s) => child_index(keys, s),
        };
        let start_leaf = |e: &[(K, Arc<V>)]| match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(s) => e.partition_point(|(k, _)| k.borrow() < s),
            Bound::Excluded(s) => e.partition_point(|(k, _)| k.borrow() <= s),
        };
        // Position just past the last entry in range.
        let end = |keys: &[K]| match range.end_bound() {
            Bound::Unbounded => keys.len(),
            Bound::Included(e) | Bound::Excluded(e) => child_index(keys, e),
        };
        let end_leaf = |es: &[(K, Arc<V>)]| match range.end_bound() {
            Bound::Unbounded => es.len(),
            Bound::Included(e) => es.partition_point(|(k, _)| k.borrow() <= e),
            Bound::Excluded(e) => es.partition_point(|(k, _)| k.borrow() < e),
        };
        let (front, mut before_start) = seek(root, start, start_leaf);
        let (mut after_end, back) = seek(root, end, end_leaf);
        Range {
            front,
            back,
            front_stop: step_fwd(&mut after_end).map(addr),
            back_stop: step_bwd(&mut before_start).map(addr),
        }
    }

    /// Insert `key -> value`, returning the previous value.
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        K: Clone,
        V: Clone,
    {
        let root = match &mut self.root {
            Some(r) => r,
            None => {
                self.root = Some(Arc::new(Node::Leaf(vec![(key, Arc::new(value))])));
                self.len = 1;
                return None;
            }
        };
        let (old, split) = insert_rec(Arc::make_mut(root), key, value);
        if let Some((sep, right)) = split {
            let left = root.clone();
            *root = Arc::new(Node::Internal {
                keys: vec![sep],
                children: vec![left, right],
            });
        }
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    /// Mutable access to the value for `key` (copies the shared path).
    pub fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
    {
        if !self.contains_key(key) {
            return None;
        }
        let mut node = Arc::make_mut(self.root.as_mut()?);
        loop {
            match node {
                Node::Internal { keys, children } => {
                    let i = child_index(keys, key);
                    node = Arc::make_mut(children.get_mut(i)?);
                }
                Node::Leaf(entries) => {
                    let i = entries
                        .binary_search_by(|(k, _)| k.borrow().cmp(key))
                        .ok()?;
                    return entries.get_mut(i).map(|(_, v)| Arc::make_mut(v));
                }
            }
        }
    }

    /// Remove `key`, returning its value.
    pub fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
    {
        self.remove_entry(key).map(|(_, v)| v)
    }

    /// Remove `key`, returning the stored key and value.
    pub fn remove_entry<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<(K, V)>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
    {
        self.remove_shared(key).map(|(k, v)| (k, unwrap_value(v)))
    }

    /// Remove `key`, returning its value still in its `Arc`: a caller that
    /// discards it never deep-copies a value a snapshot still shares.
    fn remove_shared<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<(K, Arc<V>)>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
    {
        if !self.contains_key(key) {
            return None;
        }
        let root = self.root.as_mut()?;
        let out = remove_rec(Arc::make_mut(root), key);
        if out.is_some() {
            self.len -= 1;
        }
        // Shrink the root: drop an empty leaf, collapse a one-child internal.
        loop {
            let replace = match self.root.as_deref() {
                Some(Node::Leaf(e)) if e.is_empty() => Some(None),
                Some(Node::Internal { children, .. }) if children.len() == 1 => {
                    Some(children.first().cloned())
                }
                _ => None,
            };
            match replace {
                Some(r) => self.root = r,
                None => break,
            }
        }
        out
    }

    /// Remove and return the entry with the smallest key.
    pub fn pop_first(&mut self) -> Option<(K, V)>
    where
        K: Clone,
        V: Clone,
    {
        let k = self.first_key_value()?.0.clone();
        self.remove_entry(&k)
    }

    /// Remove and return the entry with the largest key.
    pub fn pop_last(&mut self) -> Option<(K, V)>
    where
        K: Clone,
        V: Clone,
    {
        let k = self.last_key_value()?.0.clone();
        self.remove_entry(&k)
    }

    /// The entry for `key`, for in-place insert-or-update.
    pub fn entry(&mut self, key: K) -> Entry<'_, K, V>
    where
        K: Clone,
        V: Clone,
    {
        if self.contains_key(&key) {
            Entry::Occupied(OccupiedEntry { map: self, key })
        } else {
            Entry::Vacant(VacantEntry { map: self, key })
        }
    }

    /// Keep only the entries for which `f` returns true.
    ///
    /// Unlike `BTreeMap::retain`, the predicate sees `&V` (as `Vec::retain`
    /// does): a read-only filter must not copy every shared node, so only the
    /// paths to removed entries are written. Use [`SharedMap::retain_mut`]
    /// when the predicate must mutate.
    pub fn retain<F: FnMut(&K, &V) -> bool>(&mut self, mut f: F)
    where
        K: Clone,
        V: Clone,
    {
        let mut keep = Vec::with_capacity(self.len);
        for (k, v) in self.iter() {
            keep.push(f(k, v));
        }
        self.apply_keep(&keep);
    }

    /// `BTreeMap::retain`'s contract: keep the entries for which `f` returns
    /// true, letting it mutate values. Copies every shared node (and value) it
    /// visits; prefer [`SharedMap::retain`] for read-only predicates.
    pub fn retain_mut<F: FnMut(&K, &mut V) -> bool>(&mut self, mut f: F)
    where
        K: Clone,
        V: Clone,
    {
        let mut keep = Vec::with_capacity(self.len);
        for (k, v) in self.iter_mut() {
            keep.push(f(k, v));
        }
        self.apply_keep(&keep);
    }

    /// Drop the entries whose ascending-order position is `false` in `keep`.
    ///
    /// A few rejections are removed in place (O(k log n), unchanged subtrees
    /// stay shared with any snapshot). A bulk purge instead rebuilds the tree
    /// bottom-up from the survivors in one O(n) pass, so it never pays a root
    /// lookup per rejected entry; values keep their `Arc`, so no value is
    /// deep-cloned either way (#3220).
    fn apply_keep(&mut self, keep: &[bool])
    where
        K: Clone,
        V: Clone,
    {
        let rejected = keep.iter().filter(|k| !**k).count();
        if rejected == 0 {
            return;
        }
        if rejected.saturating_mul(BULK_RETAIN_RATIO) < self.len {
            let drop_keys: Vec<K> = self
                .iter()
                .zip(keep)
                .filter(|(_, k)| !**k)
                .map(|((k, _), _)| k.clone())
                .collect();
            for k in drop_keys {
                self.remove_shared(&k);
            }
            return;
        }
        let mut survivors = Vec::with_capacity(self.len - rejected);
        if let Some(root) = &self.root {
            collect_shared(root, &mut survivors);
        }
        let survivors: Vec<(K, Arc<V>)> = survivors
            .into_iter()
            .zip(keep)
            .filter(|(_, k)| **k)
            .map(|(e, _)| e)
            .collect();
        self.len = survivors.len();
        self.root = build_sorted(survivors);
    }

    /// Ascending iterator with mutable values (copies every shared node it
    /// visits).
    pub fn iter_mut(&mut self) -> IterMut<'_, K, V>
    where
        K: Clone,
        V: Clone,
    {
        let mut it = IterMut {
            nodes: Vec::new(),
            leaf: None,
            remaining: self.len,
        };
        if let Some(root) = &mut self.root {
            it.push(Arc::make_mut(root));
        }
        it
    }

    /// Mutate, in ascending key order, only the values `pred` selects.
    ///
    /// Unlike a filtered `values_mut()` scan, this decides through shared
    /// (read-only) iteration and copies a snapshot-shared value only when it is
    /// actually selected, so a selective update on the engine actor never
    /// deep-clones the unmatched backlog. Use it for every "scan, then change
    /// the few that match" pass over a [`SharedMap`] (#3220).
    pub fn update_where<P, F>(&mut self, mut pred: P, mut f: F)
    where
        K: Clone,
        V: Clone,
        P: FnMut(&K, &V) -> bool,
        F: FnMut(&K, &mut V),
    {
        let keys: Vec<K> = self
            .iter()
            .filter(|(k, v)| pred(k, v))
            .map(|(k, _)| k.clone())
            .collect();
        for k in &keys {
            if let Some(v) = self.get_mut(k) {
                f(k, v);
            }
        }
    }

    /// Ascending iterator over mutable values.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V>
    where
        K: Clone,
        V: Clone,
    {
        self.iter_mut().map(|(_, v)| v)
    }
}

/// Reject the bounds `BTreeMap::range` rejects (with its panics): a start
/// past the end, or equal bounds that are both excluded. Without this the two
/// range cursors would start on opposite sides of each other's stop markers
/// and yield entries outside the range.
fn check_range_bounds<Q: Ord + ?Sized>(start: Bound<&Q>, end: Bound<&Q>) {
    match (start, end) {
        (Bound::Excluded(s), Bound::Excluded(e)) if s == e => {
            invalid_range("range start and end are equal and excluded in SharedMap")
        }
        (Bound::Included(s) | Bound::Excluded(s), Bound::Included(e) | Bound::Excluded(e))
            if s > e =>
        {
            invalid_range("range start is greater than range end in SharedMap")
        }
        _ => {}
    }
}

#[cold]
#[allow(clippy::panic, reason = "mirrors BTreeMap::range's contract")]
fn invalid_range(msg: &str) -> ! {
    panic!("{msg}")
}

/// `retain` rebuilds in bulk once at least one entry in this many is rejected.
const BULK_RETAIN_RATIO: usize = 8;

/// Append every entry of `node`, in ascending order, sharing the values.
fn collect_shared<K: Clone, V>(node: &Node<K, V>, out: &mut Vec<(K, Arc<V>)>) {
    match node {
        Node::Leaf(e) => out.extend(e.iter().map(|(k, v)| (k.clone(), Arc::clone(v)))),
        Node::Internal { children, .. } => {
            for c in children {
                collect_shared(c, out);
            }
        }
    }
}

/// Split `n` items into the fewest groups of at most `MAX`, sized evenly (so
/// every group of a multi-group level holds at least `MAX / 2 >= MIN`).
fn group_sizes(n: usize) -> Vec<usize> {
    let groups = n.div_ceil(MAX).max(1);
    (0..groups)
        .map(|i| n / groups + usize::from(i < n % groups))
        .collect()
}

/// Build a balanced tree from entries in strictly ascending key order.
fn build_sorted<K: Clone, V>(entries: Vec<(K, Arc<V>)>) -> Option<Arc<Node<K, V>>> {
    if entries.is_empty() {
        return None;
    }
    // Each level holds (smallest key of the subtree, subtree).
    let mut level: Vec<(K, Arc<Node<K, V>>)> = Vec::new();
    let mut it = entries.into_iter();
    for size in group_sizes(it.len()) {
        let leaf: Vec<(K, Arc<V>)> = it.by_ref().take(size).collect();
        let Some((min, _)) = leaf.first() else {
            continue;
        };
        level.push((min.clone(), Arc::new(Node::Leaf(leaf))));
    }
    while level.len() > 1 {
        let mut next = Vec::new();
        let mut it = level.into_iter();
        for size in group_sizes(it.len()) {
            let group: Vec<(K, Arc<Node<K, V>>)> = it.by_ref().take(size).collect();
            let mut group = group.into_iter();
            let Some((min, first)) = group.next() else {
                continue;
            };
            let mut keys = Vec::with_capacity(size.saturating_sub(1));
            let mut children = Vec::with_capacity(size);
            children.push(first);
            for (k, c) in group {
                keys.push(k);
                children.push(c);
            }
            next.push((min, Arc::new(Node::Internal { keys, children })));
        }
        level = next;
    }
    level.pop().map(|(_, n)| n)
}

/// Take a value out of its `Arc`, cloning only if another map still shares it.
fn unwrap_value<V: Clone>(v: Arc<V>) -> V {
    Arc::try_unwrap(v).unwrap_or_else(|a| (*a).clone())
}

/// The new right sibling (and its separator key) produced by a node split.
type Split<K, V> = Option<(K, Arc<Node<K, V>>)>;

fn insert_rec<K: Ord + Clone, V: Clone>(
    node: &mut Node<K, V>,
    key: K,
    value: V,
) -> (Option<V>, Split<K, V>) {
    match node {
        Node::Leaf(entries) => match entries.binary_search_by(|(k, _)| k.cmp(&key)) {
            Ok(i) => match entries.get_mut(i) {
                Some(slot) => (
                    Some(unwrap_value(std::mem::replace(
                        &mut slot.1,
                        Arc::new(value),
                    ))),
                    None,
                ),
                None => (None, None),
            },
            Err(i) => {
                entries.insert(i, (key, Arc::new(value)));
                if entries.len() > MAX {
                    let right = entries.split_off(entries.len() / 2);
                    let sep = match right.first() {
                        Some((k, _)) => k.clone(),
                        None => return (None, None),
                    };
                    (None, Some((sep, Arc::new(Node::Leaf(right)))))
                } else {
                    (None, None)
                }
            }
        },
        Node::Internal { keys, children } => {
            let i = child_index(keys, &key);
            let Some(child) = children.get_mut(i) else {
                return (None, None);
            };
            let (old, split) = insert_rec(Arc::make_mut(child), key, value);
            if let Some((sep, right)) = split {
                keys.insert(i, sep);
                children.insert(i + 1, right);
                if children.len() > MAX {
                    let mid = children.len() / 2;
                    let right_children = children.split_off(mid);
                    // keys[mid - 1] moves up; keys after it go right.
                    let mut right_keys = keys.split_off(mid - 1);
                    let up = right_keys.remove(0);
                    let right = Node::Internal {
                        keys: right_keys,
                        children: right_children,
                    };
                    return (old, Some((up, Arc::new(right))));
                }
            }
            (old, None)
        }
    }
}

fn remove_rec<K: Ord + Clone + Borrow<Q>, V: Clone, Q: Ord + ?Sized>(
    node: &mut Node<K, V>,
    key: &Q,
) -> Option<(K, Arc<V>)> {
    match node {
        Node::Leaf(entries) => {
            let i = entries
                .binary_search_by(|(k, _)| k.borrow().cmp(key))
                .ok()?;
            Some(entries.remove(i))
        }
        Node::Internal { keys, children } => {
            let i = child_index(keys, key);
            let out = remove_rec(Arc::make_mut(children.get_mut(i)?), key);
            if children.get(i).is_some_and(|c| c.width() < MIN) {
                rebalance(keys, children, i);
            }
            out
        }
    }
}

/// Fix an under-full `children[i]` by merging it with a neighbour and, if the
/// merged node is too wide, splitting it back into two halves.
fn rebalance<K: Clone, V: Clone>(keys: &mut Vec<K>, children: &mut Vec<Arc<Node<K, V>>>, i: usize) {
    if children.len() < 2 {
        return;
    }
    // Merge the pair (l, l + 1) that contains i.
    let l = if i + 1 < children.len() { i } else { i - 1 };
    let right = children.remove(l + 1);
    let sep = keys.remove(l);
    let Some(left_arc) = children.get_mut(l) else {
        return;
    };
    let left = Arc::make_mut(left_arc);
    let right = Arc::try_unwrap(right).unwrap_or_else(|a| (*a).clone());
    match (left, right) {
        (Node::Leaf(le), Node::Leaf(mut re)) => {
            le.append(&mut re);
            if le.len() > MAX {
                let r = le.split_off(le.len() / 2);
                if let Some((k, _)) = r.first() {
                    keys.insert(l, k.clone());
                    children.insert(l + 1, Arc::new(Node::Leaf(r)));
                }
            }
        }
        (
            Node::Internal {
                keys: lk,
                children: lc,
            },
            Node::Internal {
                keys: mut rk,
                children: mut rc,
            },
        ) => {
            lk.push(sep);
            lk.append(&mut rk);
            lc.append(&mut rc);
            if lc.len() > MAX {
                let mid = lc.len() / 2;
                let r_children = lc.split_off(mid);
                let mut r_keys = lk.split_off(mid - 1);
                let up = r_keys.remove(0);
                keys.insert(l, up);
                children.insert(
                    l + 1,
                    Arc::new(Node::Internal {
                        keys: r_keys,
                        children: r_children,
                    }),
                );
            }
        }
        // Siblings always have equal height; unreachable by construction.
        (_, r) => {
            keys.insert(l, sep);
            children.insert(l + 1, Arc::new(r));
        }
    }
}

// ---- iteration -------------------------------------------------------------

struct Frame<'a, K, V> {
    node: &'a Node<K, V>,
    /// Next unvisited slot (child or entry) from the front.
    lo: usize,
    /// One past the next unvisited slot from the back.
    hi: usize,
}

/// Ascending (and descending) iterator over a [`SharedMap`].
///
/// Front and back cursors are separate root-to-leaf stacks; `remaining`
/// (the exact count not yet yielded) stops them crossing.
pub struct Iter<'a, K, V> {
    stack: Vec<Frame<'a, K, V>>,
    back: Vec<Frame<'a, K, V>>,
    remaining: usize,
}

impl<K, V> Clone for Frame<'_, K, V> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<K, V> Copy for Frame<'_, K, V> {}

impl<K, V> Clone for Iter<'_, K, V> {
    fn clone(&self) -> Self {
        Iter {
            stack: self.stack.clone(),
            back: self.back.clone(),
            remaining: self.remaining,
        }
    }
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let (k, v) = step_fwd(&mut self.stack)?;
        self.remaining -= 1;
        Some((k, &**v))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<'a, K, V> DoubleEndedIterator for Iter<'a, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let (k, v) = step_bwd(&mut self.back)?;
        self.remaining -= 1;
        Some((k, &**v))
    }
}

impl<K, V> ExactSizeIterator for Iter<'_, K, V> {}
impl<K, V> std::iter::FusedIterator for Iter<'_, K, V> {}

/// Iterator over a key range of a [`SharedMap`].
///
/// Two cursors walk inwards; each stops at the entry the other side has
/// already produced (or at the first entry outside the range). Entries are
/// compared by address only (an integer, never dereferenced).
pub struct Range<'a, K, V> {
    front: Vec<Frame<'a, K, V>>,
    back: Vec<Frame<'a, K, V>>,
    front_stop: Option<usize>,
    back_stop: Option<usize>,
}

impl<'a, K, V> Iterator for Range<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        let e = step_fwd(&mut self.front)?;
        if self.front_stop == Some(addr(e)) {
            self.front.clear();
            self.back.clear();
            return None;
        }
        self.back_stop = Some(addr(e));
        Some((&e.0, &*e.1))
    }
}

impl<K, V> DoubleEndedIterator for Range<'_, K, V> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let e = step_bwd(&mut self.back)?;
        if self.back_stop == Some(addr(e)) {
            self.front.clear();
            self.back.clear();
            return None;
        }
        self.front_stop = Some(addr(e));
        Some((&e.0, &*e.1))
    }
}

impl<K, V> std::iter::FusedIterator for Range<'_, K, V> {}

/// Address identity of an entry (for cursor-meeting checks).
fn addr<K, V>(e: &(K, Arc<V>)) -> usize {
    std::ptr::from_ref(e) as usize
}

/// Root-to-leaf cursor stacks for the gap chosen by `go` (internal nodes) and
/// `leaf` (leaves): `(forward, backward)`.
#[allow(clippy::type_complexity, reason = "a pair of cursor stacks")]
fn seek<'a, K, V>(
    root: &'a Node<K, V>,
    go: impl Fn(&[K]) -> usize,
    leaf: impl Fn(&[(K, Arc<V>)]) -> usize,
) -> (Vec<Frame<'a, K, V>>, Vec<Frame<'a, K, V>>) {
    let (mut fwd, mut bwd) = (Vec::new(), Vec::new());
    let mut node = root;
    loop {
        match node {
            Node::Internal { keys, children } => {
                let j = go(keys);
                fwd.push(Frame {
                    node,
                    lo: j + 1,
                    hi: children.len(),
                });
                bwd.push(Frame { node, lo: 0, hi: j });
                match children.get(j) {
                    Some(c) => node = c,
                    None => return (fwd, bwd),
                }
            }
            Node::Leaf(entries) => {
                let i = leaf(entries);
                fwd.push(Frame {
                    node,
                    lo: i,
                    hi: entries.len(),
                });
                bwd.push(Frame { node, lo: 0, hi: i });
                return (fwd, bwd);
            }
        }
    }
}

fn step_fwd<'a, K, V>(stack: &mut Vec<Frame<'a, K, V>>) -> Option<&'a (K, Arc<V>)> {
    loop {
        let top = stack.last_mut()?;
        if top.lo >= top.hi {
            stack.pop();
            continue;
        }
        let idx = top.lo;
        top.lo += 1;
        let node: &'a Node<K, V> = top.node;
        match node {
            Node::Leaf(entries) => return entries.get(idx),
            Node::Internal { children, .. } => {
                let c: &'a Node<K, V> = children.get(idx)?;
                stack.push(Frame {
                    node: c,
                    lo: 0,
                    hi: c.width(),
                });
            }
        }
    }
}

fn step_bwd<'a, K, V>(stack: &mut Vec<Frame<'a, K, V>>) -> Option<&'a (K, Arc<V>)> {
    loop {
        let top = stack.last_mut()?;
        if top.hi <= top.lo {
            stack.pop();
            continue;
        }
        top.hi -= 1;
        let idx = top.hi;
        let node: &'a Node<K, V> = top.node;
        match node {
            Node::Leaf(entries) => return entries.get(idx),
            Node::Internal { children, .. } => {
                let c: &'a Node<K, V> = children.get(idx)?;
                stack.push(Frame {
                    node: c,
                    lo: 0,
                    hi: c.width(),
                });
            }
        }
    }
}

/// Key iterator of a [`SharedMap`].
#[derive(Clone)]
pub struct Keys<'a, K, V>(Iter<'a, K, V>);

impl<'a, K, V> Iterator for Keys<'a, K, V> {
    type Item = &'a K;
    fn next(&mut self) -> Option<&'a K> {
        self.0.next().map(|(k, _)| k)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<'a, K, V> DoubleEndedIterator for Keys<'a, K, V> {
    fn next_back(&mut self) -> Option<&'a K> {
        self.0.next_back().map(|(k, _)| k)
    }
}

/// Value iterator of a [`SharedMap`].
#[derive(Clone)]
pub struct Values<'a, K, V>(Iter<'a, K, V>);

impl<'a, K, V> Iterator for Values<'a, K, V> {
    type Item = &'a V;
    fn next(&mut self) -> Option<&'a V> {
        self.0.next().map(|(_, v)| v)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<'a, K, V> DoubleEndedIterator for Values<'a, K, V> {
    fn next_back(&mut self) -> Option<&'a V> {
        self.0.next_back().map(|(_, v)| v)
    }
}

/// Mutable-value iterator of a [`SharedMap`].
pub struct IterMut<'a, K, V> {
    nodes: Vec<std::slice::IterMut<'a, Arc<Node<K, V>>>>,
    leaf: Option<std::slice::IterMut<'a, (K, Arc<V>)>>,
    remaining: usize,
}

impl<'a, K: Clone, V: Clone> IterMut<'a, K, V> {
    fn push(&mut self, node: &'a mut Node<K, V>) {
        match node {
            Node::Leaf(entries) => self.leaf = Some(entries.iter_mut()),
            Node::Internal { children, .. } => self.nodes.push(children.iter_mut()),
        }
    }
}

impl<'a, K: Clone, V: Clone> Iterator for IterMut<'a, K, V> {
    type Item = (&'a K, &'a mut V);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(leaf) = &mut self.leaf {
                if let Some((k, v)) = leaf.next() {
                    self.remaining = self.remaining.saturating_sub(1);
                    return Some((&*k, Arc::make_mut(v)));
                }
                self.leaf = None;
            }
            let top = self.nodes.last_mut()?;
            match top.next() {
                Some(child) => self.push(Arc::make_mut(child)),
                None => {
                    self.nodes.pop();
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

/// Owning iterator of a [`SharedMap`]. Entries of unshared leaves are moved
/// out; entries of snapshot-shared leaves are copied one at a time as they are
/// yielded (#3424), so a partly consumed iterator never copies, or buffers,
/// the rest of a shared leaf.
pub struct IntoIter<K, V> {
    /// Subtrees not yet expanded, in ascending order.
    pending: std::collections::VecDeque<Arc<Node<K, V>>>,
    front: Option<LeafCursor<K, V>>,
    back: Option<LeafCursor<K, V>>,
    remaining: usize,
}

/// The not-yet-yielded entries of one opened leaf.
enum LeafCursor<K, V> {
    /// The leaf was uniquely owned: its entries are moved out.
    Owned(std::vec::IntoIter<(K, Arc<V>)>),
    /// The leaf is still shared (with a snapshot): entries `lo..hi` remain,
    /// read in place and copied only when yielded.
    Shared {
        node: Arc<Node<K, V>>,
        lo: usize,
        hi: usize,
    },
}

impl<K: Clone, V> LeafCursor<K, V> {
    fn take(node: &Arc<Node<K, V>>, i: usize) -> Option<(K, Arc<V>)> {
        match &**node {
            Node::Leaf(e) => e.get(i).map(|(k, v)| (k.clone(), Arc::clone(v))),
            Node::Internal { .. } => None,
        }
    }

    fn next_front(&mut self) -> Option<(K, Arc<V>)> {
        match self {
            LeafCursor::Owned(it) => it.next(),
            LeafCursor::Shared { node, lo, hi } => {
                if *lo >= *hi {
                    return None;
                }
                let e = Self::take(node, *lo);
                *lo += 1;
                e
            }
        }
    }

    fn next_back(&mut self) -> Option<(K, Arc<V>)> {
        match self {
            LeafCursor::Owned(it) => it.next_back(),
            LeafCursor::Shared { node, lo, hi } => {
                if *lo >= *hi {
                    return None;
                }
                *hi -= 1;
                Self::take(node, *hi)
            }
        }
    }
}

/// Open a subtree: a cursor over its entries (moved if unshared, else read in
/// place) or its children.
enum Opened<K, V> {
    Leaf(LeafCursor<K, V>),
    Children(Vec<Arc<Node<K, V>>>),
}

fn open<K: Clone, V>(node: Arc<Node<K, V>>) -> Opened<K, V> {
    match Arc::try_unwrap(node) {
        Ok(Node::Leaf(e)) => Opened::Leaf(LeafCursor::Owned(e.into_iter())),
        Ok(Node::Internal { children, .. }) => Opened::Children(children),
        Err(shared) => match &*shared {
            Node::Leaf(e) => {
                let hi = e.len();
                Opened::Leaf(LeafCursor::Shared {
                    node: shared,
                    lo: 0,
                    hi,
                })
            }
            Node::Internal { children, .. } => Opened::Children(children.clone()),
        },
    }
}

impl<K: Clone, V: Clone> Iterator for IntoIter<K, V> {
    type Item = (K, V);
    fn next(&mut self) -> Option<(K, V)> {
        loop {
            if let Some((k, v)) = self.front.as_mut().and_then(LeafCursor::next_front) {
                self.remaining = self.remaining.saturating_sub(1);
                return Some((k, unwrap_value(v)));
            }
            self.front = None;
            match self.pending.pop_front() {
                Some(node) => match open(node) {
                    Opened::Leaf(c) => self.front = Some(c),
                    Opened::Children(c) => {
                        for child in c.into_iter().rev() {
                            self.pending.push_front(child);
                        }
                    }
                },
                None => {
                    let (k, v) = self.back.as_mut()?.next_front()?;
                    self.remaining = self.remaining.saturating_sub(1);
                    return Some((k, unwrap_value(v)));
                }
            }
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<K: Clone, V: Clone> DoubleEndedIterator for IntoIter<K, V> {
    fn next_back(&mut self) -> Option<(K, V)> {
        loop {
            if let Some((k, v)) = self.back.as_mut().and_then(LeafCursor::next_back) {
                self.remaining = self.remaining.saturating_sub(1);
                return Some((k, unwrap_value(v)));
            }
            self.back = None;
            match self.pending.pop_back() {
                Some(node) => match open(node) {
                    Opened::Leaf(c) => self.back = Some(c),
                    Opened::Children(c) => self.pending.extend(c),
                },
                None => {
                    let (k, v) = self.front.as_mut()?.next_back()?;
                    self.remaining = self.remaining.saturating_sub(1);
                    return Some((k, unwrap_value(v)));
                }
            }
        }
    }
}

impl<K: Clone, V: Clone> ExactSizeIterator for IntoIter<K, V> {}

impl<K: Clone, V: Clone> SharedMap<K, V> {
    /// Consumes the map, yielding its values in key order (`BTreeMap::into_values`).
    pub fn into_values(self) -> impl Iterator<Item = V> {
        self.into_iter().map(|(_, v)| v)
    }
}

impl<K: Clone, V: Clone> IntoIterator for SharedMap<K, V> {
    type Item = (K, V);
    type IntoIter = IntoIter<K, V>;
    /// Lazy: entries are moved (or, for snapshot-shared nodes, cloned) one
    /// leaf at a time as the iterator advances, never buffered all at once.
    fn into_iter(self) -> IntoIter<K, V> {
        IntoIter {
            pending: self.root.into_iter().collect(),
            front: None,
            back: None,
            remaining: self.len,
        }
    }
}

impl<'a, K, V> IntoIterator for &'a SharedMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Iter<'a, K, V>;
    fn into_iter(self) -> Iter<'a, K, V> {
        self.iter()
    }
}

impl<'a, K: Ord + Clone, V: Clone> IntoIterator for &'a mut SharedMap<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = IterMut<'a, K, V>;
    fn into_iter(self) -> IterMut<'a, K, V> {
        self.iter_mut()
    }
}

// ---- entry API ---------------------------------------------------------------

/// A view into one key of a [`SharedMap`].
pub enum Entry<'a, K: Ord + Clone, V: Clone> {
    /// The key is absent.
    Vacant(VacantEntry<'a, K, V>),
    /// The key is present.
    Occupied(OccupiedEntry<'a, K, V>),
}

/// An absent key of a [`SharedMap`].
pub struct VacantEntry<'a, K: Ord + Clone, V: Clone> {
    map: &'a mut SharedMap<K, V>,
    key: K,
}

/// A present key of a [`SharedMap`].
pub struct OccupiedEntry<'a, K: Ord + Clone, V: Clone> {
    map: &'a mut SharedMap<K, V>,
    key: K,
}

/// `insert` then `get_mut`; the value was just inserted, so the lookup always
/// succeeds. The fallback re-inserts rather than panicking (total by
/// construction).
fn insert_and_get<K: Ord + Clone, V: Clone>(map: &mut SharedMap<K, V>, key: K, value: V) -> &mut V {
    map.insert(key.clone(), value);
    occupied_get(map, &key)
}

fn occupied_get<'a, K: Ord + Clone, V: Clone>(map: &'a mut SharedMap<K, V>, key: &K) -> &'a mut V {
    let mut node = match map.root.as_mut() {
        Some(r) => Arc::make_mut(r),
        None => unreachable_entry(),
    };
    loop {
        match node {
            Node::Internal { keys, children } => {
                let i = child_index(keys, key);
                match children.get_mut(i) {
                    Some(c) => node = Arc::make_mut(c),
                    None => unreachable_entry(),
                }
            }
            Node::Leaf(entries) => {
                return match entries.binary_search_by(|(k, _)| k.cmp(key)) {
                    Ok(i) => match entries.get_mut(i) {
                        Some((_, v)) => Arc::make_mut(v),
                        None => unreachable_entry(),
                    },
                    Err(_) => unreachable_entry(),
                };
            }
        }
    }
}

#[cold]
#[allow(
    clippy::panic,
    reason = "invariant: an entry's key is present in its map"
)]
fn unreachable_entry() -> ! {
    panic!("SharedMap entry invariant violated: key vanished from its map")
}

impl<'a, K: Ord + Clone, V: Clone> Entry<'a, K, V> {
    /// The value, inserting `default` if absent.
    pub fn or_insert(self, default: V) -> &'a mut V {
        self.or_insert_with(|| default)
    }

    /// The value, inserting `f()` if absent.
    pub fn or_insert_with<F: FnOnce() -> V>(self, f: F) -> &'a mut V {
        match self {
            Entry::Occupied(o) => o.into_mut(),
            Entry::Vacant(v) => v.insert(f()),
        }
    }

    /// The value, inserting `V::default()` if absent.
    pub fn or_default(self) -> &'a mut V
    where
        V: Default,
    {
        self.or_insert_with(V::default)
    }

    /// Apply `f` to the value if present.
    pub fn and_modify<F: FnOnce(&mut V)>(self, f: F) -> Self {
        match self {
            Entry::Occupied(mut o) => {
                f(o.get_mut());
                Entry::Occupied(o)
            }
            v => v,
        }
    }

    /// The entry's key.
    pub fn key(&self) -> &K {
        match self {
            Entry::Occupied(o) => o.key(),
            Entry::Vacant(v) => &v.key,
        }
    }
}

impl<'a, K: Ord + Clone, V: Clone> VacantEntry<'a, K, V> {
    /// Insert `value` for this key.
    pub fn insert(self, value: V) -> &'a mut V {
        insert_and_get(self.map, self.key, value)
    }

    /// The entry's key.
    pub fn key(&self) -> &K {
        &self.key
    }
}

impl<'a, K: Ord + Clone, V: Clone> OccupiedEntry<'a, K, V> {
    /// The value.
    pub fn get(&self) -> &V {
        match self.map.get(&self.key) {
            Some(v) => v,
            None => unreachable_entry(),
        }
    }

    /// Mutable access to the value.
    pub fn get_mut(&mut self) -> &mut V {
        occupied_get(self.map, &self.key)
    }

    /// Mutable access to the value with the map's lifetime.
    pub fn into_mut(self) -> &'a mut V {
        occupied_get(self.map, &self.key)
    }

    /// Replace the value, returning the old one.
    pub fn insert(&mut self, value: V) -> V {
        std::mem::replace(self.get_mut(), value)
    }

    /// Remove the entry, returning its value.
    pub fn remove(self) -> V {
        self.remove_entry().1
    }

    /// Remove the entry, returning its key and value.
    pub fn remove_entry(self) -> (K, V) {
        match self.map.remove_entry(&self.key) {
            Some(kv) => kv,
            None => unreachable_entry(),
        }
    }

    /// The stored key (which may differ from the lookup key when `Ord`
    /// ignores some of its fields), as `BTreeMap` returns.
    pub fn key(&self) -> &K {
        match self.map.get_key_value(&self.key) {
            Some((k, _)) => k,
            None => unreachable_entry(),
        }
    }
}

// ---- std traits ---------------------------------------------------------------

impl<K: Ord + Clone, V: Clone> FromIterator<(K, V)> for SharedMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        let mut m = SharedMap::new();
        m.extend(iter);
        m
    }
}

impl<K: Ord + Clone, V: Clone> Extend<(K, V)> for SharedMap<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, iter: I) {
        for (k, v) in iter {
            self.insert(k, v);
        }
    }
}

impl<K: Ord + Clone, V: Clone, const N: usize> From<[(K, V); N]> for SharedMap<K, V> {
    fn from(arr: [(K, V); N]) -> Self {
        arr.into_iter().collect()
    }
}

impl<K: Ord + Clone, V: Clone> From<std::collections::BTreeMap<K, V>> for SharedMap<K, V> {
    fn from(m: std::collections::BTreeMap<K, V>) -> Self {
        m.into_iter().collect()
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for SharedMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}

impl<K: Eq, V: Eq> Eq for SharedMap<K, V> {}

impl<K: PartialOrd, V: PartialOrd> PartialOrd for SharedMap<K, V> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.iter().partial_cmp(other.iter())
    }
}

impl<K: Ord, V: Ord> Ord for SharedMap<K, V> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.iter().cmp(other.iter())
    }
}

impl<K: std::hash::Hash, V: std::hash::Hash> std::hash::Hash for SharedMap<K, V> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_usize(self.len);
        for (k, v) in self {
            k.hash(state);
            v.hash(state);
        }
    }
}

impl<K: fmt::Debug, V: fmt::Debug> fmt::Debug for SharedMap<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K: Ord, Q: Ord + ?Sized, V> std::ops::Index<&Q> for SharedMap<K, V>
where
    K: Borrow<Q>,
{
    type Output = V;
    #[allow(clippy::panic, reason = "mirrors BTreeMap's Index contract")]
    fn index(&self, key: &Q) -> &V {
        match self.get(key) {
            Some(v) => v,
            None => panic!("key not found in SharedMap"),
        }
    }
}

#[cfg(feature = "serde")]
impl<K: serde::Serialize, V: serde::Serialize> serde::Serialize for SharedMap<K, V> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        // Identical to BTreeMap's impl, so snapshots stay byte-identical.
        s.collect_map(self.iter())
    }
}

#[cfg(feature = "serde")]
impl<'de, K, V> serde::Deserialize<'de> for SharedMap<K, V>
where
    K: serde::Deserialize<'de> + Ord + Clone,
    V: serde::Deserialize<'de> + Clone,
{
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        std::collections::BTreeMap::<K, V>::deserialize(d).map(SharedMap::from)
    }
}

// ---- SharedSet -----------------------------------------------------------------

/// A persistent ordered set: a [`SharedMap`] with unit values, with a
/// `BTreeSet`-compatible API subset. Serializes exactly like a `BTreeSet`.
pub struct SharedSet<T> {
    map: SharedMap<T, ()>,
}

impl<T> Clone for SharedSet<T> {
    fn clone(&self) -> Self {
        SharedSet {
            map: self.map.clone(),
        }
    }
}

impl<T> Default for SharedSet<T> {
    fn default() -> Self {
        SharedSet {
            map: SharedMap::new(),
        }
    }
}

impl<T> SharedSet<T> {
    /// An empty set.
    pub const fn new() -> Self {
        SharedSet {
            map: SharedMap::new(),
        }
    }
    /// Number of elements.
    pub fn len(&self) -> usize {
        self.map.len()
    }
    /// Whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
    /// Remove every element.
    pub fn clear(&mut self) {
        self.map.clear();
    }
    /// Ascending iterator.
    pub fn iter(&self) -> Keys<'_, T, ()> {
        self.map.keys()
    }
    /// The smallest element.
    pub fn first(&self) -> Option<&T> {
        self.map.first_key_value().map(|(k, _)| k)
    }
    /// The largest element.
    pub fn last(&self) -> Option<&T> {
        self.map.last_key_value().map(|(k, _)| k)
    }
}

impl<T: Ord + fmt::Debug> SharedSet<T> {
    /// See [`SharedMap::check_invariants`].
    #[doc(hidden)]
    pub fn check_invariants(&self) -> Result<(), String> {
        self.map.check_invariants()
    }
}

impl<T: Ord> SharedSet<T> {
    /// Whether `value` is present.
    pub fn contains<Q: Ord + ?Sized>(&self, value: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        self.map.contains_key(value)
    }
    /// The stored element equal to `value`.
    pub fn get<Q: Ord + ?Sized>(&self, value: &Q) -> Option<&T>
    where
        T: Borrow<Q>,
    {
        self.map.get_key_value(value).map(|(k, _)| k)
    }
    /// Insert `value`; true if it was absent.
    pub fn insert(&mut self, value: T) -> bool
    where
        T: Clone,
    {
        self.map.insert(value, ()).is_none()
    }
    /// Remove `value`; true if it was present.
    pub fn remove<Q: Ord + ?Sized>(&mut self, value: &Q) -> bool
    where
        T: Borrow<Q> + Clone,
    {
        self.map.remove(value).is_some()
    }
    /// Remove and return the stored element equal to `value`.
    pub fn take<Q: Ord + ?Sized>(&mut self, value: &Q) -> Option<T>
    where
        T: Borrow<Q> + Clone,
    {
        self.map.remove_entry(value).map(|(k, _)| k)
    }
    /// Remove and return the smallest element.
    pub fn pop_first(&mut self) -> Option<T>
    where
        T: Clone,
    {
        self.map.pop_first().map(|(k, _)| k)
    }
    /// Remove and return the largest element.
    pub fn pop_last(&mut self) -> Option<T>
    where
        T: Clone,
    {
        self.map.pop_last().map(|(k, _)| k)
    }
    /// Ascending iterator over the elements in `range`.
    pub fn range<Q: Ord + ?Sized, R: RangeBounds<Q>>(&self, range: R) -> SetRange<'_, T>
    where
        T: Borrow<Q>,
    {
        SetRange(self.map.range(range))
    }
    /// Keep only the elements for which `f` returns true.
    ///
    /// Delegates to [`SharedMap::retain`], so removals use its linear-time
    /// bulk rebuild rather than one root lookup per rejected element.
    pub fn retain<F: FnMut(&T) -> bool>(&mut self, mut f: F)
    where
        T: Clone,
    {
        self.map.retain(|k, _| f(k));
    }
}

/// Range iterator of a [`SharedSet`].
pub struct SetRange<'a, T>(Range<'a, T, ()>);

impl<'a, T> Iterator for SetRange<'a, T> {
    type Item = &'a T;
    fn next(&mut self) -> Option<&'a T> {
        self.0.next().map(|(k, _)| k)
    }
}

impl<'a, T> DoubleEndedIterator for SetRange<'a, T> {
    fn next_back(&mut self) -> Option<&'a T> {
        self.0.next_back().map(|(k, _)| k)
    }
}

impl<'a, T> IntoIterator for &'a SharedSet<T> {
    type Item = &'a T;
    type IntoIter = Keys<'a, T, ()>;
    fn into_iter(self) -> Keys<'a, T, ()> {
        self.iter()
    }
}

impl<T: Clone> IntoIterator for SharedSet<T> {
    type Item = T;
    type IntoIter = std::iter::Map<IntoIter<T, ()>, fn((T, ())) -> T>;
    fn into_iter(self) -> Self::IntoIter {
        self.map.into_iter().map(|(k, ())| k)
    }
}

impl<T: Ord + Clone> FromIterator<T> for SharedSet<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        SharedSet {
            map: iter.into_iter().map(|t| (t, ())).collect(),
        }
    }
}

impl<T: Ord + Clone> Extend<T> for SharedSet<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.map.extend(iter.into_iter().map(|t| (t, ())));
    }
}

impl<T: Ord + Clone, const N: usize> From<[T; N]> for SharedSet<T> {
    fn from(arr: [T; N]) -> Self {
        arr.into_iter().collect()
    }
}

impl<T: Ord + Clone> From<std::collections::BTreeSet<T>> for SharedSet<T> {
    fn from(s: std::collections::BTreeSet<T>) -> Self {
        s.into_iter().collect()
    }
}

impl<T: PartialEq> PartialEq for SharedSet<T> {
    fn eq(&self, other: &Self) -> bool {
        self.map == other.map
    }
}

impl<T: Eq> Eq for SharedSet<T> {}

impl<T: PartialOrd> PartialOrd for SharedSet<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.map.keys().partial_cmp(other.map.keys())
    }
}

impl<T: Ord> Ord for SharedSet<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.map.keys().cmp(other.map.keys())
    }
}

impl<T: std::hash::Hash> std::hash::Hash for SharedSet<T> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.map.hash(state);
    }
}

impl<T: fmt::Debug> fmt::Debug for SharedSet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

#[cfg(feature = "serde")]
impl<T: serde::Serialize> serde::Serialize for SharedSet<T> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        // Identical to BTreeSet's impl, so snapshots stay byte-identical.
        s.collect_seq(self.iter())
    }
}

#[cfg(feature = "serde")]
impl<'de, T> serde::Deserialize<'de> for SharedSet<T>
where
    T: serde::Deserialize<'de> + Ord + Clone,
{
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        std::collections::BTreeSet::<T>::deserialize(d).map(SharedSet::from)
    }
}

/// A FIFO queue (a `VecDeque` stand-in) backed by a [`SharedMap`] keyed by a
/// monotonic sequence number, so cloning it is O(1) and a push/pop after a
/// snapshot copies only one root-to-leaf path. Serializes, compares and
/// debug-prints exactly as the `VecDeque` of its elements, oldest first.
pub struct SharedQueue<T> {
    items: SharedMap<u64, T>,
    next: u64,
}

impl<T> Clone for SharedQueue<T> {
    fn clone(&self) -> Self {
        Self {
            items: self.items.clone(),
            next: self.next,
        }
    }
}

impl<T> Default for SharedQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> SharedQueue<T> {
    /// An empty queue.
    pub const fn new() -> Self {
        Self {
            items: SharedMap::new(),
            next: 0,
        }
    }

    /// Number of queued elements.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the queue is empty.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Removes every element.
    pub fn clear(&mut self) {
        self.items.clear();
        self.next = 0;
    }

    /// The elements, oldest first.
    pub fn iter(&self) -> Values<'_, u64, T> {
        self.items.values()
    }

    /// The back (newest) element.
    pub fn last(&self) -> Option<&T> {
        self.items.last_key_value().map(|(_, v)| v)
    }
}

impl<T: Clone> SharedQueue<T> {
    /// Appends `value` at the back.
    pub fn push_back(&mut self, value: T) {
        self.items.insert(self.next, value);
        self.next = self.next.wrapping_add(1);
    }

    /// Removes and returns the front (oldest) element.
    pub fn pop_front(&mut self) -> Option<T> {
        self.items.pop_first().map(|(_, v)| v)
    }
}

impl<'a, T> IntoIterator for &'a SharedQueue<T> {
    type Item = &'a T;
    type IntoIter = Values<'a, u64, T>;
    fn into_iter(self) -> Values<'a, u64, T> {
        self.iter()
    }
}

impl<T: Clone> IntoIterator for SharedQueue<T> {
    type Item = T;
    type IntoIter = std::iter::Map<IntoIter<u64, T>, fn((u64, T)) -> T>;
    /// Oldest first; lazy like [`SharedMap`]'s owning iterator.
    fn into_iter(self) -> Self::IntoIter {
        let value: fn((u64, T)) -> T = |(_, v)| v;
        self.items.into_iter().map(value)
    }
}

impl<T: PartialEq> SharedQueue<T> {
    /// Whether `value` is queued (linear scan, like `VecDeque::contains`).
    pub fn contains(&self, value: &T) -> bool {
        self.iter().any(|v| v == value)
    }
}

impl<T: Clone> FromIterator<T> for SharedQueue<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut q = Self::new();
        for v in iter {
            q.push_back(v);
        }
        q
    }
}

impl<T: PartialEq> PartialEq for SharedQueue<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<T: Eq> Eq for SharedQueue<T> {}

impl<T: fmt::Debug> fmt::Debug for SharedQueue<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[cfg(feature = "serde")]
impl<T: serde::Serialize> serde::Serialize for SharedQueue<T> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.iter())
    }
}

#[cfg(feature = "serde")]
impl<'de, T> serde::Deserialize<'de> for SharedQueue<T>
where
    T: serde::Deserialize<'de> + Clone,
{
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v: Vec<T> = serde::Deserialize::deserialize(d)?;
        Ok(v.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// The invariant checker itself rejects each class of malformed tree, so
    /// the refinement tests asserting it cannot pass vacuously (#3578).
    #[test]
    fn invariant_checker_rejects_malformed_trees() {
        let leaf =
            |r: std::ops::Range<u64>| Arc::new(Node::Leaf(r.map(|k| (k, Arc::new(k))).collect()));
        let map = |root: Node<u64, u64>, len: usize| SharedMap {
            root: Some(Arc::new(root)),
            len,
        };
        let good = map(
            Node::Internal {
                keys: vec![10],
                children: vec![leaf(0..10), leaf(10..20)],
            },
            20,
        );
        assert_eq!(good.check_invariants(), Ok(()));
        let cases: Vec<(SharedMap<u64, u64>, &str)> = vec![
            (
                map(
                    Node::Internal {
                        keys: vec![10],
                        children: vec![leaf(0..10), leaf(10..20)],
                    },
                    19,
                ),
                "len",
            ),
            (
                map(
                    Node::Internal {
                        keys: vec![12],
                        children: vec![leaf(0..10), leaf(10..20)],
                    },
                    20,
                ),
                "outside",
            ),
            (
                map(
                    Node::Internal {
                        keys: vec![10],
                        children: vec![leaf(0..10), leaf(10..12)],
                    },
                    12,
                ),
                "underfull",
            ),
            (
                map(
                    Node::Internal {
                        keys: vec![],
                        children: vec![leaf(0..10)],
                    },
                    10,
                ),
                "internal root",
            ),
            (
                map(Node::Leaf((0..40).map(|k| (k, Arc::new(k))).collect()), 40),
                "overfull",
            ),
            (
                map(Node::Leaf(vec![(2, Arc::new(2)), (1, Arc::new(1))]), 2),
                "ascending",
            ),
            (
                map(
                    Node::Internal {
                        keys: vec![10],
                        children: vec![
                            leaf(0..10),
                            Arc::new(Node::Internal {
                                keys: (2..10).map(|i| i * 10).collect(),
                                children: (1..10).map(|i| leaf(i * 10..i * 10 + 10)).collect(),
                            }),
                        ],
                    },
                    100,
                ),
                "depths",
            ),
        ];
        for (m, want) in cases {
            let err = m.check_invariants().expect_err(want);
            assert!(err.contains(want), "{want}: {err}");
        }
    }

    #[test]
    fn clone_shares_and_writes_do_not_leak() {
        let mut a: SharedMap<u64, u64> = (0..1000).map(|i| (i, i)).collect();
        let b = a.clone();
        a.insert(5, 50);
        a.remove(&7);
        assert_eq!(b.get(&5), Some(&5));
        assert_eq!(b.get(&7), Some(&7));
        assert_eq!(a.get(&5), Some(&50));
        assert_eq!(a.get(&7), None);
        assert_eq!(b.len(), 1000);
        assert_eq!(a.len(), 999);
    }

    #[test]
    fn deep_tree_matches_btreemap() {
        let mut s = SharedMap::new();
        let mut b = BTreeMap::new();
        for i in 0..20_000u64 {
            let k = i.wrapping_mul(2_654_435_761) % 50_000;
            s.insert(k, i);
            b.insert(k, i);
        }
        for i in 0..15_000u64 {
            let k = i.wrapping_mul(40_503) % 50_000;
            assert_eq!(s.remove(&k), b.remove(&k));
        }
        assert!(s.iter().eq(b.iter()));
        assert!(s.iter().rev().eq(b.iter().rev()));
        assert!(s.range(100..30_000).eq(b.range(100..30_000)));
        assert_eq!(s.len(), b.len());
    }

    #[test]
    fn set_retain_matches_btreeset_and_preserves_clone() {
        use std::collections::BTreeSet;
        let mut s: SharedSet<u64> = (0..5000).collect();
        let snap = s.clone();
        let mut b: BTreeSet<u64> = (0..5000).collect();
        s.retain(|x| x % 3 != 0 && *x < 4000);
        b.retain(|x| x % 3 != 0 && *x < 4000);
        assert!(s.iter().eq(b.iter()));
        assert_eq!(s.len(), b.len());
        assert_eq!(snap.len(), 5000);
        assert!(snap.iter().copied().eq(0..5000));
    }

    #[test]
    fn queue_matches_vecdeque_and_preserves_clone() {
        use std::collections::VecDeque;
        let mut q: SharedQueue<u64> = SharedQueue::new();
        let mut v: VecDeque<u64> = VecDeque::new();
        let mut snap = q.clone();
        for i in 0..10_000u64 {
            if v.len() >= 64 {
                assert_eq!(q.pop_front(), v.pop_front());
            }
            q.push_back(i);
            v.push_back(i);
            if i == 5_000 {
                snap = q.clone();
            }
            assert_eq!(q.len(), v.len());
        }
        assert!(q.iter().eq(v.iter()));
        assert!(q.contains(&9_999) && !q.contains(&0));
        assert!(snap.contains(&5_000) && !snap.contains(&5_001));
        assert_eq!(snap.len(), 64);
        let rebuilt: SharedQueue<u64> = v.iter().copied().collect();
        assert_eq!(rebuilt, q);
        q.clear();
        assert!(q.is_empty());
    }

    #[cfg(feature = "serde")]
    #[test]
    fn queue_serde_is_byte_identical_to_vecdeque() {
        use std::collections::VecDeque;
        let mut q: SharedQueue<u64> = SharedQueue::new();
        let mut v: VecDeque<u64> = VecDeque::new();
        for i in 0..300u64 {
            if i % 3 == 0 {
                q.pop_front();
                v.pop_front();
            }
            q.push_back(i * 7);
            v.push_back(i * 7);
        }
        let a = serde_json::to_string(&q).unwrap();
        assert_eq!(a, serde_json::to_string(&v).unwrap());
        let back: SharedQueue<u64> = serde_json::from_str(&a).unwrap();
        assert_eq!(back, q);
    }
}
