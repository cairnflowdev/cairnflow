// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;

use crate::pb;

/// Suspension tree emitted at the end of a suspended turn (docs/protocol-v1.md §7 & §8.7).
///
/// When `all == false` (`FIRST_COMPLETED`), the node is satisfied if any leaf or child is
/// satisfied. When `all == true` (`ALL_COMPLETED`), every leaf and child must be satisfied.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SuspensionTree {
    pub all: bool,
    pub completions: Vec<u32>,
    pub signals: Vec<u32>,
    pub names: Vec<String>,
    pub nested: Vec<SuspensionTree>,
}

impl SuspensionTree {
    pub fn first_completion(id: u32) -> Self {
        Self {
            completions: vec![id],
            ..Self::default()
        }
    }

    pub fn first_signal(index: u32) -> Self {
        Self {
            signals: vec![index],
            ..Self::default()
        }
    }

    pub fn first_named_signal(name: impl Into<String>) -> Self {
        Self {
            names: vec![name.into()],
            ..Self::default()
        }
    }

    /// Encodes this tree into a `pb::SuspensionMessage` following the exact canonical
    /// shape shared by all Cairnflow SDKs:
    /// - A `FIRST` root places its leaves at the root with default `combinator_type` (0).
    /// - An `ALL` root wraps its leaves in one `ALL_COMPLETED` child node under the root.
    pub fn to_message(&self) -> pb::SuspensionMessage {
        if self.all {
            return pb::SuspensionMessage {
                nested_futures: vec![self.encode_node()],
                ..pb::SuspensionMessage::default()
            };
        }
        self.encode_node()
    }

    fn encode_node(&self) -> pb::SuspensionMessage {
        let mut msg = pb::SuspensionMessage {
            waiting_completions: self.completions.clone(),
            waiting_signals: self.signals.clone(),
            waiting_named_signals: self.names.clone(),
            combinator_type: if self.all {
                pb::CombinatorType::AllCompleted as i32
            } else {
                0
            },
            ..pb::SuspensionMessage::default()
        };
        for child in &self.nested {
            msg.nested_futures.push(child.encode_node());
        }
        msg
    }

    /// Evaluates whether the tree is satisfied by the arrived leaves (`suspension_satisfied_by`).
    pub fn is_satisfied<FC, FS, FN>(&self, has_completion: FC, has_signal: FS, has_name: FN) -> bool
    where
        FC: Fn(u32) -> bool + Copy,
        FS: Fn(u32) -> bool + Copy,
        FN: Fn(&str) -> bool + Copy,
    {
        let mut leaves = Vec::with_capacity(
            self.completions.len() + self.signals.len() + self.names.len() + self.nested.len(),
        );
        for &c in &self.completions {
            leaves.push(has_completion(c));
        }
        for &s in &self.signals {
            leaves.push(has_signal(s));
        }
        for n in &self.names {
            leaves.push(has_name(n));
        }
        for child in &self.nested {
            leaves.push(child.is_satisfied(has_completion, has_signal, has_name));
        }
        if self.all {
            leaves.iter().all(|&b| b)
        } else {
            leaves.iter().any(|&b| b)
        }
    }

    /// Merges multiple pending waits into one suspension tree:
    /// - A single wait stays as-is.
    /// - Multiple waits form a `FIRST` root merging all `FIRST` leaves (sorted & deduplicated)
    ///   while keeping each `ALL` wait as a nested child.
    pub fn merge(mut nodes: Vec<SuspensionTree>) -> SuspensionTree {
        if nodes.len() == 1 {
            return nodes.pop().unwrap();
        }
        let mut root = SuspensionTree::default();
        for node in nodes {
            if node.all {
                root.nested.push(node);
            } else {
                root.completions.extend(node.completions);
                root.signals.extend(node.signals);
                root.names.extend(node.names);
                root.nested.extend(node.nested);
            }
        }
        root.completions.sort_unstable();
        root.completions.dedup();
        root.signals.sort_unstable();
        root.signals.dedup();
        root.names.sort_by(|a, b| cmp_utf16(a, b));
        root.names.dedup();
        root
    }
}

/// Orders strings by UTF-16 code units to match JavaScript's default sort order
/// used by the TypeScript reference SDK.
pub fn cmp_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}
