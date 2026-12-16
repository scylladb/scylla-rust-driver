//! Abstractions that provide a way to find the set of owning nodes/shards for a given
//! (token, replication strategy, table) tuple.
//!
//! They allow precomputation of token ranges for a given set of strategies,
//! which can be used to speed up the process of finding replicas for a given token.
//! Alternatively, they can compute the replicas on the fly.
//!
//! Two main replication mechanisms are supported:
//! - token ring, which is the older mechanism used by ScyllaDB and Cassandra,
//! - tablets, which is a newer mechanism used by ScyllaDB.

mod precomputed_replicas;
mod replicas;
mod replication_info;
pub(crate) mod tablets;
#[cfg(test)]
pub(crate) mod test;
mod token_ring;

use crate::frame::response::result::TableSpec;
use rand::{Rng, seq::IteratorRandom};
pub use token_ring::TokenRing;

use self::tablets::{MaskBits, TabletVersion, TabletsInfo};

use crate::cluster::metadata::Strategy;
use crate::cluster::{Node, NodeRef};
use crate::routing::{Shard, Token};
use itertools::Itertools;
use precomputed_replicas::PrecomputedReplicas;
use replicas::{EMPTY_REPLICAS, ReplicasArray};
use replication_info::ReplicationInfo;
use std::{
    cmp,
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tracing::debug;

/// `ReplicaLocator` provides a way to find the set of owning nodes for a given (token,
/// replication strategy, table) tuple. It does so by either using the precomputed
/// token ranges, or doing the computation on the fly (precomputation is configurable).
/// Two main replication mechanisms are supported:
/// - token ring, which is the older mechanism used by ScyllaDB and Cassandra,
/// - tablets, which is a newer mechanism used by ScyllaDB.
#[derive(Debug, Clone)]
pub struct ReplicaLocator {
    /// The data based on which `ReplicaLocator` computes replica sets.
    ///
    /// Behind an `Arc` so that cloning the locator (which happens on every
    /// tablet update) does not copy the token rings.
    replication_data: Arc<ReplicationInfo>,

    /// Behind an `Arc` for the same reason as `replication_data`: it holds a
    /// replica list per ring token and strategy, so it is the largest part of
    /// the locator to copy.
    precomputed_replicas: Arc<PrecomputedReplicas>,

    /// Names of all datacenters in the ring. Shared for the same reason as
    /// the fields above.
    datacenters: Arc<[String]>,

    pub(crate) tablets: TabletsInfo,
}

impl ReplicaLocator {
    /// Creates a new `ReplicaLocator` in which the specified replication strategies
    /// (`precompute_replica_sets_for`) will have its token ranges precomputed. This function can
    /// potentially be CPU-intensive (if a ring & replication factors in given strategies are big).
    pub(crate) fn new<'a>(
        ring_iter: impl Iterator<Item = (Token, Arc<Node>)>,
        precompute_replica_sets_for: impl Iterator<Item = &'a Strategy>,
        tablets: TabletsInfo,
    ) -> Self {
        let replication_data = Arc::new(ReplicationInfo::new(ring_iter));
        let precomputed_replicas = Arc::new(PrecomputedReplicas::compute(
            &replication_data,
            precompute_replica_sets_for,
        ));

        let datacenters = replication_data
            .unique_nodes_in_global_ring()
            .iter()
            .filter_map(|node| node.datacenter.as_deref())
            .unique()
            .map(ToOwned::to_owned)
            .collect();

        Self {
            replication_data,
            precomputed_replicas,
            datacenters,
            tablets,
        }
    }

    /// Returns a set of nodes that are considered to be replicas for a given token, strategy and table.
    /// If the `datacenter` parameter is set, the returned `ReplicaSet` is limited only to replicas
    /// from that datacenter. If a specified datacenter name does not correspond to a valid
    /// datacenter, an empty set will be returned.
    ///
    /// Supported replication strategies: `SimpleStrategy`, 'NetworkTopologyStrategy',
    /// 'LocalStrategy'. If other is specified, it is treated as the `SimpleStrategy` with
    /// replication factor equal to 1.
    ///
    /// If a provided replication strategy did not appear in `precompute_replica_sets_for`
    /// parameter of `Self::new`, invocation of this function will trigger a computation of the
    /// desired replica set (the computation might be delegated in time and start upon interaction
    /// with the returned `ReplicaSet`).
    ///
    /// If the requested table uses Tablets, then a separate code path is taken, which ignores
    /// replication strategies and only uses tablet information stored in ReplicaLocator.
    /// If we don't have info about the tablet that owns the given token, empty set will be returned.
    pub fn replicas_for_token<'a>(
        &'a self,
        token: Token,
        strategy: &'a Strategy,
        datacenter: Option<&'a str>,
        table_spec: &TableSpec,
    ) -> ReplicaSet<'a> {
        if let Some(tablets) = self.tablets.tablets_for_table(table_spec) {
            let inner = match datacenter {
                Some(datacenter) => {
                    let (replicas, mask) = tablets
                        .dc_replicas_for_token(token, datacenter)
                        // The tablet owning the token is not known yet: empty set.
                        .unwrap_or((&[], &[]));
                    ReplicaSetInner::MaskedSharded { replicas, mask }
                }
                None => ReplicaSetInner::PlainSharded(
                    tablets
                        .replicas_for_token(token)
                        // The tablet owning the token is not known yet: empty set.
                        .unwrap_or(&[]),
                ),
            };
            ReplicaSet { inner, token }
        } else {
            match strategy {
                Strategy::SimpleStrategy { replication_factor } => {
                    if let Some(datacenter) = datacenter {
                        let replicas =
                            self.get_simple_strategy_replicas(token, *replication_factor);

                        return ReplicaSet {
                            inner: ReplicaSetInner::FilteredSimple {
                                replicas,
                                datacenter,
                            },
                            token,
                        };
                    } else {
                        return ReplicaSet {
                            inner: ReplicaSetInner::Plain(
                                self.get_simple_strategy_replicas(token, *replication_factor),
                            ),
                            token,
                        };
                    }
                }
                Strategy::NetworkTopologyStrategy {
                    datacenter_repfactors,
                } => {
                    if let Some(dc) = datacenter {
                        if let Some(repfactor) = datacenter_repfactors.get(dc) {
                            return ReplicaSet {
                                inner: ReplicaSetInner::Plain(
                                    self.get_network_strategy_replicas(token, dc, *repfactor),
                                ),
                                token,
                            };
                        } else {
                            debug!("Datacenter ({}) does not exist!", dc);
                            return ReplicaSet {
                                inner: ReplicaSetInner::Plain(EMPTY_REPLICAS),
                                token,
                            };
                        }
                    } else {
                        return ReplicaSet {
                            inner: ReplicaSetInner::ChainedNTS {
                                datacenter_repfactors,
                                locator: self,
                                token,
                            },
                            token,
                        };
                    }
                }
                Strategy::Other { name, .. } => {
                    debug!(
                        "Unknown strategy ({}), falling back to SimpleStrategy with replication_factor = 1",
                        name
                    )
                }
                _ => (),
            }

            // Fallback to simple strategy with replication factor = 1.
            self.replicas_for_token(
                token,
                &Strategy::SimpleStrategy {
                    replication_factor: 1,
                },
                datacenter,
                table_spec,
            )
        }
    }

    /// Returns the cached tablet version for the tablet owning `token` in `table_spec`, if
    /// known via the TABLETS_ROUTING_V2 protocol extension.
    ///
    /// `None` means the table does not use tablets, no tablet is cached for the token, or the
    /// cached tablet was learned via TABLETS_ROUTING_V1 (which carries no version).
    pub(crate) fn tablet_version_for_token(
        &self,
        table_spec: &TableSpec,
        token: Token,
    ) -> Option<TabletVersion> {
        self.tablets
            .tablets_for_table(table_spec)
            .and_then(|tablets| tablets.tablet_version_for_token(token))
    }

    /// Returns the replica leading the Raft group of the tablet owning `token`, if it is known.
    ///
    /// The caller must ensure the tablet is strongly-consistent.
    ///
    /// `None` means the table does not use tablets, no tablet is cached for the token, or the
    /// cached tablet does not identify its leader. See [`Tablet::known_leader`].
    pub(crate) fn tablet_leader_for_token(
        &self,
        table_spec: &TableSpec,
        token: Token,
    ) -> Option<(&Arc<Node>, Shard)> {
        self.tablets
            .tablets_for_table(table_spec)
            .and_then(|tablets| tablets.leader_for_token(token))
    }

    /// Gives access to the token ring, based on which all token ranges/replica sets are computed.
    pub fn ring(&self) -> &TokenRing<Arc<Node>> {
        self.replication_data.get_global_ring()
    }

    /// Gives a list of all nodes in the token ring.
    pub fn unique_nodes_in_global_ring(&self) -> &[Arc<Node>] {
        self.replication_data.unique_nodes_in_global_ring()
    }

    /// Gives a list of all known datacenters.
    pub fn datacenter_names(&self) -> &[String] {
        &self.datacenters
    }

    /// Gives a list of all nodes in a specified datacenter ring (which is created by filtering the
    /// original ring to only contain nodes living in the specified datacenter).
    pub fn unique_nodes_in_datacenter_ring<'a>(
        &'a self,
        datacenter_name: &str,
    ) -> Option<&'a [Arc<Node>]> {
        self.replication_data
            .unique_nodes_in_datacenter_ring(datacenter_name)
    }

    fn get_simple_strategy_replicas(
        &self,
        token: Token,
        replication_factor: usize,
    ) -> ReplicasArray<'_> {
        if replication_factor == 0 {
            return EMPTY_REPLICAS;
        }

        if let Some(precomputed_replicas) = self
            .precomputed_replicas
            .get_precomputed_simple_strategy_replicas(token, replication_factor)
        {
            precomputed_replicas.into()
        } else {
            ReplicasArray::from_iter(
                self.replication_data
                    .simple_strategy_replicas(token, replication_factor),
            )
        }
    }

    fn get_network_strategy_replicas<'a>(
        &'a self,
        token: Token,
        datacenter: &str,
        datacenter_replication_factor: usize,
    ) -> ReplicasArray<'a> {
        if datacenter_replication_factor == 0 {
            return EMPTY_REPLICAS;
        }

        if let Some(precomputed_replicas) = self
            .precomputed_replicas
            .get_precomputed_network_strategy_replicas(
                token,
                datacenter,
                datacenter_replication_factor,
            )
        {
            ReplicasArray::from(precomputed_replicas)
        } else {
            ReplicasArray::from_iter(self.replication_data.nts_replicas_in_datacenter(
                token,
                datacenter,
                datacenter_replication_factor,
            ))
        }
    }
}

fn with_computed_shard(node: NodeRef, token: Token) -> (NodeRef, Shard) {
    let shard = node
        .sharder()
        .map(|sharder| sharder.shard_of(token))
        .unwrap_or(0);
    (node, shard)
}

#[derive(Debug)]
enum ReplicaSetInner<'a> {
    Plain(ReplicasArray<'a>),

    PlainSharded(&'a [(Arc<Node>, Shard)]),

    // Represents a set of SimpleStrategy replicas that is limited to a specified datacenter.
    FilteredSimple {
        replicas: ReplicasArray<'a>,
        datacenter: &'a str,
    },

    // Represents a subset of tablet replicas (those in a specified datacenter):
    // bit `i` of `mask` (see `MaskBits`) is set iff `replicas[i]` belongs to the
    // set. Bits are consumed in ascending order, so iteration keeps the tablet's
    // replica order.
    MaskedSharded {
        replicas: &'a [(Arc<Node>, Shard)],
        mask: &'a [u64],
    },

    // Represents a set of NetworkTopologyStrategy replicas that is not limited to any specific
    // datacenter. The set is constructed lazily, by invoking
    // `locator.get_network_strategy_replicas()`.
    ChainedNTS {
        datacenter_repfactors: &'a HashMap<String, usize>,
        locator: &'a ReplicaLocator,
        token: Token,
    },
}

/// Represents a set of replicas for a given token and strategy;
///
/// This container can only be created by calling `ReplicaLocator::replicas_for_token`, and it
/// can borrow precomputed replica lists living in the locator.
#[derive(Debug)]
pub struct ReplicaSet<'a> {
    inner: ReplicaSetInner<'a>,
    token: Token,
}

impl<'a> ReplicaSet<'a> {
    /// Chooses a random replica that satisfies the given predicate.
    pub fn choose_filtered<R>(
        self,
        rng: &mut R,
        predicate: impl Fn(&(NodeRef<'a>, Shard)) -> bool,
    ) -> Option<(NodeRef<'a>, Shard)>
    where
        R: Rng + ?Sized,
    {
        let happy = self.choose(rng)?;
        if predicate(&happy) {
            return Some(happy);
        }

        self.into_iter().filter(predicate).choose(rng)
    }

    /// Gets the size of the set.
    ///
    /// If the set represents `SimpleStrategy` replicas that were filtered by datacenter, this
    /// function will have O(R) complexity, where R is the replication factor of that strategy.
    ///
    /// If the set represents `NetworkTopologyStrategy` replicas that were not filtered by
    /// datacenter, this function will have O(D) complexity where D is the number of known
    /// datacenters.
    ///
    /// In all other cases, the complexity is O(1)
    pub fn len(&self) -> usize {
        match &self.inner {
            ReplicaSetInner::Plain(replicas) => replicas.len(),
            ReplicaSetInner::PlainSharded(replicas) => replicas.len(),
            ReplicaSetInner::FilteredSimple {
                replicas,
                datacenter,
            } => replicas
                .iter()
                .filter(|node| node.datacenter.as_deref() == Some(*datacenter))
                .count(),
            ReplicaSetInner::MaskedSharded { mask, .. } => MaskBits::new(mask).len(),
            ReplicaSetInner::ChainedNTS {
                datacenter_repfactors,
                locator,
                token: _,
            } => datacenter_repfactors
                .iter()
                .map(|(dc, rf)| {
                    let unique_nodes_in_dc_count = locator
                        .unique_nodes_in_datacenter_ring(dc)
                        .map(|nodes| nodes.len())
                        .unwrap_or(0);

                    cmp::min(*rf, unique_nodes_in_dc_count)
                })
                .sum(),
        }
    }

    /// Returns `true` if the replica set contains no elements.
    ///
    /// Complexity same as of `ReplicaSet::len`.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn choose<R>(&self, rng: &mut R) -> Option<(NodeRef<'a>, Shard)>
    where
        R: Rng + ?Sized,
    {
        let len = self.len();
        if len > 0 {
            let index = rng.random_range(0..len);

            match &self.inner {
                ReplicaSetInner::Plain(replicas) => replicas
                    .get(index)
                    .map(|node| with_computed_shard(node, self.token)),
                ReplicaSetInner::PlainSharded(replicas) => {
                    replicas.get(index).map(|(node, shard)| (node, *shard))
                }
                ReplicaSetInner::MaskedSharded { replicas, mask } => MaskBits::new(mask)
                    .nth(index)
                    .and_then(|idx| replicas.get(idx))
                    .map(|(node, shard)| (node, *shard)),
                ReplicaSetInner::FilteredSimple {
                    replicas,
                    datacenter,
                } => replicas
                    .iter()
                    .filter(|node| node.datacenter.as_deref() == Some(*datacenter))
                    .nth(index)
                    .map(|node| with_computed_shard(node, self.token)),
                ReplicaSetInner::ChainedNTS {
                    datacenter_repfactors,
                    locator,
                    token,
                } => {
                    let mut nodes_to_skip = index;
                    for datacenter in locator.datacenters.iter() {
                        let requested_repfactor =
                            *datacenter_repfactors.get(datacenter).unwrap_or(&0);
                        let unique_nodes_in_dc_count = locator
                            .unique_nodes_in_datacenter_ring(datacenter)
                            .map(|nodes| nodes.len())
                            .unwrap_or(0);

                        let repfactor = cmp::min(requested_repfactor, unique_nodes_in_dc_count);

                        if nodes_to_skip < repfactor {
                            return locator
                                .get_network_strategy_replicas(*token, datacenter, repfactor)
                                .get(nodes_to_skip)
                                .map(|node| with_computed_shard(node, self.token));
                        }

                        nodes_to_skip -= repfactor;
                    }

                    None
                }
            }
        } else {
            None
        }
    }
}

impl<'a> IntoIterator for ReplicaSet<'a> {
    type Item = (NodeRef<'a>, Shard);
    type IntoIter = ReplicaSetIterator<'a>;

    /// Converts the replica set into iterator. Order defined by that iterator does not have to
    /// match the order set by the token ring.
    ///
    /// Iterating through `ReplicaSet` using this method is far more efficient than invoking the
    /// `get` method sequentially.
    fn into_iter(self) -> Self::IntoIter {
        let inner = match self.inner {
            ReplicaSetInner::Plain(replicas) => ReplicaSetIteratorInner::Plain { replicas, idx: 0 },
            ReplicaSetInner::PlainSharded(replicas) => {
                ReplicaSetIteratorInner::PlainSharded { replicas, idx: 0 }
            }
            ReplicaSetInner::FilteredSimple {
                replicas,
                datacenter,
            } => ReplicaSetIteratorInner::FilteredSimple {
                replicas,
                datacenter,
                idx: 0,
            },
            ReplicaSetInner::MaskedSharded { replicas, mask } => {
                ReplicaSetIteratorInner::MaskedSharded {
                    replicas,
                    bits: MaskBits::new(mask),
                }
            }
            ReplicaSetInner::ChainedNTS {
                datacenter_repfactors,
                locator,
                token,
            } => {
                if let Some(datacenter) = locator.datacenters.first() {
                    let repfactor = *datacenter_repfactors.get(datacenter.as_str()).unwrap_or(&0);
                    ReplicaSetIteratorInner::ChainedNTS {
                        replicas: locator
                            .get_network_strategy_replicas(token, datacenter, repfactor),
                        replicas_idx: 0,

                        locator,
                        token,
                        datacenter_idx: 0,
                        datacenter_repfactors,
                    }
                } else {
                    ReplicaSetIteratorInner::Plain {
                        replicas: EMPTY_REPLICAS,
                        idx: 0,
                    }
                }
            }
        };

        ReplicaSetIterator {
            inner,
            token: self.token,
        }
    }
}

#[derive(Clone)]
enum ReplicaSetIteratorInner<'a> {
    /// Token ring with SimpleStrategy, any datacenter
    Plain {
        replicas: ReplicasArray<'a>,
        idx: usize,
    },
    /// Tablets
    PlainSharded {
        replicas: &'a [(Arc<Node>, Shard)],
        idx: usize,
    },
    /// Token ring with SimpleStrategy, specific datacenter
    FilteredSimple {
        replicas: ReplicasArray<'a>,
        datacenter: &'a str,
        idx: usize,
    },
    /// Tablets, specific datacenter. `bits` yields the positions in
    /// `replicas` not yet visited, ascending.
    MaskedSharded {
        replicas: &'a [(Arc<Node>, Shard)],
        bits: MaskBits<'a>,
    },
    /// Token ring with NetworkTopologyStrategy
    ChainedNTS {
        replicas: ReplicasArray<'a>,
        replicas_idx: usize,

        datacenter_repfactors: &'a HashMap<String, usize>,
        locator: &'a ReplicaLocator,
        token: Token,
        datacenter_idx: usize,
    },
}

/// Iterator that returns replicas from some replica set.
#[derive(Clone)]
pub struct ReplicaSetIterator<'a> {
    inner: ReplicaSetIteratorInner<'a>,
    token: Token,
}

impl<'a> Iterator for ReplicaSetIterator<'a> {
    type Item = (NodeRef<'a>, Shard);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            ReplicaSetIteratorInner::Plain { replicas, idx } => {
                if let Some(replica) = replicas.get(*idx) {
                    *idx += 1;
                    return Some(with_computed_shard(replica, self.token));
                }

                None
            }
            ReplicaSetIteratorInner::PlainSharded { replicas, idx } => {
                if let Some((replica, shard)) = replicas.get(*idx) {
                    *idx += 1;
                    return Some((replica, *shard));
                }

                None
            }
            ReplicaSetIteratorInner::FilteredSimple {
                replicas,
                datacenter,
                idx,
            } => {
                while let Some(replica) = replicas.get(*idx) {
                    *idx += 1;
                    if replica.datacenter.as_deref() == Some(*datacenter) {
                        return Some(with_computed_shard(replica, self.token));
                    }
                }

                None
            }
            ReplicaSetIteratorInner::MaskedSharded { replicas, bits } => bits
                .next()
                .and_then(|idx| replicas.get(idx))
                .map(|(replica, shard)| (replica, *shard)),
            ReplicaSetIteratorInner::ChainedNTS {
                replicas,
                replicas_idx,
                locator,
                token,
                datacenter_idx,
                datacenter_repfactors,
            } => {
                if let Some(replica) = replicas.get(*replicas_idx) {
                    *replicas_idx += 1;
                    Some(with_computed_shard(replica, self.token))
                } else if let Some(datacenter) = locator.datacenters.get(*datacenter_idx + 1) {
                    *datacenter_idx += 1;
                    *replicas_idx = 0;

                    let repfactor = *datacenter_repfactors.get(datacenter).unwrap_or(&0);
                    *replicas =
                        locator.get_network_strategy_replicas(*token, datacenter, repfactor);

                    self.next()
                } else {
                    None
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            ReplicaSetIteratorInner::Plain { replicas, idx } => {
                let size = replicas.len() - *idx;

                (size, Some(size))
            }
            ReplicaSetIteratorInner::PlainSharded { replicas, idx } => {
                let size = replicas.len() - *idx;

                (size, Some(size))
            }
            ReplicaSetIteratorInner::FilteredSimple {
                replicas,
                datacenter: _,
                idx,
            } => (0, Some(replicas.len() - *idx)),
            ReplicaSetIteratorInner::MaskedSharded { bits, .. } => bits.size_hint(),
            ReplicaSetIteratorInner::ChainedNTS {
                replicas,
                replicas_idx,
                datacenter_repfactors,
                locator,
                token: _,
                datacenter_idx,
            } => {
                let yielded_previous_dcs: usize = locator.datacenter_names()[0..*datacenter_idx]
                    .iter()
                    .filter_map(|name| datacenter_repfactors.get(name))
                    .sum();
                let yielded: usize = yielded_previous_dcs + replicas_idx;
                let left_current_dc = replicas.len() - replicas_idx;

                (
                    left_current_dc,
                    Some(datacenter_repfactors.values().sum::<usize>() - yielded),
                )
            }
        }
    }

    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        match &mut self.inner {
            ReplicaSetIteratorInner::Plain { replicas, idx } => {
                *idx = idx.saturating_add(n);
                if *idx >= replicas.len() {
                    *idx = replicas.len();
                    return None;
                }
                self.next()
            }
            ReplicaSetIteratorInner::PlainSharded { replicas, idx } => {
                *idx = idx.saturating_add(n);
                if *idx >= replicas.len() {
                    *idx = replicas.len();
                    return None;
                }
                self.next()
            }
            ReplicaSetIteratorInner::FilteredSimple { .. } => {
                for _i in 0..n {
                    self.next()?;
                }

                self.next()
            }
            ReplicaSetIteratorInner::MaskedSharded { replicas, bits } => bits
                .nth(n)
                .and_then(|idx| replicas.get(idx))
                .map(|(replica, shard)| (replica, *shard)),
            ReplicaSetIteratorInner::ChainedNTS {
                replicas,
                replicas_idx,
                datacenter_repfactors,
                locator,
                token,
                datacenter_idx,
            } => {
                // Note: `nth` API is indexed by 0, so `nth(0)` is the same as `next()`.
                let mut remaining = n;
                loop {
                    let left_in_current = replicas.len() - *replicas_idx;
                    if remaining < left_in_current {
                        // Target is within the current datacenter's replicas.
                        // Advance the index and break out to call self.next().
                        *replicas_idx += remaining;
                        break;
                    }
                    // Skip past the rest of the current datacenter.
                    remaining -= left_in_current;
                    if let Some(datacenter) = locator.datacenters.get(*datacenter_idx + 1) {
                        *datacenter_idx += 1;
                        *replicas_idx = 0;
                        let repfactor = *datacenter_repfactors.get(datacenter).unwrap_or(&0);
                        *replicas =
                            locator.get_network_strategy_replicas(*token, datacenter, repfactor);
                    } else {
                        // No more datacenters; exhausted.
                        *replicas_idx = replicas.len();
                        return None;
                    }
                }
                self.next()
            }
        }
    }
}

impl<'a> ReplicaSet<'a> {
    /// Converts the [`ReplicaSet`], which is an (unordered) set of replicas for a given token and strategy,
    /// into an ordered sequence of replicas.
    pub fn into_replicas_ordered(self) -> ReplicasOrdered<'a> {
        ReplicasOrdered { replica_set: self }
    }
}

/// Represents a sequence of replicas for a given token and strategy,
/// ordered according to the ring order (for token-ring tables) or with the
/// order defined by tablet data (for tablet tables).
///
/// This container can only be created by calling `ReplicaSet::into_replicas_ordered()`,
/// and either it can borrow precomputed replica lists living in the locator (in case of SimpleStrategy)
/// or it must compute them on-demand (in case of NetworkTopologyStrategy).
/// The computation is lazy (performed by `ReplicasOrderedIterator` upon call to `next()`).
/// For obtaining the primary replica, no allocations are needed. Therefore, the first call
/// to `next()` is optimised and does not allocate.
/// For the remaining others, unfortunately, allocation is inevitable.
pub struct ReplicasOrdered<'a> {
    replica_set: ReplicaSet<'a>,
}

/// Iterator that returns replicas from some replica sequence, ordered according to the ring order.
pub struct ReplicasOrderedIterator<'a> {
    inner: ReplicasOrderedIteratorInner<'a>,
}

enum ReplicasOrderedIteratorInner<'a> {
    AlreadyRingOrdered {
        // In case of Plain, FilteredSimple, PlainSharded and MaskedSharded variants,
        // ReplicaSetIterator respects ring (or tablet) order.
        replica_set_iter: ReplicaSetIterator<'a>,
    },
    PolyDatacenterNTS {
        // In case of ChainedNTS variant, ReplicaSetIterator does not respect ring order,
        // so specific code is needed to yield replicas according to that order.
        replicas_ordered_iter: ReplicasOrderedNTSIterator<'a>,
    },
}

struct ReplicasOrderedNTSIterator<'a> {
    token: Token,
    inner: ReplicasOrderedNTSIteratorInner<'a>,
}

enum ReplicasOrderedNTSIteratorInner<'a> {
    FreshForPick {
        datacenter_repfactors: &'a HashMap<String, usize>,
        locator: &'a ReplicaLocator,
        token: Token,
    },
    Picked {
        datacenter_repfactors: &'a HashMap<String, usize>,
        locator: &'a ReplicaLocator,
        token: Token,
        picked: NodeRef<'a>,
    },
    ComputedFallback {
        replicas: ReplicasArray<'a>,
        idx: usize,
    },
}

impl<'a> Iterator for ReplicasOrderedNTSIterator<'a> {
    type Item = (NodeRef<'a>, Shard);

    fn next(&mut self) -> Option<Self::Item> {
        match self.inner {
            ReplicasOrderedNTSIteratorInner::FreshForPick {
                datacenter_repfactors,
                locator,
                token,
            } => {
                // We're going to find the primary replica for the given token.
                let nodes_on_ring = locator.replication_data.get_global_ring().ring_range(token);
                for node in nodes_on_ring {
                    // If this node's DC has some replicas in this NTS...
                    if let Some(dc) = &node.datacenter
                        && datacenter_repfactors.get(dc).is_some()
                    {
                        // ...then this node must be the primary replica.
                        self.inner = ReplicasOrderedNTSIteratorInner::Picked {
                            datacenter_repfactors,
                            locator,
                            token,
                            picked: node,
                        };
                        return Some(with_computed_shard(node, self.token));
                    }
                }
                None
            }
            ReplicasOrderedNTSIteratorInner::Picked {
                datacenter_repfactors,
                locator,
                token,
                picked,
            } => {
                // Clippy can't check that in Eq and Hash impls we don't actually use any field with interior mutability
                // (in Node only `NodeConnectionPool` is such, holding an RwLock and an ArcSwap inside).
                // https://rust-lang.github.io/rust-clippy/master/index.html#mutable_key_type
                #[expect(clippy::mutable_key_type)]
                let mut all_replicas: HashSet<&'a Arc<Node>> = HashSet::new();
                for (datacenter, repfactor) in datacenter_repfactors.iter() {
                    all_replicas.extend(
                        locator
                            .get_network_strategy_replicas(token, datacenter, *repfactor)
                            .iter(),
                    );
                }
                // It's no use returning a node that was already picked.
                all_replicas.remove(picked);

                let mut replicas_ordered = vec![];
                let nodes_on_ring = locator.replication_data.get_global_ring().ring_range(token);
                for node in nodes_on_ring {
                    if all_replicas.is_empty() {
                        // All replicas were put in order.
                        break;
                    }
                    if all_replicas.remove(node) {
                        replicas_ordered.push(node);
                    }
                }
                assert!(
                    all_replicas.is_empty(),
                    "all_replicas somehow contained a node that wasn't present in the global ring!"
                );

                self.inner = ReplicasOrderedNTSIteratorInner::ComputedFallback {
                    replicas: ReplicasArray::Owned(replicas_ordered),
                    idx: 0,
                };
                self.next()
            }
            ReplicasOrderedNTSIteratorInner::ComputedFallback {
                ref replicas,
                ref mut idx,
            } => {
                if let Some(replica) = replicas.get(*idx) {
                    *idx += 1;
                    Some(with_computed_shard(replica, self.token))
                } else {
                    None
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            ReplicasOrderedNTSIteratorInner::FreshForPick {
                datacenter_repfactors,
                ..
            } => {
                // Haven't yielded anything yet; total replicas ≤ sum of all repfactors.
                let upper: usize = datacenter_repfactors.values().sum();
                (0, Some(upper))
            }
            ReplicasOrderedNTSIteratorInner::Picked {
                datacenter_repfactors,
                ..
            } => {
                // Already yielded 1 (the picked node); remaining ≤ sum of repfactors - 1.
                let upper: usize = datacenter_repfactors
                    .values()
                    .sum::<usize>()
                    .saturating_sub(1);
                (0, Some(upper))
            }
            ReplicasOrderedNTSIteratorInner::ComputedFallback { replicas, idx } => {
                let remaining = replicas.len() - *idx;
                (remaining, Some(remaining))
            }
        }
    }
}

impl<'a> Iterator for ReplicasOrderedIterator<'a> {
    type Item = (NodeRef<'a>, Shard);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            ReplicasOrderedIteratorInner::AlreadyRingOrdered { replica_set_iter } => {
                replica_set_iter.next()
            }
            ReplicasOrderedIteratorInner::PolyDatacenterNTS {
                replicas_ordered_iter,
            } => replicas_ordered_iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            ReplicasOrderedIteratorInner::AlreadyRingOrdered { replica_set_iter } => {
                replica_set_iter.size_hint()
            }
            ReplicasOrderedIteratorInner::PolyDatacenterNTS {
                replicas_ordered_iter,
            } => replicas_ordered_iter.size_hint(),
        }
    }
}

impl<'a> IntoIterator for ReplicasOrdered<'a> {
    type Item = (NodeRef<'a>, Shard);
    type IntoIter = ReplicasOrderedIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        let Self { replica_set } = self;
        Self::IntoIter {
            inner: match replica_set.inner {
                ReplicaSetInner::Plain(_) | ReplicaSetInner::FilteredSimple { .. } => {
                    ReplicasOrderedIteratorInner::AlreadyRingOrdered {
                        replica_set_iter: replica_set.into_iter(),
                    }
                }
                ReplicaSetInner::PlainSharded(_) | ReplicaSetInner::MaskedSharded { .. } => {
                    ReplicasOrderedIteratorInner::AlreadyRingOrdered {
                        replica_set_iter: replica_set.into_iter(),
                    }
                }
                ReplicaSetInner::ChainedNTS {
                    datacenter_repfactors,
                    locator,
                    token,
                } => ReplicasOrderedIteratorInner::PolyDatacenterNTS {
                    replicas_ordered_iter: ReplicasOrderedNTSIterator {
                        token: replica_set.token,
                        inner: ReplicasOrderedNTSIteratorInner::FreshForPick {
                            datacenter_repfactors,
                            locator,
                            token,
                        },
                    },
                },
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rand::SeedableRng as _;
    use rand_chacha::ChaCha8Rng;
    use uuid::Uuid;

    use super::{ReplicaSet, ReplicaSetInner};
    use crate::cluster::Node;
    use crate::{routing::Token, routing::locator::test::*, test_utils::setup_tracing};

    // A datacenter-scoped tablet replica set whose mask spans several words:
    // every operation must see exactly the masked replicas, in order.
    #[test]
    fn masked_sharded_replica_set_spans_words() {
        setup_tracing();
        let replicas: Vec<(Arc<Node>, u32)> = (0..150u64)
            .map(|i| {
                let node = Node::new_for_test(Some(Uuid::from_u64_pair(1, i)), None, None, None);
                (Arc::new(node), i as u32)
            })
            .collect();
        // Positions 0, 63, 64, 130 and 149.
        let mask = [1 | 1 << 63, 1, 1 << 2 | 1 << 21];
        let expected = [0, 63, 64, 130, 149];
        let set = || ReplicaSet {
            inner: ReplicaSetInner::MaskedSharded {
                replicas: &replicas,
                mask: &mask,
            },
            token: Token::new(0),
        };
        let shards =
            |set: ReplicaSet<'_>| set.into_iter().map(|(_, shard)| shard).collect::<Vec<_>>();

        assert_eq!(set().len(), expected.len());
        assert_eq!(shards(set()), expected);

        let mut iter = set().into_iter();
        assert_eq!(iter.size_hint(), (5, Some(5)));
        assert_eq!(iter.nth(2).map(|(_, shard)| shard), Some(64));
        assert_eq!(iter.size_hint(), (2, Some(2)));
        assert_eq!(iter.nth(1).map(|(_, shard)| shard), Some(149));
        assert_eq!(iter.size_hint(), (0, Some(0)));
        assert_eq!(iter.next(), None);

        let mut rng = ChaCha8Rng::seed_from_u64(1);
        let mut chosen = std::collections::HashSet::new();
        for _ in 0..100 {
            let (_, shard) = set().choose_filtered(&mut rng, |_| true).unwrap();
            assert!(expected.contains(&shard));
            chosen.insert(shard);
        }
        assert_eq!(chosen.len(), expected.len());
    }

    #[tokio::test]
    async fn test_replicas_ordered() {
        setup_tracing();
        let metadata = mock_metadata_for_token_aware_tests();
        let locator = create_locator(&metadata);

        // For each case (token, limit_to_dc, strategy), we are checking
        // that ReplicasOrdered yields replicas in the expected order.
        let check = |token, limit_to_dc, strategy, table, expected| {
            let replica_set =
                locator.replicas_for_token(Token::new(token), strategy, limit_to_dc, table);
            let replicas_ordered = replica_set.into_replicas_ordered();
            let ids: Vec<_> = replicas_ordered
                .into_iter()
                .map(|(node, _shard)| node.address.port())
                .collect();
            assert_eq!(expected, ids);
        };

        // In all these tests:
        // going through the ring, we get order: F , A , C , D , G , B , E
        //                                       us  eu  eu  us  eu  eu  us
        //                                       r2  r1  r1  r1  r2  r1  r1
        check(
            160,
            None,
            &metadata
                .keyspaces
                .get(KEYSPACE_NTS_RF_3)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_NTS_RF_3,
            vec![F, A, C, D, G, E],
        );
        check(
            160,
            None,
            &metadata
                .keyspaces
                .get(KEYSPACE_NTS_RF_2)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_NTS_RF_2,
            vec![F, A, D, G],
        );
        check(
            160,
            None,
            &metadata
                .keyspaces
                .get(KEYSPACE_SS_RF_2)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_SS_RF_2,
            vec![F, A],
        );

        check(
            160,
            Some("eu"),
            &metadata
                .keyspaces
                .get(KEYSPACE_NTS_RF_3)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_NTS_RF_3,
            vec![A, C, G],
        );
        check(
            160,
            Some("us"),
            &metadata
                .keyspaces
                .get(KEYSPACE_NTS_RF_3)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_NTS_RF_3,
            vec![F, D, E],
        );
        check(
            160,
            Some("eu"),
            &metadata
                .keyspaces
                .get(KEYSPACE_SS_RF_2)
                .unwrap()
                .as_ref()
                .unwrap()
                .strategy,
            TABLE_SS_RF_2,
            vec![A],
        );
    }
}
