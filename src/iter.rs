// Copyright © SurrealDB Ltd
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! This module contains the merge iterator for scanning across multiple data
//! sources.

use crate::direction::Direction;
use crate::queue::Merge;
use crate::version_cell::VersionCell;
use artmap::{EntryRef, Range as ArtRange};
use byteslice::ByteSlice;
use std::cmp::Ordering;
use std::collections::binary_heap::PeekMut;
use std::collections::btree_map::Range as TreeRange;
use std::collections::BinaryHeap;
use std::ops::Bound;
use std::sync::Arc;

/// Number of entries prefetched into a source's lazy refill buffer on
/// subsequent advances (after the initial single-entry seek). Chosen to
/// amortize `BTreeMap` root-to-leaf descents within a single B-tree leaf while
/// keeping early-termination (`take`) overhead minimal.
const REFILL_BATCH: usize = 8;

/// One overlapping merge-queue source paired with its lazily-allocated refill
/// buffer.
///
/// The buffer starts empty (zero heap allocation in `MergeQueueIter::new`) and
/// is populated only if this source is advanced past its initial entry.
struct SourceCursor {
	merge: Arc<Merge>,
	buf: Vec<(ByteSlice, Option<ByteSlice>)>,
}

/// Heap entry for forward k-way merge: smallest key first, lowest source index
/// (newest commit) first on ties.
struct ForwardHead {
	key: ByteSlice,
	val: Option<ByteSlice>,
	source: usize,
}

impl PartialEq for ForwardHead {
	#[inline]
	fn eq(&self, other: &Self) -> bool {
		self.key == other.key && self.source == other.source
	}
}

impl Eq for ForwardHead {}

impl PartialOrd for ForwardHead {
	#[inline]
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for ForwardHead {
	#[inline]
	fn cmp(&self, other: &Self) -> Ordering {
		other.key.cmp(&self.key).then_with(|| other.source.cmp(&self.source))
	}
}

/// Heap entry for reverse k-way merge: largest key first, lowest source index
/// (newest commit) first on ties.
struct ReverseHead {
	key: ByteSlice,
	val: Option<ByteSlice>,
	source: usize,
}

impl PartialEq for ReverseHead {
	#[inline]
	fn eq(&self, other: &Self) -> bool {
		self.key == other.key && self.source == other.source
	}
}

impl Eq for ReverseHead {}

impl PartialOrd for ReverseHead {
	#[inline]
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for ReverseHead {
	#[inline]
	fn cmp(&self, other: &Self) -> Ordering {
		self.key.cmp(&other.key).then_with(|| other.source.cmp(&self.source))
	}
}

/// Common operations on direction-specialized heap entries so forward and
/// reverse k-way merges share one step implementation without branching on
/// direction inside `Ord::cmp`.
trait HeapHead: Ord {
	const DIRECTION: Direction;

	fn key(&self) -> &ByteSlice;
	fn source(&self) -> usize;
	fn replace(&mut self, key: ByteSlice, val: Option<ByteSlice>)
		-> (ByteSlice, Option<ByteSlice>);
	fn set(&mut self, key: ByteSlice, val: Option<ByteSlice>);
	fn into_pair(self) -> (ByteSlice, Option<ByteSlice>);
}

impl HeapHead for ForwardHead {
	const DIRECTION: Direction = Direction::Forward;

	#[inline]
	fn key(&self) -> &ByteSlice {
		&self.key
	}

	#[inline]
	fn source(&self) -> usize {
		self.source
	}

	#[inline]
	fn replace(
		&mut self,
		key: ByteSlice,
		val: Option<ByteSlice>,
	) -> (ByteSlice, Option<ByteSlice>) {
		let old_key = std::mem::replace(&mut self.key, key);
		let old_val = std::mem::replace(&mut self.val, val);
		(old_key, old_val)
	}

	#[inline]
	fn set(&mut self, key: ByteSlice, val: Option<ByteSlice>) {
		self.key = key;
		self.val = val;
	}

	#[inline]
	fn into_pair(self) -> (ByteSlice, Option<ByteSlice>) {
		(self.key, self.val)
	}
}

impl HeapHead for ReverseHead {
	const DIRECTION: Direction = Direction::Reverse;

	#[inline]
	fn key(&self) -> &ByteSlice {
		&self.key
	}

	#[inline]
	fn source(&self) -> usize {
		self.source
	}

	#[inline]
	fn replace(
		&mut self,
		key: ByteSlice,
		val: Option<ByteSlice>,
	) -> (ByteSlice, Option<ByteSlice>) {
		let old_key = std::mem::replace(&mut self.key, key);
		let old_val = std::mem::replace(&mut self.val, val);
		(old_key, old_val)
	}

	#[inline]
	fn set(&mut self, key: ByteSlice, val: Option<ByteSlice>) {
		self.key = key;
		self.val = val;
	}

	#[inline]
	fn into_pair(self) -> (ByteSlice, Option<ByteSlice>) {
		(self.key, self.val)
	}
}

/// Active-source selection state for [`MergeQueueIter`].
enum MergeQueueState {
	Empty,
	Single {
		head: Option<(ByteSlice, Option<ByteSlice>)>,
	},
	Forward(BinaryHeap<ForwardHead>),
	Reverse(BinaryHeap<ReverseHead>),
}

/// Lazy k-way merge iterator over committed merge-queue writesets.
///
/// Yields `(ByteSlice, Option<ByteSlice>)` pairs in sorted order with
/// newest-wins dedup. Sources must be passed in newest-first order (index 0 =
/// newest). On a tie, the lowest-index source wins; older sources at the same
/// key are advanced past it.
///
/// Holds an `Arc<Merge>` per overlapping source to keep the underlying
/// `Arc<BTreeMap>` alive without storing any borrows from it. The initial seek
/// fetches one entry per overlapping source so early-terminating scans do not
/// over-fetch; subsequent advances lazily refill a small per-source batch in
/// one `BTreeMap` range descent, and active sources are selected in O(log k)
/// via a binary heap (or O(1) when at most one source overlaps the range).
pub(crate) struct MergeQueueIter {
	sources: Vec<SourceCursor>,
	state: MergeQueueState,
	beg: ByteSlice,
	end: ByteSlice,
	direction: Direction,
}

impl MergeQueueIter {
	/// Build a new lazy merge iterator.
	///
	/// `sources` must be ordered newest-first (typically by collecting
	/// `transaction_merge_queue.range(..=version).rev()`). `beg` is included,
	/// `end` is excluded.
	pub(crate) fn new(
		sources: Vec<Arc<Merge>>,
		beg: ByteSlice,
		end: ByteSlice,
		direction: Direction,
	) -> Self {
		let mut active_sources = Vec::new();
		let state = match sources.len() {
			0 => MergeQueueState::Empty,
			1 => {
				let mut iter = sources.into_iter();
				match iter.next() {
					Some(src) => {
						if let Some(head) = seek_first_in_writeset(&src, direction, &beg, &end) {
							active_sources.push(SourceCursor {
								merge: src,
								buf: Vec::new(),
							});
							MergeQueueState::Single {
								head: Some(head),
							}
						} else {
							MergeQueueState::Empty
						}
					}
					None => MergeQueueState::Empty,
				}
			}
			n => {
				active_sources.reserve(n);
				match direction {
					Direction::Forward => {
						let mut active = Vec::with_capacity(n);
						for src in sources {
							if let Some((key, val)) =
								seek_first_in_writeset(&src, direction, &beg, &end)
							{
								let idx = active_sources.len();
								active_sources.push(SourceCursor {
									merge: src,
									buf: Vec::new(),
								});
								active.push(ForwardHead {
									key,
									val,
									source: idx,
								});
							}
						}
						match active.len() {
							0 => MergeQueueState::Empty,
							1 => MergeQueueState::Single {
								head: active.pop().map(HeapHead::into_pair),
							},
							_ => MergeQueueState::Forward(BinaryHeap::from(active)),
						}
					}
					Direction::Reverse => {
						let mut active = Vec::with_capacity(n);
						for src in sources {
							if let Some((key, val)) =
								seek_first_in_writeset(&src, direction, &beg, &end)
							{
								let idx = active_sources.len();
								active_sources.push(SourceCursor {
									merge: src,
									buf: Vec::new(),
								});
								active.push(ReverseHead {
									key,
									val,
									source: idx,
								});
							}
						}
						match active.len() {
							0 => MergeQueueState::Empty,
							1 => MergeQueueState::Single {
								head: active.pop().map(HeapHead::into_pair),
							},
							_ => MergeQueueState::Reverse(BinaryHeap::from(active)),
						}
					}
				}
			}
		};
		Self {
			sources: active_sources,
			state,
			beg,
			end,
			direction,
		}
	}
}

/// Seek the first entry within `[beg, end)` for `direction`.
#[inline]
fn seek_first_in_writeset(
	src: &Arc<Merge>,
	direction: Direction,
	beg: &ByteSlice,
	end: &ByteSlice,
) -> Option<(ByteSlice, Option<ByteSlice>)> {
	match (&src.min_key, &src.max_key) {
		(Some(min), Some(max)) => {
			if max.as_slice() < beg.as_slice() || min.as_slice() >= end.as_slice() {
				return None;
			}
		}
		_ => return None,
	}

	let ws = &src.writeset;
	let entry = match direction {
		Direction::Forward => {
			ws.range::<ByteSlice, _>((Bound::Included(beg), Bound::Excluded(end))).next()
		}
		Direction::Reverse => {
			ws.range::<ByteSlice, _>((Bound::Included(beg), Bound::Excluded(end))).next_back()
		}
	};
	entry.map(|(k, v)| (k.clone(), v.clone()))
}

/// Pop the next entry after `after` from `cursor.buf`, lazily refilling up to
/// [`REFILL_BATCH`] entries in one `BTreeMap` descent when empty.
#[inline]
fn next_in_source(
	cursor: &mut SourceCursor,
	direction: Direction,
	beg: &ByteSlice,
	end: &ByteSlice,
	after: &ByteSlice,
) -> Option<(ByteSlice, Option<ByteSlice>)> {
	if let Some(entry) = cursor.buf.pop() {
		return Some(entry);
	}
	let src = &cursor.merge;
	match (&src.min_key, &src.max_key) {
		(Some(min), Some(max)) => match direction {
			Direction::Forward => {
				if after.as_slice() >= max.as_slice() {
					return None;
				}
			}
			Direction::Reverse => {
				if after.as_slice() <= min.as_slice() {
					return None;
				}
			}
		},
		_ => return None,
	}

	let ws = &src.writeset;
	match direction {
		Direction::Forward => {
			let mut iter = ws.range::<ByteSlice, _>((Bound::Excluded(after), Bound::Excluded(end)));
			let first = iter.next().map(|(k, v)| (k.clone(), v.clone()))?;
			if cursor.buf.capacity() == 0 {
				cursor.buf.reserve_exact(REFILL_BATCH - 1);
			}
			for (k, v) in iter.take(REFILL_BATCH - 1) {
				cursor.buf.push((k.clone(), v.clone()));
			}
			cursor.buf.reverse();
			Some(first)
		}
		Direction::Reverse => {
			let mut iter =
				ws.range::<ByteSlice, _>((Bound::Included(beg), Bound::Excluded(after))).rev();
			let first = iter.next().map(|(k, v)| (k.clone(), v.clone()))?;
			if cursor.buf.capacity() == 0 {
				cursor.buf.reserve_exact(REFILL_BATCH - 1);
			}
			for (k, v) in iter.take(REFILL_BATCH - 1) {
				cursor.buf.push((k.clone(), v.clone()));
			}
			cursor.buf.reverse();
			Some(first)
		}
	}
}

/// Pop the next deduplicated entry from a direction-specialized binary heap,
/// advancing the winning source and any older sources tied at the same key.
#[inline]
fn next_from_heap<H: HeapHead>(
	heap: &mut BinaryHeap<H>,
	sources: &mut [SourceCursor],
	beg: &ByteSlice,
	end: &ByteSlice,
) -> Option<(ByteSlice, Option<ByteSlice>)> {
	let (out_key, out_val) = {
		let mut top = heap.peek_mut()?;
		let src_idx = top.source();
		if let Some((nk, nv)) =
			next_in_source(&mut sources[src_idx], H::DIRECTION, beg, end, top.key())
		{
			top.replace(nk, nv)
		} else {
			PeekMut::pop(top).into_pair()
		}
	};
	// Advance any older sources sitting on the same key
	while heap.peek().is_some_and(|h| h.key() == &out_key) {
		if let Some(mut dup) = heap.peek_mut() {
			let dup_idx = dup.source();
			if let Some((nk, nv)) =
				next_in_source(&mut sources[dup_idx], H::DIRECTION, beg, end, &out_key)
			{
				dup.set(nk, nv);
			} else {
				PeekMut::pop(dup);
			}
		}
	}
	Some((out_key, out_val))
}

/// Panic message for the three-way merge accessors below.
///
/// `next_source` is assigned only inside an `if let Some(..)` on the
/// corresponding head, so the matching arm's head is always `Some`.
const SELECTED_HEAD: &str = "next_source is only set when the matching head is Some";

impl Iterator for MergeQueueIter {
	type Item = (ByteSlice, Option<ByteSlice>);

	fn next(&mut self) -> Option<Self::Item> {
		match &mut self.state {
			MergeQueueState::Empty => None,
			MergeQueueState::Single {
				head,
			} => {
				let (out_key, out_val) = head.take()?;
				*head = next_in_source(
					&mut self.sources[0],
					self.direction,
					&self.beg,
					&self.end,
					&out_key,
				);
				Some((out_key, out_val))
			}
			MergeQueueState::Forward(heap) => {
				next_from_heap(heap, &mut self.sources, &self.beg, &self.end)
			}
			MergeQueueState::Reverse(heap) => {
				next_from_heap(heap, &mut self.sources, &self.beg, &self.end)
			}
		}
	}
}

/// Three-way merge iterator over tree, merge queue, and current transaction
/// writesets
pub struct MergeIterator<'a> {
	// Source iterators
	pub(crate) tree_iter: ArtRange<'a, ByteSlice, VersionCell>,
	pub(crate) self_iter: TreeRange<'a, ByteSlice, Option<ByteSlice>>,

	// Concrete lazy iterator over committed merge-queue writesets
	pub(crate) join_iter: MergeQueueIter,

	// Current buffered entries from each source
	pub(crate) tree_next: Option<EntryRef<'a, ByteSlice, VersionCell>>,
	pub(crate) join_next: Option<(ByteSlice, Option<ByteSlice>)>,
	pub(crate) self_next: Option<(&'a ByteSlice, &'a Option<ByteSlice>)>,

	// Iterator configuration
	pub(crate) direction: Direction,
	pub(crate) version: u64,

	// Number of items to skip
	pub(crate) skip_remaining: usize,
}

// Source of a key during three-way merge
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeySource {
	None,
	Datastore,
	Committed,
	Transaction,
}

impl<'a> MergeIterator<'a> {
	pub fn new(
		mut tree_iter: ArtRange<'a, ByteSlice, VersionCell>,
		mut join_iter: MergeQueueIter,
		mut self_iter: TreeRange<'a, ByteSlice, Option<ByteSlice>>,
		direction: Direction,
		version: u64,
		skip: usize,
	) -> Self {
		// Get initial entries based on direction
		let tree_next = match direction {
			Direction::Forward => tree_iter.next(),
			Direction::Reverse => tree_iter.next_back(),
		};

		let self_next = match direction {
			Direction::Forward => self_iter.next(),
			Direction::Reverse => self_iter.next_back(),
		};

		// The lazy join iterator is already direction-baked; just pull the
		// first entry.
		let join_next = join_iter.next();

		MergeIterator {
			tree_iter,
			self_iter,
			join_iter,
			tree_next,
			join_next,
			self_next,
			direction,
			version,
			skip_remaining: skip,
		}
	}

	#[inline]
	fn advance_join(&mut self) {
		self.join_next = self.join_iter.next();
	}

	/// Get next entry existence only (no key or value cloning) - optimized for
	/// counting
	pub fn next_count(&mut self) -> Option<bool> {
		loop {
			// Find the next key to process (smallest for Forward, largest for
			// Reverse)
			let mut next_key: Option<&ByteSlice> = None;
			let mut next_source = KeySource::None;

			// Check self iterator (highest priority)
			if let Some((sk, _)) = self.self_next {
				next_key = Some(sk);
				next_source = KeySource::Transaction;
			}

			// Check join iterator (merge queue)
			if let Some((jk, _)) = &self.join_next {
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => jk < k,
					(Some(k), Direction::Reverse) => jk > k,
				};
				if should_use {
					next_key = Some(jk);
					next_source = KeySource::Committed;
				} else if next_key == Some(jk) {
					// Same key in both self and join - self wins
					next_source = KeySource::Transaction;
				}
			}

			// Check tree iterator
			if let Some(t_entry) = &self.tree_next {
				let tk = t_entry.key();
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => tk < k,
					(Some(k), Direction::Reverse) => tk > k,
				};
				if should_use {
					next_source = KeySource::Datastore;
				}
			}

			// Process the selected source
			let exists = match next_source {
				KeySource::Transaction => {
					let (sk, sv) = self.self_next.expect(SELECTED_HEAD);
					let exists = sv.is_some();

					// Advance self iterator
					self.self_next = match self.direction {
						Direction::Forward => self.self_iter.next(),
						Direction::Reverse => self.self_iter.next_back(),
					};

					// Skip same key in other iterators
					if let Some((jk, _)) = &self.join_next {
						if jk == sk {
							self.advance_join();
						}
					}
					if let Some(t_entry) = &self.tree_next {
						if t_entry.key() == sk {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}
					}

					exists
				}
				KeySource::Committed => {
					let exists = self.join_next.as_ref().expect(SELECTED_HEAD).1.is_some();

					// Check if we need to skip same key in tree before
					// advancing join
					let should_skip_tree = if let Some(t_entry) = &self.tree_next {
						if let Some((jk, _)) = &self.join_next {
							t_entry.key() == jk
						} else {
							false
						}
					} else {
						false
					};

					// Advance join iterator
					self.advance_join();

					// Skip same key in tree iterator if needed
					if should_skip_tree {
						self.tree_next = match self.direction {
							Direction::Forward => self.tree_iter.next(),
							Direction::Reverse => self.tree_iter.next_back(),
						};
					}

					exists
				}
				KeySource::Datastore => {
					let t_entry = self.tree_next.as_ref().expect(SELECTED_HEAD);
					let exists = t_entry.value().read(|v| v.exists_version(self.version));

					// Advance tree iterator
					self.tree_next = match self.direction {
						Direction::Forward => self.tree_iter.next(),
						Direction::Reverse => self.tree_iter.next_back(),
					};

					exists
				}
				KeySource::None => return None,
			};

			// Handle skipping
			if exists && self.skip_remaining > 0 {
				self.skip_remaining -= 1;
				continue;
			}

			return Some(exists);
		}
	}

	/// Get next entry with key (no value cloning) - optimized for key iteration
	pub fn next_key(&mut self) -> Option<(ByteSlice, bool)> {
		loop {
			// Find the next key to process (smallest for Forward, largest for
			// Reverse)
			let mut next_key: Option<&ByteSlice> = None;
			let mut next_source = KeySource::None;

			// Check self iterator (highest priority)
			if let Some((sk, _)) = self.self_next {
				next_key = Some(sk);
				next_source = KeySource::Transaction;
			}

			// Check join iterator (merge queue)
			if let Some((jk, _)) = &self.join_next {
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => jk < k,
					(Some(k), Direction::Reverse) => jk > k,
				};
				if should_use {
					next_key = Some(jk);
					next_source = KeySource::Committed;
				} else if next_key == Some(jk) {
					// Same key in both self and join - self wins
					next_source = KeySource::Transaction;
				}
			}

			// Check tree iterator
			if let Some(t_entry) = &self.tree_next {
				let tk = t_entry.key();
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => tk < k,
					(Some(k), Direction::Reverse) => tk > k,
				};
				if should_use {
					next_source = KeySource::Datastore;
				}
			}

			// Process the selected source - first determine if entry exists
			match next_source {
				KeySource::Transaction => {
					let (sk, sv) = self.self_next.expect(SELECTED_HEAD);
					let exists = sv.is_some();

					// Store key reference for later cloning if needed
					let key_ref = sk;

					// Advance self iterator
					self.self_next = match self.direction {
						Direction::Forward => self.self_iter.next(),
						Direction::Reverse => self.self_iter.next_back(),
					};

					// Skip same key in other iterators
					if let Some((jk, _)) = &self.join_next {
						if jk == key_ref {
							self.advance_join();
						}
					}
					if let Some(t_entry) = &self.tree_next {
						if t_entry.key() == key_ref {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}
					}

					// Handle skipping BEFORE cloning
					if exists && self.skip_remaining > 0 {
						self.skip_remaining -= 1;
						continue;
					}

					// Only clone if we're returning it
					return Some((key_ref.clone(), exists));
				}
				KeySource::Committed => {
					let (jk, jv) = self.join_next.as_ref().expect(SELECTED_HEAD);

					// Check if we should skip (only skip existing entries)
					if jv.is_some() && self.skip_remaining > 0 {
						// Check if we need to skip same key in tree before
						// advancing join
						let should_skip_tree = if let Some(t_entry) = &self.tree_next {
							t_entry.key() == jk
						} else {
							false
						};

						// Advance join iterator
						self.advance_join();

						// Skip same key in tree iterator if needed
						if should_skip_tree {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}

						self.skip_remaining -= 1;
						continue;
					}

					// Read existence before advancing (avoids value clone)
					let exists = jv.is_some();
					let key = jk.clone();

					// Advance join iterator
					self.advance_join();

					// Skip same key in tree iterator
					if let Some(t_entry) = &self.tree_next {
						if t_entry.key() == &key {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}
					}

					return Some((key, exists));
				}
				KeySource::Datastore => {
					let t_entry = self.tree_next.as_ref().expect(SELECTED_HEAD);
					let exists = t_entry.value().read(|v| v.exists_version(self.version));

					// Handle skipping BEFORE cloning the key
					if exists && self.skip_remaining > 0 {
						// Advance tree iterator
						self.tree_next = match self.direction {
							Direction::Forward => self.tree_iter.next(),
							Direction::Reverse => self.tree_iter.next_back(),
						};
						self.skip_remaining -= 1;
						continue;
					}

					// Only clone key if we're returning it
					let tk = t_entry.key().clone();

					// Advance tree iterator
					self.tree_next = match self.direction {
						Direction::Forward => self.tree_iter.next(),
						Direction::Reverse => self.tree_iter.next_back(),
					};

					return Some((tk, exists));
				}
				KeySource::None => return None,
			}
		}
	}
}

impl Iterator for MergeIterator<'_> {
	type Item = (ByteSlice, Option<ByteSlice>);

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			// Find the next key to process (smallest for Forward, largest for
			// Reverse)
			let mut next_key: Option<&ByteSlice> = None;
			let mut next_source = KeySource::None;

			// Check self iterator (highest priority)
			if let Some((sk, _)) = self.self_next {
				next_key = Some(sk);
				next_source = KeySource::Transaction;
			}

			// Check join iterator (merge queue)
			if let Some((jk, _)) = &self.join_next {
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => jk < k,
					(Some(k), Direction::Reverse) => jk > k,
				};
				if should_use {
					next_key = Some(jk);
					next_source = KeySource::Committed;
				} else if next_key == Some(jk) {
					// Same key in both self and join - self wins
					next_source = KeySource::Transaction;
				}
			}

			// Check tree iterator
			if let Some(t_entry) = &self.tree_next {
				let tk = t_entry.key();
				let should_use = match (next_key, &self.direction) {
					(None, _) => true,
					(Some(k), Direction::Forward) => tk < k,
					(Some(k), Direction::Reverse) => tk > k,
				};
				if should_use {
					next_source = KeySource::Datastore;
				}
			}

			// Process the selected source
			match next_source {
				KeySource::Transaction => {
					let (sk, sv) = self.self_next.expect(SELECTED_HEAD);
					let exists = sv.is_some();

					// Store key reference for deferred cloning
					let key_ref = sk;

					// Advance self iterator
					self.self_next = match self.direction {
						Direction::Forward => self.self_iter.next(),
						Direction::Reverse => self.self_iter.next_back(),
					};

					// Skip same key in other iterators
					if let Some((jk, _)) = &self.join_next {
						if jk == key_ref {
							self.advance_join();
						}
					}
					if let Some(t_entry) = &self.tree_next {
						if t_entry.key() == key_ref {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}
					}

					// Check if we should skip (only skip existing entries)
					if exists && self.skip_remaining > 0 {
						self.skip_remaining -= 1;
						continue;
					}

					// Only clone key and value when returning
					return Some((key_ref.clone(), sv.clone()));
				}
				KeySource::Committed => {
					let (jk, jv) = self.join_next.as_ref().expect(SELECTED_HEAD);

					// Check if we should skip (only skip existing entries)
					if jv.is_some() && self.skip_remaining > 0 {
						// Check if we need to skip same key in tree before
						// advancing join
						let should_skip_tree = if let Some(t_entry) = &self.tree_next {
							t_entry.key() == jk
						} else {
							false
						};

						// Advance join iterator
						self.advance_join();

						// Skip same key in tree iterator if needed
						if should_skip_tree {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}

						self.skip_remaining -= 1;
						continue;
					}

					// Only clone key and value when returning
					let key = jk.clone();
					let value_opt = jv.clone();

					// Advance join iterator
					self.advance_join();

					// Skip same key in tree iterator
					if let Some(t_entry) = &self.tree_next {
						if t_entry.key() == &key {
							self.tree_next = match self.direction {
								Direction::Forward => self.tree_iter.next(),
								Direction::Reverse => self.tree_iter.next_back(),
							};
						}
					}

					return Some((key, value_opt));
				}
				KeySource::Datastore => {
					let t_entry = self.tree_next.as_ref().expect(SELECTED_HEAD);
					let value_opt = t_entry.value().read(|v| v.fetch_version(self.version));
					let exists = value_opt.is_some();

					// Handle skipping BEFORE cloning the key
					if exists && self.skip_remaining > 0 {
						// Advance tree iterator
						self.tree_next = match self.direction {
							Direction::Forward => self.tree_iter.next(),
							Direction::Reverse => self.tree_iter.next_back(),
						};
						self.skip_remaining -= 1;
						continue;
					}

					// Only clone key if we're returning it
					let key_clone = t_entry.key().clone();

					// Advance tree iterator
					self.tree_next = match self.direction {
						Direction::Forward => self.tree_iter.next(),
						Direction::Reverse => self.tree_iter.next_back(),
					};

					return Some((key_clone, value_opt));
				}
				KeySource::None => return None,
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::collections::BTreeMap;

	fn make_merge(entries: &[(&str, Option<&str>)]) -> Arc<Merge> {
		let mut ws = BTreeMap::new();
		for (k, v) in entries {
			ws.insert(ByteSlice::from(*k), v.map(ByteSlice::from));
		}
		Arc::new(Merge::new(Arc::new(ws)))
	}

	/// Independent reference: materialize newest-first sources into one
	/// `BTreeMap` and slice `[beg, end)` in `direction`.
	fn reference_merge(
		sources: &[Arc<Merge>],
		beg: &ByteSlice,
		end: &ByteSlice,
		direction: Direction,
	) -> Vec<(ByteSlice, Option<ByteSlice>)> {
		let mut merged: BTreeMap<ByteSlice, Option<ByteSlice>> = BTreeMap::new();
		// Apply oldest-to-newest so lower indices (newer) overwrite older ones.
		for src in sources.iter().rev() {
			for (k, v) in
				src.writeset.range::<ByteSlice, _>((Bound::Included(beg), Bound::Excluded(end)))
			{
				merged.insert(k.clone(), v.clone());
			}
		}
		match direction {
			Direction::Forward => merged.into_iter().collect(),
			Direction::Reverse => merged.into_iter().rev().collect(),
		}
	}

	fn assert_matches_reference(sources: Vec<Arc<Merge>>, beg: &str, end: &str) {
		let beg = ByteSlice::from(beg);
		let end = ByteSlice::from(end);
		for direction in [Direction::Forward, Direction::Reverse] {
			let expected = reference_merge(&sources, &beg, &end, direction);
			let actual: Vec<_> =
				MergeQueueIter::new(sources.clone(), beg.clone(), end.clone(), direction).collect();
			assert_eq!(actual, expected, "direction={direction:?}");
		}
	}

	#[test]
	fn merge_queue_iter_empty_and_disjoint_sources() {
		assert_matches_reference(Vec::new(), "a", "z");
		assert_matches_reference(vec![make_merge(&[])], "a", "z");
		assert_matches_reference(
			vec![make_merge(&[("a", Some("1"))]), make_merge(&[("z", Some("2"))])],
			"b",
			"z",
		);
		// Exclusive end bound must not be yielded; inclusive beg bound must be
		// yielded
		assert_matches_reference(
			vec![make_merge(&[("a", Some("1")), ("b", Some("2")), ("c", Some("3"))])],
			"b",
			"c",
		);
		// Source whose min/max spans [beg, end) but whose only key >= beg
		// equals the exclusive end bound
		assert_matches_reference(vec![make_merge(&[("a", Some("1")), ("c", Some("3"))])], "b", "c");
	}

	#[test]
	fn merge_queue_iter_single_source_across_refill_boundaries() {
		for &count in &[1usize, 2, 7, 8, 9, 15, 16, 17, 35] {
			let mut ws = BTreeMap::new();
			for i in 0..count {
				let k = ByteSlice::from(format!("k_{i:04}"));
				let v = if i % 3 == 0 {
					None
				} else {
					Some(ByteSlice::from(format!("v_{i:04}")))
				};
				ws.insert(k, v);
			}
			let sources = vec![Arc::new(Merge::new(Arc::new(ws)))];
			assert_matches_reference(sources.clone(), "k_0000", "k_9999");
			// Partial sub-range straddling refill boundaries
			assert_matches_reference(sources, "k_0002", "k_0019");
		}
	}

	#[test]
	fn merge_queue_iter_single_active_among_many_non_overlapping() {
		let sources = vec![
			make_merge(&[("a0", Some("1")), ("a1", Some("2"))]),
			make_merge(&[
				("m0", Some("v0")),
				("m1", None),
				("m2", Some("v2")),
				("m3", Some("v3")),
				("m4", Some("v4")),
				("m5", Some("v5")),
				("m6", Some("v6")),
				("m7", Some("v7")),
				("m8", Some("v8")),
				("m9", Some("v9")),
			]),
			make_merge(&[("z0", Some("9"))]),
		];
		assert_matches_reference(sources, "m0", "m9");
	}

	#[test]
	fn merge_queue_iter_newest_wins_and_tombstones() {
		// Source 0 is newest, source 3 is oldest.
		let sources = vec![
			make_merge(&[("b", None), ("d", Some("new_d"))]),
			make_merge(&[("a", Some("s1_a")), ("b", Some("s1_b")), ("c", None)]),
			make_merge(&[("b", Some("s2_b")), ("c", Some("s2_c")), ("d", None)]),
			make_merge(&[("a", Some("s3_a")), ("e", Some("s3_e"))]),
		];
		assert_matches_reference(sources, "a", "f");
	}

	#[test]
	fn merge_queue_iter_many_sources_refill_and_ties() {
		// Exercises many sources with collisions across refill boundaries in
		// both Forward and Reverse directions, matching the benchmark key
		// distribution.
		let (num_sources, total_keys, keys_per_source) = if cfg!(miri) {
			(8usize, 60usize, 12usize)
		} else {
			(64usize, 250usize, 25usize)
		};
		let mut sources = Vec::with_capacity(num_sources);
		for i in 0..num_sources {
			let mut ws = BTreeMap::new();
			for j in 0..keys_per_source {
				let key_idx = (i.wrapping_mul(31) + j.wrapping_mul(17)) % total_keys;
				let key = ByteSlice::from(format!("key_{key_idx:06}"));
				let val = if (i + j) % 5 == 0 {
					None
				} else {
					Some(ByteSlice::from(format!("src_{i}_val_{j}")))
				};
				ws.insert(key, val);
			}
			sources.push(Arc::new(Merge::new(Arc::new(ws))));
		}
		assert_matches_reference(sources.clone(), "key_000000", "key_000250");
		assert_matches_reference(sources.clone(), "key_000010", "key_000180");

		// Early termination via take() matches prefix of reference
		let beg = ByteSlice::from("key_000000");
		let end = ByteSlice::from("key_000250");
		for direction in [Direction::Forward, Direction::Reverse] {
			let expected = reference_merge(&sources, &beg, &end, direction);
			for &n in &[0usize, 1, 7, 8, 9, 100] {
				let actual: Vec<_> =
					MergeQueueIter::new(sources.clone(), beg.clone(), end.clone(), direction)
						.take(n)
						.collect();
				assert_eq!(actual, expected[..n.min(expected.len())]);
			}
		}
	}
}
