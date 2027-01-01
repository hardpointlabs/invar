//! Redis list commands: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`,
//! `LINDEX`, `LSET`, `LREM`, `LTRIM`, `LINSERT`, `LPUSHX`, `RPUSHX`,
//! `RPOPLPUSH` and `LPOS`.
//!
//! # Layout (RFC 0005)
//!
//! A list is a sequence of **pages**, like Redis's quicklist laid out in the
//! KV store. Each page is one entry holding a run of consecutive elements, and
//! page keys sort in list order, so a list is read in order, from either end,
//! with one range iterator and no links to follow.
//!
//! * The **sentinel** (public key, type byte `List | NAMESPACE_FLAG`) holds
//!   `size (u64, big endian) || head_len (u8) || head page key || tail page
//!   key`, then the namespace trailer (RFC 0001). See [`List`].
//! * Every list has a generated namespace `+<db>:<16 random bytes>` holding
//!   nothing but its pages. A **page** lives at `<namespace> ':' <position
//!   key>` and stores `count (u16, big endian) || count × (len (LEB128) ||
//!   element)`. See [`Page`].
//! * **Position keys** ([`position`]) are order-preserving byte strings with
//!   room between any two of them, so a page can be split in the middle of the
//!   list without moving the others.
//!
//! A page always holds at least one element (an emptied page is deleted), at
//! most [`PAGE_MAX_ELEMENTS`] of them, and is not grown past
//! [`PAGE_TARGET_BYTES`] by adding an element; an element larger than that
//! gets a page to itself.
//!
//! Lists written in the earlier linked-node layout, including any list whose
//! elements are addressed by its name, are not readable: commands on them fail
//! with an error and leave them untouched (compatibility is handled outside
//! this module, see RFC 0005).
//!
//! Every command returns a [`QueuedOp`] with a [`DbOp`] half that loads and
//! mutates the list inside the session-managed transaction and a [`WireOp`]
//! half that renders the result to RESP.

use std::collections::VecDeque;
use std::ops::Bound;

use bytes::Bytes;
use kv::kv::{BoxFuture, Entry, Error as KvError, Item, KeyValueIterator, Tx};

use crate::common::namespace::ElementPrefix;
use crate::common::namespace::{self, base_type, encode_sentinel, new_namespace, prefix_of};
use crate::common::op::{err_resp, DbError, DbOp, DbResult, QueuedOp, WireOp};
use crate::common::session::Session;
use crate::common::ValueType;
use crate::resp::RespValue;
use smallvec::SmallVec;

/// A page is not grown past this many encoded bytes by adding an element.
#[cfg(not(test))]
const PAGE_TARGET_BYTES: usize = 2048;
/// The most elements a page holds.
#[cfg(not(test))]
const PAGE_MAX_ELEMENTS: usize = 512;
/// Unit tests use tiny pages, so that splits, merges and operations spanning
/// many pages are exercised by small lists.
#[cfg(test)]
const PAGE_TARGET_BYTES: usize = 48;
#[cfg(test)]
const PAGE_MAX_ELEMENTS: usize = 4;
/// A page an operation leaves smaller than this is merged into an adjacent
/// page that the operation has already read, if the two fit in one.
const MERGE_BELOW_BYTES: usize = PAGE_TARGET_BYTES / 4;
/// Longest position key a split may create before the pages next to it are
/// re-keyed (see [`write_split`]).
const MAX_POSITION_KEY: usize = 32;
/// Bytes of a page's element count.
const PAGE_HEADER: usize = 2;
/// Metadata type byte stamped on every list entry, matching `ValueType::List`.
const TYPE_LIST: u8 = ValueType::List as u8;

/// Anything the wire side of a crashed `DbOp` is allowed to claim if the
/// result shape is unexpected (a "can't happen" guard).
fn internal_error() -> RespValue {
    RespValue::Error(Bytes::from_static(b"ERR internal error"))
}

/// A sentinel or page that does not decode, or that disagrees with the rest
/// of the list.
fn corrupt() -> DbError {
    DbError::Redis("internal error: corrupt list".into())
}

/// A list in a layout this release does not read.
fn unsupported() -> DbError {
    DbError::Redis("internal error: list stored in an unsupported layout".into())
}

// --- Position keys ---

/// Order-preserving page keys with room between any two (fractional
/// indexing):
///
/// ```text
/// position key = integer part || fraction
/// integer part = one header byte (0x80 + n for a non-negative value of n
///                magnitude bytes, 0x80 - n for a negative one, whose magnitude
///                bytes are stored complemented), then the n big-endian
///                magnitude bytes without leading zeros
/// fraction     = zero or more bytes, never ending in 0x00
/// ```
///
/// Keys compare bytewise in list order, and an empty fraction sorts before any
/// non-empty one with the same integer part, as `n` sorts before `n.x`.
mod position {
    /// The key of integer `n` with an empty fraction.
    pub(super) fn from_int(n: i64) -> Vec<u8> {
        with_fraction(n, &[])
    }

    fn with_fraction(n: i64, fraction: &[u8]) -> Vec<u8> {
        let magnitude = n.unsigned_abs().to_be_bytes();
        let zeros = magnitude.iter().take_while(|&&b| b == 0).count();
        let magnitude = &magnitude[zeros..];
        let mut out = Vec::with_capacity(1 + magnitude.len() + fraction.len());
        if n >= 0 {
            out.push(0x80 + magnitude.len() as u8);
            out.extend_from_slice(magnitude);
        } else {
            out.push(0x80 - magnitude.len() as u8);
            out.extend(magnitude.iter().map(|b| !b));
        }
        out.extend_from_slice(fraction);
        out
    }

    /// Splits a key into its integer part and its fraction, or `None` if it
    /// is not a well-formed position key.
    pub(super) fn split(key: &[u8]) -> Option<(i64, &[u8])> {
        let (&header, rest) = key.split_first()?;
        let negative = header < 0x80;
        let n = if negative {
            0x80 - header
        } else {
            header - 0x80
        } as usize;
        if n > 8 || rest.len() < n {
            return None;
        }
        let mut magnitude = 0u64;
        for (i, &b) in rest[..n].iter().enumerate() {
            let b = if negative { !b } else { b };
            if i == 0 && b == 0 {
                return None; // leading zero: not the canonical encoding
            }
            magnitude = magnitude << 8 | u64::from(b);
        }
        let value = if negative {
            if n == 0 || magnitude > 1 << 63 {
                return None;
            }
            0u64.wrapping_sub(magnitude) as i64
        } else {
            i64::try_from(magnitude).ok()?
        };
        let fraction = &rest[n..];
        if fraction.last() == Some(&0) {
            return None;
        }
        Some((value, fraction))
    }

    /// A key sorting before `key`, with nothing required in between: the
    /// integer part alone when `key` has a fraction, otherwise the previous
    /// integer. So pushes at the head only ever create integer keys.
    pub(super) fn before(key: &[u8]) -> Option<Vec<u8>> {
        let (n, fraction) = split(key)?;
        if fraction.is_empty() {
            n.checked_sub(1).map(from_int)
        } else {
            Some(from_int(n))
        }
    }

    /// The next integer after `key`'s integer part, which sorts after `key`.
    pub(super) fn after(key: &[u8]) -> Option<Vec<u8>> {
        let (n, _) = split(key)?;
        n.checked_add(1).map(from_int)
    }

    /// A key sorting strictly between `lo` and `hi` (`lo < hi`): an integer
    /// when one fits, otherwise `lo`'s integer part with a fraction between
    /// theirs.
    pub(super) fn between(lo: &[u8], hi: &[u8]) -> Option<Vec<u8>> {
        if lo >= hi {
            return None;
        }
        let (a, fa) = split(lo)?;
        let (b, fb) = split(hi)?;
        let gap = i128::from(b) - i128::from(a);
        Some(if gap >= 2 {
            from_int(a + 1)
        } else if gap == 1 && !fb.is_empty() {
            from_int(b)
        } else if gap == 1 {
            with_fraction(a, &midpoint(fa, None))
        } else {
            with_fraction(a, &midpoint(fa, Some(fb)))
        })
    }

    /// A fraction strictly between `lo` and `hi` (no `hi`: below 1.0), read as
    /// base-256 digits after the point. Neither input ends in a zero digit,
    /// and neither does the result.
    fn midpoint(lo: &[u8], hi: Option<&[u8]>) -> Vec<u8> {
        let mut out = Vec::new();
        let mut i = 0;
        if let Some(hi) = hi {
            while i < hi.len() && lo.get(i).copied().unwrap_or(0) == hi[i] {
                out.push(hi[i]);
                i += 1;
            }
        }
        let lo = lo.get(i..).unwrap_or(&[]);
        let hi = hi.map(|h| &h[i..]);
        let low = u16::from(lo.first().copied().unwrap_or(0));
        let high = hi.and_then(|h| h.first()).map_or(256, |&d| u16::from(d));
        if high - low > 1 {
            out.push(((low + high) / 2) as u8);
        } else if let Some(hi) = hi.filter(|h| h.len() > 1) {
            out.push(hi[0]);
        } else {
            out.push(low as u8);
            out.extend(midpoint(lo.get(1..).unwrap_or(&[]), None));
        }
        out
    }
}

// --- Pages ---

/// The storage key of the page at position `pos` of the list whose
/// namespace is `prefix`.
fn page_key(prefix: &[u8], pos: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 1 + pos.len());
    key.extend_from_slice(prefix);
    key.push(b':');
    key.extend_from_slice(pos);
    key
}

fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        len += 1;
        n >>= 7;
    }
    len
}

/// Decodes a LEB128 length, returning it and the bytes it took.
fn get_varint(buf: &[u8]) -> Option<(usize, usize)> {
    let mut value = 0u64;
    for (i, &b) in buf.iter().enumerate().take(10) {
        value |= u64::from(b & 0x7f).checked_shl(7 * i as u32)?;
        if b & 0x80 == 0 {
            return Some((usize::try_from(value).ok()?, i + 1));
        }
    }
    None
}

/// Encoded bytes one element takes in a page.
fn element_cost(element: &[u8]) -> usize {
    varint_len(element.len()) + element.len()
}

/// One page: a run of consecutive elements, in list order.
#[derive(Debug, Clone)]
struct Page {
    pos: Vec<u8>,
    elements: VecDeque<Vec<u8>>,
    /// Encoded bytes of the elements (without the count).
    bytes: usize,
}

impl Page {
    fn new(pos: Vec<u8>) -> Self {
        Self {
            pos,
            elements: VecDeque::new(),
            bytes: 0,
        }
    }

    fn with_elements(pos: Vec<u8>, elements: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let elements: VecDeque<Vec<u8>> = elements.into_iter().collect();
        let bytes = elements.iter().map(|e| element_cost(e)).sum();
        Self {
            pos,
            elements,
            bytes,
        }
    }

    fn decode(pos: Vec<u8>, value: &[u8]) -> Result<Self, DbError> {
        let count = page_count(value)?;
        let mut elements = VecDeque::with_capacity(count);
        let mut rest = &value[PAGE_HEADER..];
        for _ in 0..count {
            let (len, used) = get_varint(rest).ok_or_else(corrupt)?;
            let end = used.checked_add(len).filter(|&end| end <= rest.len());
            let end = end.ok_or_else(corrupt)?;
            elements.push_back(rest[used..end].to_vec());
            rest = &rest[end..];
        }
        if !rest.is_empty() || elements.is_empty() {
            return Err(corrupt());
        }
        Ok(Self {
            pos,
            bytes: value.len() - PAGE_HEADER,
            elements,
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(PAGE_HEADER + self.bytes);
        out.extend_from_slice(&(self.elements.len() as u16).to_be_bytes());
        for element in &self.elements {
            put_varint(&mut out, element.len());
            out.extend_from_slice(element);
        }
        out
    }

    fn len(&self) -> usize {
        self.elements.len()
    }

    fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }

    fn encoded_len(&self) -> usize {
        PAGE_HEADER + self.bytes
    }

    /// Whether `element` can be added without breaking the page limits.
    fn fits(&self, element: &[u8]) -> bool {
        self.len() < PAGE_MAX_ELEMENTS
            && self.encoded_len() + element_cost(element) <= PAGE_TARGET_BYTES
    }

    /// Whether the page breaks the limits and must be split before it is
    /// written. A single element over the byte target is allowed.
    fn oversized(&self) -> bool {
        self.len() > PAGE_MAX_ELEMENTS || (self.len() > 1 && self.encoded_len() > PAGE_TARGET_BYTES)
    }

    /// Whether this page and `other` fit in one page.
    fn can_merge(&self, other: &Page) -> bool {
        self.len() + other.len() <= PAGE_MAX_ELEMENTS
            && PAGE_HEADER + self.bytes + other.bytes <= PAGE_TARGET_BYTES
    }

    fn push(&mut self, element: Vec<u8>, at_back: bool) {
        self.bytes += element_cost(&element);
        if at_back {
            self.elements.push_back(element);
        } else {
            self.elements.push_front(element);
        }
    }

    fn pop(&mut self, at_back: bool) -> Option<Vec<u8>> {
        let element = if at_back {
            self.elements.pop_back()
        } else {
            self.elements.pop_front()
        }?;
        self.bytes -= element_cost(&element);
        Some(element)
    }

    fn insert(&mut self, index: usize, element: Vec<u8>) {
        self.bytes += element_cost(&element);
        self.elements.insert(index, element);
    }

    fn replace(&mut self, index: usize, element: Vec<u8>) {
        self.bytes = self.bytes - element_cost(&self.elements[index]) + element_cost(&element);
        self.elements[index] = element;
    }

    /// Keeps only the elements at `range` (indexes into this page).
    fn keep(&mut self, range: std::ops::Range<usize>) {
        self.elements.truncate(range.end);
        self.elements.drain(..range.start);
        self.bytes = self.elements.iter().map(|e| element_cost(e)).sum();
    }

    /// Removes up to `limit` (`None`: all) elements equal to `value`, the
    /// ones nearest the front first (`from_front`) or the back. Returns how
    /// many were removed.
    fn remove_matching(&mut self, value: &[u8], from_front: bool, limit: Option<u64>) -> u64 {
        let mut drop = vec![false; self.len()];
        let mut removed = 0u64;
        let order: Box<dyn Iterator<Item = usize>> = if from_front {
            Box::new(0..self.len())
        } else {
            Box::new((0..self.len()).rev())
        };
        for i in order {
            if limit.is_some_and(|l| removed >= l) {
                break;
            }
            if self.elements[i] == value {
                drop[i] = true;
                removed += 1;
            }
        }
        if removed > 0 {
            let mut i = 0;
            self.elements.retain(|_| {
                let keep = !drop[i];
                i += 1;
                keep
            });
            self.bytes = self.elements.iter().map(|e| element_cost(e)).sum();
        }
        removed
    }
}

/// The element count of an encoded page, without decoding its elements.
fn page_count(value: &[u8]) -> Result<usize, DbError> {
    let header = value.get(..PAGE_HEADER).ok_or_else(corrupt)?;
    Ok(u16::from_be_bytes([header[0], header[1]]) as usize)
}

/// A page as stored, decoded only on demand.
struct RawPage {
    pos: Vec<u8>,
    value: Vec<u8>,
}

impl RawPage {
    fn count(&self) -> Result<usize, DbError> {
        page_count(&self.value)
    }

    fn decode(self) -> Result<Page, DbError> {
        Page::decode(self.pos, &self.value)
    }
}

/// Splits `elements` in halves until every part fits in a page.
fn split_elements(elements: Vec<Vec<u8>>) -> Vec<Vec<Vec<u8>>> {
    let page = Page::with_elements(Vec::new(), elements);
    if !page.oversized() {
        return vec![page.elements.into()];
    }
    let mut first: Vec<Vec<u8>> = page.elements.into();
    let second = first.split_off(first.len() / 2);
    let mut parts = split_elements(first);
    parts.extend(split_elements(second));
    parts
}

/// The pages of one list, in list order from the head (`forward`) or the
/// tail, read with one range iterator.
struct Pages {
    iter: Box<dyn KeyValueIterator>,
    skip: usize,
    /// The positions the first and the last page must have, if checked: the
    /// sentinel's end pages, when iterating from one end to the other.
    /// Anything else means an end page is missing, and the list is corrupt.
    expect_first: Option<Vec<u8>>,
    expect_last: Option<Vec<u8>>,
    /// The position of the page returned last, while `expect_last` is set.
    last: Option<Vec<u8>>,
}

impl Pages {
    /// Opens an iterator over the pages of the list in namespace `prefix`,
    /// from the head (`forward`) or the tail. With `beyond`, it starts after
    /// that position in the direction of iteration.
    async fn open(
        tx: &dyn Tx,
        prefix: &[u8],
        forward: bool,
        beyond: Option<&[u8]>,
    ) -> Result<Self, DbError> {
        let low = page_key(prefix, &[]);
        let mut high = prefix.to_vec();
        high.push(b':' + 1);
        let beyond = beyond.map(|pos| page_key(prefix, pos));
        let iter = if forward {
            let start = match &beyond {
                Some(key) => Bound::Excluded(key.as_slice()),
                None => Bound::Included(low.as_slice()),
            };
            tx.new_range_iterator(start, Bound::Excluded(&high)).await?
        } else {
            let end = match &beyond {
                Some(key) => Bound::Excluded(key.as_slice()),
                None => Bound::Excluded(high.as_slice()),
            };
            tx.new_range_iterator_rev(Bound::Included(&low), end)
                .await?
        };
        Ok(Self {
            iter,
            skip: low.len(),
            expect_first: None,
            expect_last: None,
            last: None,
        })
    }

    async fn next(&mut self) -> Result<Option<RawPage>, DbError> {
        if !self.iter.next().await {
            return match self.iter.err() {
                Some(e) => Err(DbError::Kv(e.clone())),
                None if self.expect_first.is_some() => Err(corrupt()),
                None if self.expect_last.is_some() && self.last != self.expect_last => {
                    Err(corrupt())
                }
                None => Ok(None),
            };
        }
        let item = self.iter.item().ok_or_else(corrupt)?;
        let pos = item.key().get(self.skip..).ok_or_else(corrupt)?;
        if position::split(pos).is_none() {
            return Err(corrupt());
        }
        if let Some(expected) = self.expect_first.take() {
            if pos != expected.as_slice() {
                return Err(corrupt());
            }
        }
        if self.expect_last.is_some() {
            self.last = Some(pos.to_vec());
        }
        Ok(Some(RawPage {
            pos: pos.to_vec(),
            value: item.value().to_vec(),
        }))
    }

    async fn close(mut self) -> Result<(), DbError> {
        self.iter.close().await.map_err(DbError::Kv)
    }
}

// --- The list ---

/// A list's sentinel: its size, the positions of its end pages and the
/// namespace its pages live under. Operations change it in memory and
/// [`List::save`] writes it back.
struct List {
    prefix: ElementPrefix,
    size: u64,
    head: Vec<u8>,
    tail: Vec<u8>,
    /// The sentinel as read, for its TTL; `None` for a list being created.
    sentinel: Option<Item>,
}

impl List {
    /// Reads the list at `public_key`. `None` if there is no such key, and
    /// `WRONGTYPE` if it holds something else. `legacy` is the name-derived
    /// prefix of the key, only used to tell that a list is in an unsupported
    /// layout.
    async fn load(tx: &dyn Tx, public_key: &[u8], legacy: &[u8]) -> Result<Option<Self>, DbError> {
        let item = match tx.get(public_key).await {
            Ok(item) => item,
            Err(KvError::KeyNotFound) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if base_type(item.metadata()) != TYPE_LIST {
            return Err(DbError::WrongType);
        }
        let prefix = prefix_of(&item, legacy)?;
        if !prefix.is_explicit() || prefix.first() != Some(&b'+') {
            return Err(unsupported());
        }
        let payload = namespace::payload(&item)?;
        let (size, rest) = payload.split_at_checked(8).ok_or_else(corrupt)?;
        let size = u64::from_be_bytes(size.try_into().expect("8 bytes"));
        let (&head_len, rest) = rest.split_first().ok_or_else(corrupt)?;
        let (head, tail) = rest
            .split_at_checked(head_len as usize)
            .ok_or_else(corrupt)?;
        if size == 0 || position::split(head).is_none() || position::split(tail).is_none() {
            return Err(corrupt());
        }
        let (head, tail) = (head.to_vec(), tail.to_vec());
        Ok(Some(Self {
            prefix,
            size,
            head,
            tail,
            sentinel: Some(item),
        }))
    }

    /// A new, empty list for the key whose name-derived prefix is `legacy`,
    /// in a namespace of its own.
    fn create(legacy: &[u8]) -> Result<Self, DbError> {
        Ok(Self {
            prefix: new_namespace(legacy)?,
            size: 0,
            head: Vec::new(),
            tail: Vec::new(),
            sentinel: None,
        })
    }

    /// Writes the sentinel back, keeping the key's TTL, or deletes it if the
    /// list is empty.
    fn save(&self, tx: &dyn Tx, public_key: &[u8]) -> Result<(), DbError> {
        if self.size == 0 {
            return tx.delete(public_key).map_err(DbError::from);
        }
        let mut payload = Vec::with_capacity(9 + self.head.len() + self.tail.len());
        payload.extend_from_slice(&self.size.to_be_bytes());
        payload.push(self.head.len() as u8);
        payload.extend_from_slice(&self.head);
        payload.extend_from_slice(&self.tail);
        let (value, metadata) = encode_sentinel(payload, TYPE_LIST, &self.prefix);
        let mut entry = Entry::new(public_key.to_vec(), value).metadata(metadata);
        if let Some(item) = &self.sentinel {
            entry = entry.keep_ttl_of(item);
        }
        tx.set(entry).map_err(DbError::from)
    }

    async fn read_page(&self, tx: &dyn Tx, pos: &[u8]) -> Result<Page, DbError> {
        match tx.get(&page_key(&self.prefix, pos)).await {
            Ok(item) => Page::decode(pos.to_vec(), item.value()),
            Err(KvError::KeyNotFound) => Err(corrupt()),
            Err(e) => Err(e.into()),
        }
    }

    fn write_page(&self, tx: &dyn Tx, page: &Page) -> Result<(), DbError> {
        debug_assert!(!page.is_empty() && !page.oversized());
        let entry =
            Entry::new(page_key(&self.prefix, &page.pos), page.encode()).metadata(TYPE_LIST);
        tx.set(entry).map_err(DbError::from)
    }

    fn delete_page(&self, tx: &dyn Tx, pos: &[u8]) -> Result<(), DbError> {
        tx.delete(&page_key(&self.prefix, pos))
            .map_err(DbError::from)
    }

    /// Opens an iterator over the list's pages, like [`Pages::open`]. One
    /// that starts at an end checks that its first page is the one the
    /// sentinel names for that end, and, if it runs out of pages, that the
    /// last one was the sentinel's other end.
    async fn pages(
        &self,
        tx: &dyn Tx,
        forward: bool,
        beyond: Option<&[u8]>,
    ) -> Result<Pages, DbError> {
        let mut pages = Pages::open(tx, &self.prefix, forward, beyond).await?;
        if beyond.is_none() {
            let (first, last) = if forward {
                (&self.head, &self.tail)
            } else {
                (&self.tail, &self.head)
            };
            pages.expect_first = Some(first.clone());
            pages.expect_last = Some(last.clone());
        }
        Ok(pages)
    }

    /// Pushes `values` one at a time at the tail (`at_tail`) or the head:
    /// they go into the end page while it has room, then into new pages.
    async fn push(
        &mut self,
        tx: &dyn Tx,
        values: &[Vec<u8>],
        at_tail: bool,
    ) -> Result<(), DbError> {
        let mut page = if self.size == 0 {
            let pos = position::from_int(0);
            self.head = pos.clone();
            self.tail = pos.clone();
            Page::new(pos)
        } else {
            let end = if at_tail { &self.tail } else { &self.head };
            self.read_page(tx, end).await?
        };
        // A full end page is left as it is.
        let mut changed = false;
        for value in values {
            if !page.is_empty() && !page.fits(value) {
                if changed {
                    self.write_page(tx, &page)?;
                }
                let pos = if at_tail {
                    position::after(&page.pos)
                } else {
                    position::before(&page.pos)
                };
                let pos = pos.ok_or_else(corrupt)?;
                if at_tail {
                    self.tail = pos.clone();
                } else {
                    self.head = pos.clone();
                }
                page = Page::new(pos);
            }
            page.push(value.clone(), at_tail);
            changed = true;
            self.size += 1;
        }
        if changed {
            self.write_page(tx, &page)?;
        }
        Ok(())
    }

    /// Removes and returns the element at the tail (`from_tail`) or the
    /// head. When its page empties, the page is deleted and the next one is
    /// found with an iterator from that end.
    async fn pop(&mut self, tx: &dyn Tx, from_tail: bool) -> Result<Option<Vec<u8>>, DbError> {
        if self.size == 0 {
            return Ok(None);
        }
        let end = if from_tail { &self.tail } else { &self.head };
        let mut page = self.read_page(tx, end).await?;
        let value = page.pop(from_tail).ok_or_else(corrupt)?;
        self.size -= 1;
        if !page.is_empty() {
            self.write_page(tx, &page)?;
            return Ok(Some(value));
        }
        self.delete_page(tx, &page.pos)?;
        if self.size == 0 {
            self.head.clear();
            self.tail.clear();
            return Ok(Some(value));
        }
        let mut pages = self.pages(tx, !from_tail, Some(&page.pos)).await?;
        let next = pages.next().await?.ok_or_else(corrupt)?;
        pages.close().await?;
        if from_tail {
            self.tail = next.pos;
        } else {
            self.head = next.pos;
        }
        Ok(Some(value))
    }

    /// Finds the page holding element `index` (below the size), iterating
    /// from the nearer end and skipping whole pages by their count.
    async fn locate(&self, tx: &dyn Tx, index: u64) -> Result<Located, DbError> {
        let forward = index <= self.size - 1 - index;
        let mut cursor = self.pages(tx, forward, None).await?;
        let mut previous = None;
        // Forward: index of the page's first element. Backward: one past the
        // index of the page's last element.
        let mut edge = if forward { 0 } else { self.size };
        loop {
            let raw = cursor.next().await?.ok_or_else(corrupt)?;
            let count = raw.count()? as u64;
            let first = if forward {
                edge
            } else {
                edge.checked_sub(count).ok_or_else(corrupt)?
            };
            if (first..first + count).contains(&index) {
                return Ok(Located {
                    page: raw.decode()?,
                    first,
                    forward,
                    previous,
                    cursor,
                });
            }
            edge = if forward { first + count } else { first };
            previous = Some(raw.pos);
        }
    }

    /// Writes `page`, which may have outgrown the limits: it is split in
    /// halves, the first keeping its key and the others getting keys between
    /// it and `next`, the position of the page after it (`None` at the tail,
    /// which then moves). `first` is the index of the page's first element.
    ///
    /// If a new key would be longer than [`MAX_POSITION_KEY`], which takes
    /// thousands of splits at one spot, the pages from the split point to the
    /// nearer end are re-keyed to consecutive integers instead. Toward the
    /// head they end just below `next`'s integer part, toward the tail they
    /// start just above `page`'s, so no page outside the run moves.
    async fn write_split(
        &mut self,
        tx: &dyn Tx,
        page: Page,
        next: Option<Vec<u8>>,
        first: u64,
    ) -> Result<(), DbError> {
        if !page.oversized() {
            return self.write_page(tx, &page);
        }
        let page_len = page.len() as u64;
        let mut parts = split_elements(page.elements.into()).into_iter();
        let head_part = Page::with_elements(page.pos, parts.next().ok_or_else(corrupt)?);
        let mut new_pages = Vec::new();
        let mut last = head_part.pos.clone();
        for part in parts {
            let pos = match &next {
                Some(next) => position::between(&last, next),
                None => position::after(&last),
            };
            let pos = pos.ok_or_else(corrupt)?;
            last = pos.clone();
            new_pages.push(Page::with_elements(pos, part));
        }
        if new_pages.iter().all(|p| p.pos.len() <= MAX_POSITION_KEY) {
            self.write_page(tx, &head_part)?;
            for p in &new_pages {
                self.write_page(tx, p)?;
            }
            if next.is_none() {
                self.tail = last;
            }
            return Ok(());
        }
        // Only `between` makes long keys, so there is a page after this one.
        let next = next.ok_or_else(corrupt)?;
        let after = self.size - first - page_len;
        if first <= after {
            // Re-key from the head up to the split, ending below `next`.
            let mut run = Vec::new();
            let mut cursor = self.pages(tx, true, None).await?;
            loop {
                let raw = cursor.next().await?.ok_or_else(corrupt)?;
                if raw.pos == head_part.pos {
                    break;
                }
                run.push(raw.decode()?);
            }
            cursor.close().await?;
            for p in &run {
                self.delete_page(tx, &p.pos)?;
            }
            self.delete_page(tx, &head_part.pos)?;
            run.push(head_part);
            run.extend(new_pages);
            let (limit, _) = position::split(&next).ok_or_else(corrupt)?;
            let start = limit.checked_sub(run.len() as i64).ok_or_else(corrupt)?;
            for (i, mut p) in run.into_iter().enumerate() {
                p.pos = position::from_int(start + i as i64);
                self.write_page(tx, &p)?;
            }
            self.head = position::from_int(start);
        } else {
            // Re-key from the split to the tail, starting above this page.
            let mut run = new_pages;
            let mut cursor = self.pages(tx, true, Some(&head_part.pos)).await?;
            while let Some(raw) = cursor.next().await? {
                let p = raw.decode()?;
                self.delete_page(tx, &p.pos)?;
                run.push(p);
            }
            cursor.close().await?;
            self.write_page(tx, &head_part)?;
            let (base, _) = position::split(&head_part.pos).ok_or_else(corrupt)?;
            let mut pos = Vec::new();
            for (i, mut p) in run.into_iter().enumerate() {
                let n = base.checked_add(i as i64 + 1).ok_or_else(corrupt)?;
                pos = position::from_int(n);
                p.pos = pos.clone();
                self.write_page(tx, &p)?;
            }
            self.tail = pos;
        }
        Ok(())
    }

    /// Reads the elements at `start..=stop` (within the list), iterating from
    /// whichever end skips fewer elements.
    async fn range(&self, tx: &dyn Tx, start: u64, stop: u64) -> Result<Vec<Vec<u8>>, DbError> {
        let forward = start <= self.size - 1 - stop;
        let mut cursor = self.pages(tx, forward, None).await?;
        let mut chunks: Vec<Vec<Vec<u8>>> = Vec::new();
        let mut edge = if forward { 0 } else { self.size };
        loop {
            let raw = cursor.next().await?.ok_or_else(corrupt)?;
            let count = raw.count()? as u64;
            let first = if forward {
                edge
            } else {
                edge.checked_sub(count).ok_or_else(corrupt)?
            };
            let end = first + count; // one past the page's last index
            if end > start && first <= stop {
                let page = raw.decode()?;
                let from = (start.max(first) - first) as usize;
                let to = (end.min(stop + 1) - first) as usize;
                chunks.push(page.elements.range(from..to).cloned().collect());
            }
            if (forward && end > stop) || (!forward && first <= start) {
                break;
            }
            edge = if forward { end } else { first };
        }
        cursor.close().await?;
        if !forward {
            chunks.reverse();
        }
        Ok(chunks.into_iter().flatten().collect())
    }

    /// The index of the first element equal to `value`, from the head.
    async fn position_of(&self, tx: &dyn Tx, value: &[u8]) -> Result<Option<u64>, DbError> {
        let mut cursor = self.pages(tx, true, None).await?;
        let mut first = 0u64;
        while let Some(raw) = cursor.next().await? {
            let page = raw.decode()?;
            if let Some(i) = page.elements.iter().position(|e| e == value) {
                cursor.close().await?;
                return Ok(Some(first + i as u64));
            }
            first += page.len() as u64;
        }
        cursor.close().await?;
        Ok(None)
    }

    /// Removes elements equal to `value`, from the head (`forward`) or the
    /// tail, stopping once `limit` are removed (`None`: all). Pages that
    /// lose elements are rewritten, or deleted when emptied, and a page left
    /// small is merged into the adjacent page read just before it.
    async fn remove(
        &mut self,
        tx: &dyn Tx,
        forward: bool,
        limit: Option<u64>,
        value: &[u8],
    ) -> Result<u64, DbError> {
        let far_end = if forward { &self.tail } else { &self.head }.clone();
        let mut cursor = self.pages(tx, forward, None).await?;
        let mut removed = 0u64;
        // The last surviving page visited, not written yet, and whether it
        // changed.
        let mut pending: Option<(Page, bool)> = None;
        let mut first_survivor: Option<Vec<u8>> = None;
        let mut reached_far_end = false;
        while limit.is_none_or(|l| removed < l) {
            let Some(raw) = cursor.next().await? else {
                break;
            };
            reached_far_end |= raw.pos == far_end;
            let mut page = raw.decode()?;
            let n = page.remove_matching(value, forward, limit.map(|l| l - removed));
            removed += n;
            self.size = self.size.checked_sub(n).ok_or_else(corrupt)?;
            let changed = n > 0;
            if page.is_empty() {
                self.delete_page(tx, &page.pos)?;
                continue;
            }
            if let Some((mut kept, kept_changed)) = pending.take() {
                let small =
                    |p: &Page, changed: bool| changed && p.encoded_len() < MERGE_BELOW_BYTES;
                if (small(&page, changed) || small(&kept, kept_changed)) && kept.can_merge(&page) {
                    // `kept` keeps its key; the pages between them are gone.
                    self.delete_page(tx, &page.pos)?;
                    if forward {
                        page.elements.into_iter().for_each(|e| kept.push(e, true));
                    } else {
                        page.elements
                            .into_iter()
                            .rev()
                            .for_each(|e| kept.push(e, false));
                    }
                    pending = Some((kept, true));
                    continue;
                }
                if kept_changed {
                    self.write_page(tx, &kept)?;
                }
            }
            first_survivor.get_or_insert_with(|| page.pos.clone());
            pending = Some((page, changed));
        }
        let last_survivor = pending.as_ref().map(|(p, _)| p.pos.clone());
        if let Some((kept, true)) = &pending {
            self.write_page(tx, kept)?;
        }
        if removed > 0 && self.size > 0 {
            let start_end = match first_survivor {
                Some(pos) => pos,
                None if !reached_far_end => cursor.next().await?.ok_or_else(corrupt)?.pos,
                None => return Err(corrupt()),
            };
            if forward {
                self.head = start_end;
            } else {
                self.tail = start_end;
            }
            if reached_far_end {
                let far = last_survivor.ok_or_else(corrupt)?;
                if forward {
                    self.tail = far;
                } else {
                    self.head = far;
                }
            }
        }
        cursor.close().await?;
        Ok(removed)
    }

    /// Inserts `value` next to the first element equal to `pivot`. Returns
    /// whether the pivot was found.
    async fn insert(
        &mut self,
        tx: &dyn Tx,
        before: bool,
        pivot: &[u8],
        value: Vec<u8>,
    ) -> Result<bool, DbError> {
        let mut cursor = self.pages(tx, true, None).await?;
        let mut first = 0u64;
        while let Some(raw) = cursor.next().await? {
            let mut page = raw.decode()?;
            let Some(i) = page.elements.iter().position(|e| e == pivot) else {
                first += page.len() as u64;
                continue;
            };
            page.insert(if before { i } else { i + 1 }, value);
            self.size += 1;
            let next = if page.oversized() {
                cursor.next().await?.map(|raw| raw.pos)
            } else {
                None
            };
            cursor.close().await?;
            self.write_split(tx, page, next, first).await?;
            return Ok(true);
        }
        cursor.close().await?;
        Ok(false)
    }

    /// Replaces the element at `index` (below the size).
    async fn set(&mut self, tx: &dyn Tx, index: u64, value: Vec<u8>) -> Result<(), DbError> {
        let Located {
            mut page,
            first,
            forward,
            previous,
            mut cursor,
        } = self.locate(tx, index).await?;
        page.replace((index - first) as usize, value);
        let next = match (page.oversized(), forward) {
            (false, _) => None,
            (true, true) => cursor.next().await?.map(|raw| raw.pos),
            (true, false) => previous,
        };
        cursor.close().await?;
        self.write_split(tx, page, next, first).await
    }

    /// Keeps only `start..=stop` (within the list, and not all of it):
    /// whole pages outside the range are deleted from each end and at most
    /// two boundary pages are rewritten.
    async fn trim(&mut self, tx: &dyn Tx, start: u64, stop: u64) -> Result<(), DbError> {
        let mut head_page = None;
        if start > 0 {
            let mut cursor = self.pages(tx, true, None).await?;
            let mut first = 0u64;
            loop {
                let raw = cursor.next().await?.ok_or_else(corrupt)?;
                let count = raw.count()? as u64;
                if first + count <= start {
                    self.delete_page(tx, &raw.pos)?;
                    first += count;
                    continue;
                }
                let mut page = raw.decode()?;
                let end = (first + count).min(stop + 1);
                page.keep((start - first) as usize..(end - first) as usize);
                self.write_page(tx, &page)?;
                self.head = page.pos.clone();
                head_page = Some(page.pos);
                break;
            }
            cursor.close().await?;
        }
        if stop + 1 < self.size {
            let mut cursor = self.pages(tx, false, None).await?;
            let mut end = self.size;
            loop {
                let raw = cursor.next().await?.ok_or_else(corrupt)?;
                if head_page.as_ref() == Some(&raw.pos) {
                    // Trimmed on both sides already.
                    self.tail = raw.pos;
                    break;
                }
                let count = raw.count()? as u64;
                let first = end.checked_sub(count).ok_or_else(corrupt)?;
                if first > stop {
                    self.delete_page(tx, &raw.pos)?;
                    end = first;
                    continue;
                }
                let mut page = raw.decode()?;
                page.keep(0..(stop + 1 - first) as usize);
                self.write_page(tx, &page)?;
                self.tail = page.pos;
                break;
            }
            cursor.close().await?;
        }
        self.size = stop - start + 1;
        Ok(())
    }

    /// Deletes every page and the sentinel.
    async fn delete(self, tx: &dyn Tx, public_key: &[u8]) -> Result<(), DbError> {
        let mut cursor = self.pages(tx, true, None).await?;
        while let Some(raw) = cursor.next().await? {
            self.delete_page(tx, &raw.pos)?;
        }
        cursor.close().await?;
        tx.delete(public_key).map_err(DbError::from)
    }
}

/// The page holding an element, found by [`List::locate`].
struct Located {
    page: Page,
    /// Index of the page's first element.
    first: u64,
    /// Whether the cursor iterates from the head.
    forward: bool,
    /// The page visited just before this one (in the cursor's direction).
    previous: Option<Vec<u8>>,
    cursor: Pages,
}

/// Normalises an `LRANGE`/`LTRIM` style range against `size`, returning the
/// clamped indexes or `None` when it selects nothing.
fn clamp_range(start: i64, stop: i64, size: u64) -> Option<(u64, u64)> {
    let size = size as i64;
    let start = if start < 0 { start + size } else { start }.max(0);
    let stop = if stop < 0 { stop + size } else { stop }.min(size - 1);
    (start <= stop && start < size).then_some((start as u64, stop as u64))
}

/// Normalises an `LINDEX`/`LSET` index against `size`.
fn clamp_index(index: i64, size: u64) -> Option<u64> {
    let size = size as i64;
    let index = if index < 0 { index + size } else { index };
    (0..size).contains(&index).then_some(index as u64)
}

// --- Command functions ---

/// `LPUSH key value [value ...]` — prepends values, returning the new length.
pub fn lpush(session: &Session, key: &[u8], values: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PushOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            values: values.iter().map(|b| b.to_vec()).collect(),
            at_tail: false,
            only_if_exists: false,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `RPUSH key value [value ...]` — appends values, returning the new length.
pub fn rpush(session: &Session, key: &[u8], values: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PushOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            values: values.iter().map(|b| b.to_vec()).collect(),
            at_tail: true,
            only_if_exists: false,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LPUSHX key value` — prepends only if the key exists, returning the new
/// length (0 if the key is absent).
pub fn lpushx(session: &Session, key: &[u8], value: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PushOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            values: vec![value.to_vec()],
            at_tail: false,
            only_if_exists: true,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `RPUSHX key value` — appends only if the key exists, returning the new
/// length (0 if the key is absent).
pub fn rpushx(session: &Session, key: &[u8], value: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PushOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            values: vec![value.to_vec()],
            at_tail: true,
            only_if_exists: true,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LPOP key` — removes and returns the head element, or nil if missing.
pub fn lpop(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PopOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            from_tail: false,
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `RPOP key` — removes and returns the tail element, or nil if missing.
pub fn rpop(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(PopOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            from_tail: true,
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LLEN key` — returns the list length, 0 if missing.
pub fn llen(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LLenOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LRANGE key start stop` — returns the elements in the inclusive range,
/// with negative indices counted from the tail.
pub fn lrange(session: &Session, key: &[u8], start: i64, stop: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LRangeOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            start,
            stop,
        }),
        wire_op: Box::new(BulkArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LINDEX key index` — returns the element at `index` (negative counts from
/// the tail), or nil if out of range or missing.
pub fn lindex(session: &Session, key: &[u8], index: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LIndexOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            index,
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LSET key index value` — sets the element at `index` (negative counts from
/// the tail).
pub fn lset(session: &Session, key: &[u8], index: i64, value: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LSetOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            index,
            value: value.to_vec(),
        }),
        wire_op: Box::new(LSetWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LREM key count value` — removes matching elements; `count` 0 removes all,
/// positive removes from the head, negative from the tail.
pub fn lrem(session: &Session, key: &[u8], count: i64, value: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LRemOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            count,
            value: value.to_vec(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LTRIM key start stop` — keeps only the elements in the inclusive range.
pub fn ltrim(session: &Session, key: &[u8], start: i64, stop: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LTrimOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            start,
            stop,
        }),
        wire_op: Box::new(OkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `LINSERT key BEFORE|AFTER pivot value` — inserts relative to the first
/// occurrence of `pivot`, returning the new length, -1 if `pivot` is absent,
/// or 0 if the key does not exist.
pub fn linsert(
    session: &Session,
    key: &[u8],
    before: bool,
    pivot: &[u8],
    value: &[u8],
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LInsertOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            before,
            pivot: pivot.to_vec(),
            value: value.to_vec(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `RPOPLPUSH source destination` — atomically pops the tail of `source` and
/// pushes it to the head of `destination`, returning the element. If `source`
/// does not exist, nil is returned.
pub fn rpoplpush(session: &Session, source: &[u8], destination: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RPopLPushOp {
            src_public: session.public_key(source),
            src_legacy_prefix: session.private_key(source),
            dst_public: session.public_key(destination),
            dst_legacy_prefix: session.private_key(destination),
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(SmallVec::from([
            String::from_utf8_lossy(&session.public_key(source)).into_owned(),
            String::from_utf8_lossy(&session.public_key(destination)).into_owned()
        ])),
    }
}

/// `LPOS key element [RANK rank] [COUNT count]` — returns the index of the
/// first occurrence of `element`, or nil if not found. RANK and COUNT are
/// accepted but not yet implemented (they default to single-first match).
pub fn lpos(session: &Session, key: &[u8], element: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LPosOp {
            public_key: session.public_key(key),
            legacy_prefix: session.private_key(key),
            element: element.to_vec(),
        }),
        wire_op: Box::new(NullableIntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

// --- DbOp halves ---

struct PushOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    values: Vec<Vec<u8>>,
    at_tail: bool,
    only_if_exists: bool,
}

impl DbOp for PushOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let mut list = match List::load(tx, &self.public_key, &self.legacy_prefix).await? {
                Some(list) => list,
                None if self.only_if_exists => {
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
                None => List::create(&self.legacy_prefix)?,
            };
            list.push(tx, &self.values, self.at_tail).await?;
            list.save(tx, &self.public_key)?;
            let result: DbResult = Box::new(list.size as i64);
            Ok(result)
        })
    }
}

struct PopOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    from_tail: bool,
}

impl DbOp for PopOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let Some(mut list) = List::load(tx, &self.public_key, &self.legacy_prefix).await?
            else {
                let result: DbResult = Box::new(None::<Vec<u8>>);
                return Ok(result);
            };
            let value = list.pop(tx, self.from_tail).await?;
            list.save(tx, &self.public_key)?;
            let result: DbResult = Box::new(value);
            Ok(result)
        })
    }
}

struct LLenOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
}

impl DbOp for LLenOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let list = List::load(tx, &self.public_key, &self.legacy_prefix).await?;
            let result: DbResult = Box::new(list.map_or(0, |l| l.size as i64));
            Ok(result)
        })
    }
}

struct LRangeOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    start: i64,
    stop: i64,
}

impl DbOp for LRangeOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let list = List::load(tx, &self.public_key, &self.legacy_prefix).await?;
            let range = list
                .as_ref()
                .and_then(|l| clamp_range(self.start, self.stop, l.size));
            let out = match (list, range) {
                (Some(list), Some((start, stop))) => list.range(tx, start, stop).await?,
                _ => Vec::new(),
            };
            let result: DbResult = Box::new(out);
            Ok(result)
        })
    }
}

struct LIndexOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    index: i64,
}

impl DbOp for LIndexOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let list = List::load(tx, &self.public_key, &self.legacy_prefix).await?;
            let index = list.as_ref().and_then(|l| clamp_index(self.index, l.size));
            let value = match (list, index) {
                (Some(list), Some(index)) => {
                    let found = list.locate(tx, index).await?;
                    found.cursor.close().await?;
                    Some(found.page.elements[(index - found.first) as usize].clone())
                }
                _ => None,
            };
            let result: DbResult = Box::new(value);
            Ok(result)
        })
    }
}

struct LSetOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    index: i64,
    value: Vec<u8>,
}

impl DbOp for LSetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            // A missing key: `ERR no such key`; an index out of range:
            // `ERR index out of range`.
            let mut list = List::load(tx, &self.public_key, &self.legacy_prefix)
                .await?
                .ok_or(DbError::Kv(KvError::KeyNotFound))?;
            let index = clamp_index(self.index, list.size)
                .ok_or_else(|| DbError::Redis("index out of range".into()))?;
            list.set(tx, index, self.value.clone()).await?;
            list.save(tx, &self.public_key)?;
            let result: DbResult = Box::new(());
            Ok(result)
        })
    }
}

struct LRemOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    count: i64,
    value: Vec<u8>,
}

impl DbOp for LRemOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let Some(mut list) = List::load(tx, &self.public_key, &self.legacy_prefix).await?
            else {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            };
            let limit = (self.count != 0).then(|| self.count.unsigned_abs());
            let removed = list.remove(tx, self.count >= 0, limit, &self.value).await?;
            if removed > 0 {
                list.save(tx, &self.public_key)?;
            }
            let result: DbResult = Box::new(removed as i64);
            Ok(result)
        })
    }
}

struct LTrimOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    start: i64,
    stop: i64,
}

impl DbOp for LTrimOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let result: DbResult = Box::new(());
            let Some(mut list) = List::load(tx, &self.public_key, &self.legacy_prefix).await?
            else {
                return Ok(result);
            };
            match clamp_range(self.start, self.stop, list.size) {
                None => list.delete(tx, &self.public_key).await?,
                Some((0, stop)) if stop == list.size - 1 => {} // nothing to trim
                Some((start, stop)) => {
                    list.trim(tx, start, stop).await?;
                    list.save(tx, &self.public_key)?;
                }
            }
            Ok(result)
        })
    }
}

struct LInsertOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    before: bool,
    pivot: Vec<u8>,
    value: Vec<u8>,
}

impl DbOp for LInsertOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let Some(mut list) = List::load(tx, &self.public_key, &self.legacy_prefix).await?
            else {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            };
            let found = list
                .insert(tx, self.before, &self.pivot, self.value.clone())
                .await?;
            let reply = if found {
                list.save(tx, &self.public_key)?;
                list.size as i64
            } else {
                -1
            };
            let result: DbResult = Box::new(reply);
            Ok(result)
        })
    }
}

struct RPopLPushOp {
    src_public: Vec<u8>,
    src_legacy_prefix: Vec<u8>,
    dst_public: Vec<u8>,
    dst_legacy_prefix: Vec<u8>,
}

impl DbOp for RPopLPushOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let Some(mut src) = List::load(tx, &self.src_public, &self.src_legacy_prefix).await?
            else {
                let result: DbResult = Box::new(None::<Vec<u8>>);
                return Ok(result);
            };
            // A destination of the wrong type, or one that can't be read,
            // fails the command before anything is written. Inside EXEC a
            // failed command keeps what it wrote, so checking it after the pop
            // would lose the element (#236). As in Redis, a missing source
            // replies nil without looking at the destination.
            let same_key = self.dst_public == self.src_public;
            let dst = if same_key {
                None
            } else {
                Some(List::load(tx, &self.dst_public, &self.dst_legacy_prefix).await?)
            };
            let Some(value) = src.pop(tx, true).await? else {
                let result: DbResult = Box::new(None::<Vec<u8>>);
                return Ok(result);
            };
            src.save(tx, &self.src_public)?;
            let mut dst = match dst {
                Some(Some(list)) => list,
                Some(None) => List::create(&self.dst_legacy_prefix)?,
                // The source list, reloaded: its sentinel was just rewritten
                // or deleted.
                None => match List::load(tx, &self.dst_public, &self.dst_legacy_prefix).await? {
                    Some(list) => list,
                    None => List::create(&self.dst_legacy_prefix)?,
                },
            };
            dst.push(tx, std::slice::from_ref(&value), false).await?;
            dst.save(tx, &self.dst_public)?;
            let result: DbResult = Box::new(Some(value));
            Ok(result)
        })
    }
}

struct LPosOp {
    public_key: Vec<u8>,
    legacy_prefix: Vec<u8>,
    element: Vec<u8>,
}

impl DbOp for LPosOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            let pos = match List::load(tx, &self.public_key, &self.legacy_prefix).await? {
                Some(list) => list.position_of(tx, &self.element).await?.map(|p| p as i64),
                None => None,
            };
            let result: DbResult = Box::new(pos);
            Ok(result)
        })
    }
}

// --- WireOp halves ---

/// Replies an integer result.
struct IntWire;

impl WireOp for IntWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<i64>() {
                Ok(value) => RespValue::Integer(*value),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies a null bulk string for `None`, a bulk string otherwise.
struct NullableBulkWire;

impl WireOp for NullableBulkWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Option<Vec<u8>>>() {
                Ok(boxed) => match *boxed {
                    Some(value) => RespValue::BulkString(Some(Bytes::from(value))),
                    None => RespValue::BulkString(None),
                },
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies an array of bulk strings.
struct BulkArrayWire;

impl WireOp for BulkArrayWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Vec<Vec<u8>>>() {
                Ok(boxed) => RespValue::Array(Some(
                    boxed
                        .iter()
                        .map(|v| RespValue::BulkString(Some(Bytes::copy_from_slice(v))))
                        .collect(),
                )),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `+OK` on success, the error otherwise.
struct OkWire;

impl WireOp for OkWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(_) => RespValue::SimpleString(Bytes::from_static(b"OK")),
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `+OK` on success; a missing key becomes `ERR no such key`, any
/// other error (an out-of-range index included) is rendered normally.
struct LSetWire;

impl WireOp for LSetWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(_) => RespValue::SimpleString(Bytes::from_static(b"OK")),
            Err(DbError::Kv(KvError::KeyNotFound)) => {
                RespValue::Error(Bytes::from_static(b"ERR no such key"))
            }
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies null for `None` (LPOS nil), an integer otherwise.
struct NullableIntWire;

impl WireOp for NullableIntWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => {
                if let Ok(boxed) = res.downcast::<Option<i64>>() {
                    match *boxed {
                        Some(n) => RespValue::Integer(n),
                        None => RespValue::BulkString(None),
                    }
                } else {
                    internal_error()
                }
            }
            Err(e) => err_resp(&e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::testutil::test_session;
    use kv::kv::TxIsolation;
    use kv::stats::{CountedTx, TxCounters, TxStats};

    /// Runs one op through its own transaction and commits if it mutates,
    /// then renders the reply.
    async fn exec(session: &Session, op: QueuedOp) -> RespValue {
        crate::testutil::exec(session, op).await
    }

    /// Runs one op like [`exec`] and also returns the KV operations it made.
    async fn counted(session: &Session, op: QueuedOp) -> (RespValue, TxStats) {
        let counters = Arc::new(TxCounters::default());
        let inner = session
            .store()
            .begin(op.is_mutating, TxIsolation::Snapshot)
            .await
            .expect("tx");
        let tx: Box<dyn Tx> = Box::new(CountedTx::new(inner, counters.clone()));
        let outcome = op.db_op.run(&*tx).await;
        if op.is_mutating {
            tx.commit().await.expect("commit");
        } else {
            tx.discard();
        }
        (op.wire_op.reply(outcome), counters.stats())
    }

    /// Reads the list at `key` straight from storage, checks the layout
    /// invariants of RFC 0005 and returns its elements (none if there is no
    /// such key):
    ///
    /// * pages in key order, concatenated, are the list
    /// * the page counts add up to the sentinel's size
    /// * the sentinel's head and tail are the first and last page keys
    /// * no page is empty or over the limits, and every position key is well
    ///   formed (so no fraction ends in 0x00) and at most `MAX_POSITION_KEY`
    ///   bytes long
    /// * nothing but pages lives under the namespace
    async fn stored(s: &Session, key: &[u8]) -> Vec<Vec<u8>> {
        let store = s.store();
        let tx = store.begin(false, TxIsolation::Snapshot).await.expect("tx");
        let list = List::load(&*tx, &s.public_key(key), &s.private_key(key))
            .await
            .expect("load");
        let Some(list) = list else {
            return Vec::new();
        };
        let mut it = tx.new_prefix_iterator(&list.prefix).await.expect("iter");
        let mut elements = Vec::new();
        let mut positions = Vec::new();
        while it.next().await {
            let item = it.item().expect("item");
            let rest = &item.key()[list.prefix.len()..];
            assert_eq!(
                rest.first(),
                Some(&b':'),
                "a non-page entry under the namespace"
            );
            let pos = rest[1..].to_vec();
            assert!(
                position::split(&pos).is_some(),
                "malformed position {pos:?}"
            );
            assert!(pos.len() <= MAX_POSITION_KEY, "position {pos:?} too long");
            assert_eq!(item.metadata(), TYPE_LIST);
            let page = Page::decode(pos.clone(), item.value()).expect("page decodes");
            assert!(
                !page.is_empty() && !page.oversized(),
                "page {pos:?}: {page:?}"
            );
            elements.extend(page.elements);
            positions.push(pos);
        }
        assert!(it.err().is_none());
        it.close().await.expect("close");
        assert_eq!(list.size as usize, elements.len(), "sentinel size");
        assert_eq!(Some(&list.head), positions.first(), "sentinel head");
        assert_eq!(Some(&list.tail), positions.last(), "sentinel tail");
        elements
    }

    fn expect_int(reply: &RespValue) -> i64 {
        match reply {
            RespValue::Integer(n) => *n,
            other => panic!("expected integer, got {other:?}"),
        }
    }

    fn expect_bulk(reply: &RespValue) -> Option<Vec<u8>> {
        match reply {
            RespValue::BulkString(b) => b.as_ref().map(|b| b.to_vec()),
            other => panic!("expected bulk string, got {other:?}"),
        }
    }

    fn expect_bulk_array(reply: &RespValue) -> Vec<Vec<u8>> {
        match reply {
            RespValue::Array(Some(items)) => items
                .iter()
                .map(|r| match r {
                    RespValue::BulkString(Some(b)) => b.to_vec(),
                    other => panic!("expected bulk string element, got {other:?}"),
                })
                .collect(),
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn expect_error(reply: &RespValue) -> Bytes {
        match reply {
            RespValue::Error(e) => e.clone(),
            other => panic!("expected error, got {other:?}"),
        }
    }

    fn bs(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    fn vs(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    /// A small deterministic generator: `rnd(n)` is in `0..n`.
    fn rng(mut seed: u64) -> impl FnMut(u64) -> u64 {
        move |n| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % n
        }
    }

    // --- position keys ---

    #[test]
    fn integer_positions_sort_like_the_integers() {
        let mut ints: Vec<i64> = vec![i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1];
        for n in [0i64, 1, 127, 128, 255, 256, 65535, 65536, 1 << 40] {
            ints.extend([n, -n, n + 1, -n - 1, n - 1, 1 - n]);
        }
        ints.sort_unstable();
        ints.dedup();
        let keys: Vec<Vec<u8>> = ints.iter().map(|&n| position::from_int(n)).collect();
        for (n, key) in ints.iter().zip(&keys) {
            assert_eq!(position::split(key), Some((*n, &[][..])), "{n}");
        }
        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1], "{pair:?}");
        }
        assert_eq!(position::from_int(0), vec![0x80]);
        assert_eq!(position::from_int(1), vec![0x81, 1]);
        assert_eq!(position::from_int(-1), vec![0x7f, 0xfe]);
    }

    #[test]
    fn malformed_positions_are_rejected() {
        for bad in [
            &[][..],
            &[0x81],                            // truncated magnitude
            &[0x81, 0],                         // leading zero
            &[0x7f, 0xff],                      // negative zero
            &[0x80, 5, 0],                      // fraction ending in 0x00
            &[0x89, 1, 0, 0, 0, 0, 0, 0, 0, 0], // more than 8 bytes
            &[0x88, 0x80, 0, 0, 0, 0, 0, 0, 0], // above i64::MAX
        ] {
            assert_eq!(position::split(bad), None, "{bad:?}");
        }
        assert!(position::split(&[0x80, 5]).is_some());
    }

    #[test]
    fn before_after_and_between_keep_order() {
        let mut rnd = rng(42);
        let mut keys = vec![position::from_int(0)];
        for _ in 0..3000 {
            let i = rnd(keys.len() as u64 + 1) as usize;
            let key = if i == 0 {
                position::before(&keys[0]).unwrap()
            } else if i == keys.len() {
                position::after(&keys[i - 1]).unwrap()
            } else {
                position::between(&keys[i - 1], &keys[i]).unwrap()
            };
            assert!(position::split(&key).is_some(), "{key:?}");
            if i > 0 {
                assert!(keys[i - 1] < key, "{:?} < {key:?}", keys[i - 1]);
            }
            if i < keys.len() {
                assert!(key < keys[i], "{key:?} < {:?}", keys[i]);
            }
            keys.insert(i, key);
        }
        assert_eq!(position::between(&keys[1], &keys[0]), None);
        assert_eq!(position::between(&keys[0], &keys[0]), None);
    }

    /// Repeated splits at one spot lengthen keys by about one byte per 8.
    #[test]
    fn keys_grow_slowly_at_one_spot() {
        for toward_low in [true, false] {
            let (mut lo, mut hi) = (position::from_int(7), position::from_int(8));
            for _ in 0..800 {
                let mid = position::between(&lo, &hi).unwrap();
                assert!(lo < mid && mid < hi);
                if toward_low {
                    hi = mid;
                } else {
                    lo = mid;
                }
            }
            let longest = lo.len().max(hi.len());
            assert!(
                longest <= 2 + 800 / 8 + 2,
                "toward_low={toward_low}: {longest}"
            );
        }
        // Push-only growth stays on integers.
        let mut key = position::from_int(0);
        for _ in 0..100_000 {
            key = position::after(&key).unwrap();
        }
        assert_eq!(position::split(&key), Some((100_000, &[][..])));
        assert_eq!(position::before(&[0x80, 9]), Some(vec![0x80]));
    }

    // --- pages ---

    #[test]
    fn pages_round_trip_and_split_within_the_limits() {
        let elements = vs(&["", "a", &"x".repeat(200), "bc"]);
        let page = Page::with_elements(vec![0x80], elements.clone());
        let decoded = Page::decode(vec![0x80], &page.encode()).unwrap();
        assert_eq!(Vec::from(decoded.elements), elements);
        assert_eq!(decoded.bytes, page.bytes);
        assert_eq!(page.encode().len(), page.encoded_len());
        assert!(Page::decode(vec![0x80], &[0, 0]).is_err(), "an empty page");
        assert!(
            Page::decode(vec![0x80], &[0, 1, 5, b'a']).is_err(),
            "truncated"
        );
        assert!(
            Page::decode(vec![0x80], &[0, 1, 1, b'a', b'b']).is_err(),
            "trailing bytes"
        );

        let parts = split_elements(elements.clone());
        assert_eq!(parts.concat(), elements);
        for part in &parts {
            assert!(
                !Page::with_elements(vec![], part.clone()).oversized(),
                "{part:?}"
            );
        }
    }

    // --- model tests ---

    /// The values the model tests push: short ones, and some over the page
    /// target, which always get a page to themselves.
    fn value(n: u64) -> Vec<u8> {
        match n {
            4 => format!("long-{}", "x".repeat(40)).into_bytes(),
            5 => format!("huge-{}", "y".repeat(90)).into_bytes(),
            n => format!("v{n}").into_bytes(),
        }
    }

    /// Mixed head and tail operations must leave exactly what a model deque
    /// holds, in a layout that keeps every invariant.
    #[tokio::test]
    async fn end_ops_match_model() {
        use std::collections::VecDeque;
        let s = test_session();
        let mut model: VecDeque<Vec<u8>> = VecDeque::new();
        let mut rnd = rng(12345);
        for i in 0..500u32 {
            let v = value(rnd(6));
            match rnd(7) {
                0 => {
                    exec(&s, lpush(&s, b"m", &[Bytes::from(v.clone())])).await;
                    model.push_front(v);
                }
                1 => {
                    exec(&s, rpush(&s, b"m", &[Bytes::from(v.clone())])).await;
                    model.push_back(v);
                }
                2 => {
                    let r = exec(&s, lpop(&s, b"m")).await;
                    assert_eq!(expect_bulk(&r), model.pop_front(), "step {i}");
                }
                3 => {
                    let r = exec(&s, rpop(&s, b"m")).await;
                    assert_eq!(expect_bulk(&r), model.pop_back(), "step {i}");
                }
                4 => {
                    exec(&s, rpoplpush(&s, b"m", b"m")).await;
                    if let Some(x) = model.pop_back() {
                        model.push_front(x);
                    }
                }
                5 => {
                    let n = rnd(9) as usize + 1;
                    let values: Vec<Vec<u8>> = (0..n).map(|_| value(rnd(6))).collect();
                    let args: Vec<Bytes> = values.iter().cloned().map(Bytes::from).collect();
                    let at_tail = rnd(2) == 0;
                    let op = if at_tail {
                        rpush(&s, b"m", &args)
                    } else {
                        lpush(&s, b"m", &args)
                    };
                    let r = exec(&s, op).await;
                    for v in values {
                        if at_tail {
                            model.push_back(v);
                        } else {
                            model.push_front(v);
                        }
                    }
                    assert_eq!(expect_int(&r), model.len() as i64, "step {i}");
                }
                _ => {
                    exec(&s, lrem(&s, b"m", 1, &v)).await;
                    if let Some(pos) = model.iter().position(|x| *x == v) {
                        model.remove(pos);
                    }
                }
            }
            assert_eq!(stored(&s, b"m").await, Vec::from(model.clone()), "step {i}");
        }
    }

    /// Applies `LREM key count v` to the model, returning how many go.
    fn model_lrem(model: &mut Vec<Vec<u8>>, count: i64, v: &[u8]) -> i64 {
        let limit = if count == 0 {
            usize::MAX
        } else {
            count.unsigned_abs() as usize
        };
        let order: Vec<usize> = if count >= 0 {
            (0..model.len()).collect()
        } else {
            (0..model.len()).rev().collect()
        };
        let mut drop: Vec<usize> = order
            .into_iter()
            .filter(|&i| model[i] == v)
            .take(limit)
            .collect();
        drop.sort_unstable_by(|a, b| b.cmp(a));
        for &i in &drop {
            model.remove(i);
        }
        drop.len() as i64
    }

    /// Every list command against a plain `Vec`, with pages small enough
    /// that operations span, split and merge pages, checking the invariants
    /// after each step.
    #[tokio::test]
    async fn all_ops_match_model() {
        for seed in [987654321u64, 5, 77] {
            let s = test_session();
            let mut model: Vec<Vec<u8>> = Vec::new();
            let mut rnd = rng(seed);
            for i in 0..700u32 {
                let v = value(rnd(6));
                let len = model.len() as i64;
                let ctx = format!("seed {seed} step {i}");
                let norm = |x: i64| if x < 0 { x + len } else { x };
                match rnd(12) {
                    0..=2 => {
                        let n = rnd(4) as usize + 1;
                        let values: Vec<Vec<u8>> = (0..n).map(|_| value(rnd(6))).collect();
                        let args: Vec<Bytes> = values.iter().cloned().map(Bytes::from).collect();
                        exec(&s, rpush(&s, b"w", &args)).await;
                        model.extend(values);
                    }
                    3 => {
                        exec(&s, lpush(&s, b"w", &[Bytes::from(v.clone())])).await;
                        model.insert(0, v);
                    }
                    4 => {
                        let idx = rnd(len as u64 * 2 + 4) as i64 - len - 2;
                        let r = exec(&s, lindex(&s, b"w", idx)).await;
                        let j = norm(idx);
                        let want = (0..len).contains(&j).then(|| model[j as usize].clone());
                        assert_eq!(expect_bulk(&r), want, "{ctx}");
                    }
                    5 => {
                        let span = len as u64 * 2 + 6;
                        let (a, b) = (rnd(span) as i64 - len - 3, rnd(span) as i64 - len - 3);
                        let r = exec(&s, lrange(&s, b"w", a, b)).await;
                        let (a, b) = (norm(a).max(0), norm(b).min(len - 1));
                        let want: Vec<Vec<u8>> = if a > b || a >= len {
                            vec![]
                        } else {
                            model[a as usize..=b as usize].to_vec()
                        };
                        assert_eq!(expect_bulk_array(&r), want, "{ctx}");
                    }
                    6 => {
                        let idx = rnd(len as u64 * 2 + 4) as i64 - len - 2;
                        let r = exec(&s, lset(&s, b"w", idx, &v)).await;
                        let j = norm(idx);
                        if (0..len).contains(&j) {
                            model[j as usize] = v;
                            assert!(matches!(r, RespValue::SimpleString(_)), "{ctx}: {r:?}");
                        } else {
                            assert!(matches!(r, RespValue::Error(_)), "{ctx}: {r:?}");
                        }
                    }
                    7 => {
                        let count = rnd(7) as i64 - 3;
                        let r = exec(&s, lrem(&s, b"w", count, &v)).await;
                        assert_eq!(expect_int(&r), model_lrem(&mut model, count, &v), "{ctx}");
                    }
                    8 | 9 => {
                        let before = rnd(2) == 0;
                        let pivot = value(rnd(6));
                        let r = exec(&s, linsert(&s, b"w", before, &pivot, &v)).await;
                        match model.iter().position(|x| *x == pivot) {
                            Some(p) => {
                                model.insert(if before { p } else { p + 1 }, v);
                                assert_eq!(expect_int(&r), model.len() as i64, "{ctx}");
                            }
                            // An empty list is a missing key: 0, not -1.
                            None if model.is_empty() => assert_eq!(expect_int(&r), 0, "{ctx}"),
                            None => assert_eq!(expect_int(&r), -1, "{ctx}"),
                        }
                    }
                    10 => {
                        let r = exec(&s, lpos(&s, b"w", &v)).await;
                        let want = model.iter().position(|x| *x == v).map(|p| p as i64);
                        match (&r, want) {
                            (RespValue::Integer(n), Some(p)) => assert_eq!(*n, p, "{ctx}"),
                            (RespValue::BulkString(None), None) => {}
                            other => panic!("{ctx}: lpos mismatch {other:?}"),
                        }
                    }
                    _ => {
                        // Mostly trims that keep most of the list.
                        let (a, b) = if rnd(4) == 0 {
                            (rnd(10) as i64 - 4, rnd(10) as i64 - 4)
                        } else {
                            (rnd(3) as i64, -(rnd(3) as i64) - 1)
                        };
                        exec(&s, ltrim(&s, b"w", a, b)).await;
                        let (a, b) = (norm(a).max(0), norm(b).min(len - 1));
                        model = if a > b || a >= len {
                            vec![]
                        } else {
                            model[a as usize..=b as usize].to_vec()
                        };
                    }
                }
                assert_eq!(stored(&s, b"w").await, model, "{ctx}");
                let r = exec(&s, llen(&s, b"w")).await;
                assert_eq!(expect_int(&r), model.len() as i64, "{ctx}");
            }
        }
    }

    /// Removing most of a long list from the middle merges what is left
    /// into few pages instead of leaving one small page per survivor.
    #[tokio::test]
    async fn lrem_merges_the_pages_it_shrinks() {
        let s = test_session();
        let values: Vec<String> = (0..64).map(|i| format!("{}", i % 4)).collect();
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        exec(&s, rpush(&s, b"l", &bs(&values))).await;
        let ns = crate::testutil::namespace_of(&s, b"l").await;
        assert_eq!(crate::testutil::entries_under(&s, &ns).await, 16);
        for v in ["1", "2", "3"] {
            exec(&s, lrem(&s, b"l", 0, v.as_bytes())).await;
        }
        assert_eq!(stored(&s, b"l").await, vec![b"0".to_vec(); 16]);
        assert_eq!(
            crate::testutil::entries_under(&s, &ns).await,
            4,
            "16 one-byte elements fill 4 pages"
        );
    }

    /// Thousands of inserts at one spot exhaust the room between two keys;
    /// the pages up to the nearer end are then re-keyed, keeping every key
    /// short. Run with the spot near the head and near the tail.
    #[tokio::test]
    async fn repeated_inserts_at_one_spot_rekey_the_nearer_end() {
        for near_head in [true, false] {
            let s = test_session();
            let mut model: Vec<Vec<u8>> = Vec::new();
            let filler: Vec<String> = (0..40).map(|i| format!("f{i}")).collect();
            let filler: Vec<Vec<u8>> = filler.iter().map(|f| f.as_bytes().to_vec()).collect();
            // Near the head: insert after P at the head. Near the tail:
            // insert before P, which sits just before the tail page.
            if near_head {
                model.push(b"P".to_vec());
                model.extend(filler.iter().cloned());
            } else {
                model.extend(filler.iter().cloned());
                model.extend(vs(&["P", "z1", "z2", "z3"]));
            }
            let args: Vec<Bytes> = model.iter().cloned().map(Bytes::from).collect();
            exec(&s, rpush(&s, b"l", &args)).await;
            let p = model.iter().position(|v| v == b"P").unwrap();
            let mut longest = 0;
            for i in 0..1200 {
                let v = format!("i{i}").into_bytes();
                let r = exec(&s, linsert(&s, b"l", !near_head, b"P", &v)).await;
                let at = if near_head { p + 1 } else { model.len() - 4 };
                model.insert(at, v);
                assert_eq!(expect_int(&r), model.len() as i64);
                if i % 50 == 49 {
                    assert_eq!(stored(&s, b"l").await, model, "near_head={near_head} {i}");
                    let ns = crate::testutil::namespace_of(&s, b"l").await;
                    for (key, _) in crate::testutil::entries_snapshot(&s, &ns).await {
                        longest = longest.max(key.len() - ns.len() - 1);
                    }
                }
            }
            assert_eq!(stored(&s, b"l").await, model);
            assert!(longest > 8, "near_head={near_head}: no fractions were made");
        }
    }

    /// Element bytes of any length, including ones whose length takes a
    /// multi-byte varint, survive pushes and pops.
    #[tokio::test]
    async fn elements_of_any_size_round_trip() {
        let s = test_session();
        let values: Vec<Vec<u8>> = [0usize, 1, 127, 128, 300, 20_000]
            .iter()
            .map(|&n| (0..n).map(|i| (i % 251) as u8).collect())
            .collect();
        let args: Vec<Bytes> = values.iter().cloned().map(Bytes::from).collect();
        exec(&s, rpush(&s, b"l", &args)).await;
        assert_eq!(stored(&s, b"l").await, values);
        for v in values.iter().rev() {
            assert_eq!(
                expect_bulk(&exec(&s, rpop(&s, b"l")).await).as_ref(),
                Some(v)
            );
        }
    }

    // --- KV operations ---

    /// Pushes and pops read the sentinel and one end page; nothing reads
    /// one entry per element.
    #[tokio::test]
    async fn commands_read_pages_not_elements() {
        let s = test_session();
        let values: Vec<String> = (0..100).map(|i| format!("{i:02}")).collect();
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        exec(&s, rpush(&s, b"l", &bs(&values))).await;

        // The tail page is full: the push starts a new page and leaves it be.
        let (_, st) = counted(&s, rpush(&s, b"l", &bs(&["x"]))).await;
        assert_eq!(
            (st.keys_read, st.iterators, st.keys_written),
            (2, 0, 2),
            "RPUSH {st:?}"
        );
        // Popping empties that page: the new tail is one step of an iterator.
        let (r, st) = counted(&s, rpop(&s, b"l")).await;
        assert_eq!(expect_bulk(&r), Some(b"x".to_vec()));
        assert_eq!(
            (st.keys_read, st.iterators, st.keys_scanned, st.keys_deleted),
            (2, 1, 1, 1),
            "RPOP {st:?}"
        );
        exec(&s, rpush(&s, b"l", &bs(&["y"]))).await;
        let (_, st) = counted(&s, rpush(&s, b"l", &bs(&["z"]))).await;
        assert_eq!(
            (st.keys_read, st.iterators, st.keys_written),
            (2, 0, 2),
            "RPUSH {st:?}"
        );
        let (r, st) = counted(&s, lpop(&s, b"l")).await;
        assert_eq!(expect_bulk(&r), Some(b"00".to_vec()));
        assert_eq!(
            (st.keys_read, st.iterators, st.keys_written),
            (2, 0, 2),
            "LPOP {st:?}"
        );
        // Now 01..99, y, z in 26 pages.
        let pages = 26;

        let (_, st) = counted(&s, llen(&s, b"l")).await;
        assert_eq!((st.keys_read, st.iterators), (1, 0), "LLEN {st:?}");
        let (r, st) = counted(&s, lindex(&s, b"l", 50)).await;
        assert_eq!(expect_bulk(&r), Some(b"51".to_vec()));
        assert_eq!((st.keys_read, st.iterators), (1, 1), "LINDEX {st:?}");
        assert!(st.keys_scanned <= pages / 2 + 1, "LINDEX {st:?}");
        let (r, st) = counted(&s, lindex(&s, b"l", -2)).await;
        assert_eq!(expect_bulk(&r), Some(b"y".to_vec()));
        assert_eq!(
            (st.keys_read, st.keys_scanned),
            (1, 1),
            "LINDEX from the tail {st:?}"
        );
        let (r, st) = counted(&s, lrange(&s, b"l", -3, -1)).await;
        assert_eq!(expect_bulk_array(&r), vs(&["99", "y", "z"]));
        assert_eq!((st.keys_read, st.keys_scanned), (1, 2), "LRANGE {st:?}");
        let (r, st) = counted(&s, lrem(&s, b"l", 0, b"missing")).await;
        assert_eq!(expect_int(&r), 0);
        assert_eq!(
            (st.keys_read, st.keys_scanned, st.keys_written),
            (1, pages, 0),
            "LREM miss {st:?}"
        );
        let (r, st) = counted(&s, lrem(&s, b"l", -1, b"98")).await;
        assert_eq!(expect_int(&r), 1);
        assert_eq!(
            (st.keys_read, st.keys_scanned),
            (1, 2),
            "LREM from the tail {st:?}"
        );
    }

    // --- commands ---

    #[tokio::test]
    async fn lpush_rpush_persist_and_reload() {
        let s = test_session();
        let r = exec(&s, lpush(&s, b"mylist", &bs(&["b", "a"]))).await;
        assert_eq!(expect_int(&r), 2);
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b"]));
        let r = exec(&s, rpush(&s, b"mylist", &bs(&["c", "d"]))).await;
        assert_eq!(expect_int(&r), 4);
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b", "c", "d"]));
    }

    #[tokio::test]
    async fn lpop_rpop_remove_ends() {
        let s = test_session();
        exec(&s, lpush(&s, b"mylist", &bs(&["c", "b", "a"]))).await;
        let r = exec(&s, lpop(&s, b"mylist")).await;
        assert_eq!(expect_bulk(&r), Some(b"a".to_vec()));
        let r = exec(&s, rpop(&s, b"mylist")).await;
        assert_eq!(expect_bulk(&r), Some(b"c".to_vec()));
        assert_eq!(stored(&s, b"mylist").await, vs(&["b"]));
    }

    #[tokio::test]
    async fn lpop_missing_key_is_null() {
        let s = test_session();
        assert_eq!(expect_bulk(&exec(&s, lpop(&s, b"nonexistent")).await), None);
    }

    #[tokio::test]
    async fn llen_reports_size() {
        let s = test_session();
        assert_eq!(expect_int(&exec(&s, llen(&s, b"nonexistent")).await), 0);
        exec(&s, lpush(&s, b"mylist", &bs(&["a", "b"]))).await;
        assert_eq!(expect_int(&exec(&s, llen(&s, b"mylist")).await), 2);
    }

    #[tokio::test]
    async fn lrange_full_and_partial() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "c", "d", "e"]))).await;
        let r = exec(&s, lrange(&s, b"mylist", 0, -1)).await;
        assert_eq!(expect_bulk_array(&r), vs(&["a", "b", "c", "d", "e"]));
        let r = exec(&s, lrange(&s, b"mylist", 1, 3)).await;
        assert_eq!(expect_bulk_array(&r), vs(&["b", "c", "d"]));
        let r = exec(&s, lrange(&s, b"mylist", -2, -1)).await;
        assert_eq!(expect_bulk_array(&r), vs(&["d", "e"]));
    }

    #[tokio::test]
    async fn lrange_missing_key_is_empty() {
        let s = test_session();
        let r = exec(&s, lrange(&s, b"nonexistent", 0, -1)).await;
        assert!(expect_bulk_array(&r).is_empty());
    }

    #[tokio::test]
    async fn lindex_valid_negative_and_out_of_range() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "c"]))).await;
        assert_eq!(
            expect_bulk(&exec(&s, lindex(&s, b"mylist", 1)).await),
            Some(b"b".to_vec())
        );
        assert_eq!(
            expect_bulk(&exec(&s, lindex(&s, b"mylist", -1)).await),
            Some(b"c".to_vec())
        );
        assert_eq!(
            expect_bulk(&exec(&s, lindex(&s, b"mylist", 10)).await),
            None
        );
        assert_eq!(
            expect_bulk(&exec(&s, lindex(&s, b"mylist", -10)).await),
            None
        );
    }

    #[tokio::test]
    async fn lset_updates_and_errors_on_out_of_range() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "c"]))).await;
        let r = exec(&s, lset(&s, b"mylist", 1, b"x")).await;
        assert_eq!(r, RespValue::SimpleString(Bytes::from_static(b"OK")));
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "x", "c"]));
        let r = exec(&s, lset(&s, b"mylist", 10, b"x")).await;
        assert_eq!(
            expect_error(&r),
            Bytes::from_static(b"ERR index out of range")
        );
        let r = exec(&s, lset(&s, b"mylist", -4, b"x")).await;
        assert_eq!(
            expect_error(&r),
            Bytes::from_static(b"ERR index out of range")
        );
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "x", "c"]));
        let r = exec(&s, lset(&s, b"nokey", 0, b"x")).await;
        assert_eq!(expect_error(&r), Bytes::from_static(b"ERR no such key"));
    }

    #[tokio::test]
    async fn lrem_removes_all_matches() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "b", "c"]))).await;
        assert_eq!(expect_int(&exec(&s, lrem(&s, b"mylist", 0, b"b")).await), 2);
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "c"]));
    }

    #[tokio::test]
    async fn lrem_positive_and_negative_counts() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "b", "c", "b"]))).await;
        assert_eq!(expect_int(&exec(&s, lrem(&s, b"mylist", 1, b"b")).await), 1);
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b", "c", "b"]));
        assert_eq!(
            expect_int(&exec(&s, lrem(&s, b"mylist", -1, b"b")).await),
            1
        );
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b", "c"]));
    }

    #[tokio::test]
    async fn lrem_missing_key_is_zero() {
        let s = test_session();
        assert_eq!(expect_int(&exec(&s, lrem(&s, b"nokey", 0, b"x")).await), 0);
    }

    #[tokio::test]
    async fn ltrim_keeps_range() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b", "c", "d", "e"]))).await;
        let r = exec(&s, ltrim(&s, b"mylist", 1, 3)).await;
        assert_eq!(r, RespValue::SimpleString(Bytes::from_static(b"OK")));
        assert_eq!(stored(&s, b"mylist").await, vs(&["b", "c", "d"]));
    }

    #[tokio::test]
    async fn ltrim_out_of_range_deletes_list() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "b"]))).await;
        let ns = crate::testutil::namespace_of(&s, b"mylist").await;
        let r = exec(&s, ltrim(&s, b"mylist", 5, 10)).await;
        assert_eq!(r, RespValue::SimpleString(Bytes::from_static(b"OK")));
        assert_eq!(expect_int(&exec(&s, llen(&s, b"mylist")).await), 0);
        assert_eq!(crate::testutil::entries_under(&s, &ns).await, 0);
    }

    #[tokio::test]
    async fn linsert_before_after_and_missing_pivot() {
        let s = test_session();
        exec(&s, rpush(&s, b"mylist", &bs(&["a", "c"]))).await;
        assert_eq!(
            expect_int(&exec(&s, linsert(&s, b"mylist", true, b"c", b"b")).await),
            3
        );
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b", "c"]));
        assert_eq!(
            expect_int(&exec(&s, linsert(&s, b"mylist", false, b"c", b"d")).await),
            4
        );
        assert_eq!(stored(&s, b"mylist").await, vs(&["a", "b", "c", "d"]));
        assert_eq!(
            expect_int(&exec(&s, linsert(&s, b"mylist", true, b"zzz", b"x")).await),
            -1
        );
        assert_eq!(
            expect_int(&exec(&s, linsert(&s, b"nokey", true, b"a", b"x")).await),
            0
        );
    }

    #[tokio::test]
    async fn lpushx_rpushx_noop_on_missing_key() {
        let s = test_session();
        assert_eq!(expect_int(&exec(&s, lpushx(&s, b"mylist", b"a")).await), 0);
        exec(&s, lpush(&s, b"mylist", &bs(&["a"]))).await;
        assert_eq!(expect_int(&exec(&s, lpushx(&s, b"mylist", b"x")).await), 2);
        assert_eq!(expect_int(&exec(&s, rpushx(&s, b"other", b"a")).await), 0);
        assert_eq!(expect_int(&exec(&s, rpushx(&s, b"mylist", b"y")).await), 3);
        assert_eq!(
            crate::testutil::stored_type_byte(&s, &s.public_key(b"other")).await,
            None
        );
    }

    #[tokio::test]
    async fn wrong_type_on_string_key() {
        let s = test_session();
        exec(&s, crate::strings::set(&s, b"strkey", b"hi", None)).await;
        let wrong = Bytes::from_static(
            b"WRONGTYPE Operation against a key holding the wrong kind of value",
        );
        for op in [
            lpush(&s, b"strkey", &bs(&["a"])),
            llen(&s, b"strkey"),
            lpushx(&s, b"strkey", b"a"),
            lrange(&s, b"strkey", 0, -1),
            lpos(&s, b"strkey", b"a"),
            rpoplpush(&s, b"strkey", b"other"),
        ] {
            assert_eq!(expect_error(&exec(&s, op).await), wrong);
        }
    }

    /// An RPOPLPUSH whose destination is of the wrong type, or can't be read,
    /// fails before it pops. `exec` commits a failed op, as EXEC does, so a
    /// pop before the check would lose the element. Issue #236.
    #[tokio::test]
    async fn rpoplpush_checks_the_destination_before_it_pops() {
        let s = test_session();
        exec(&s, crate::strings::set(&s, b"str", b"x", None)).await;
        {
            // A list in an earlier layout, which `List::load` refuses.
            let store = s.store();
            let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
            tx.set(Entry::new(s.public_key(b"old"), vec![7; 36]).metadata(TYPE_LIST))
                .unwrap();
            tx.commit().await.expect("commit");
        }
        exec(&s, rpush(&s, b"src", &bs(&["a", "b"]))).await;
        let before = crate::testutil::entries_snapshot(&s, b"").await;
        let r = exec(&s, rpoplpush(&s, b"src", b"str")).await;
        assert!(expect_error(&r).starts_with(b"WRONGTYPE"), "{r:?}");
        let r = exec(&s, rpoplpush(&s, b"src", b"old")).await;
        assert!(expect_error(&r).starts_with(b"ERR internal error"), "{r:?}");
        assert_eq!(crate::testutil::entries_snapshot(&s, b"").await, before);
        assert_eq!(stored(&s, b"src").await, vs(&["a", "b"]));
    }

    // --- layout ---

    /// A new list's sentinel and page have exactly the layout of RFC 0005.
    #[tokio::test]
    async fn sentinel_and_page_layout() {
        let s = test_session();
        exec(&s, rpush(&s, b"l", &bs(&["ab", "", "c"]))).await;

        let store = s.store();
        let tx = store.begin(false, TxIsolation::Snapshot).await.expect("tx");
        let item = tx.get(&s.public_key(b"l")).await.expect("sentinel");
        assert_eq!(item.metadata(), TYPE_LIST | namespace::NAMESPACE_FLAG);
        let ns = prefix_of(&item, &s.private_key(b"l")).expect("trailer");
        assert!(ns.is_explicit() && ns.starts_with(b"+0:"));
        let payload = namespace::payload(&item).expect("payload");
        // size 3, a one-byte head key 0x80, the same tail key.
        assert_eq!(payload, &[0, 0, 0, 0, 0, 0, 0, 3, 1, 0x80, 0x80][..]);
        let page = tx.get(&page_key(&ns, &[0x80])).await.expect("page");
        assert_eq!(page.metadata(), TYPE_LIST);
        assert_eq!(page.value(), &[0, 3, 2, b'a', b'b', 0, 1, b'c'][..]);
        assert_eq!(crate::testutil::entries_under(&s, &ns).await, 1);
        assert_eq!(
            crate::testutil::entries_under(&s, &s.private_key(b"l")).await,
            0,
            "nothing under the name-derived prefix"
        );
    }

    /// A list in an earlier layout (elements addressed by its name) is
    /// refused, and left as it is.
    #[tokio::test]
    async fn lists_in_an_unsupported_layout_are_refused_and_untouched() {
        let s = test_session();
        let public = s.public_key(b"old");
        let mut node = s.private_key(b"old");
        node.extend_from_slice(b":0123456789abcdef");
        {
            let store = s.store();
            let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
            tx.set(Entry::new(public.clone(), vec![7; 36]).metadata(TYPE_LIST))
                .unwrap();
            tx.set(Entry::new(node.clone(), b"v".to_vec()).metadata(TYPE_LIST))
                .unwrap();
            tx.commit().await.expect("commit");
        }
        let snapshot = || async {
            (
                crate::testutil::entries_snapshot(&s, &public).await,
                crate::testutil::entries_snapshot(&s, &node).await,
            )
        };
        let before = snapshot().await;
        for op in [
            lpush(&s, b"old", &bs(&["a"])),
            rpush(&s, b"old", &bs(&["a"])),
            rpop(&s, b"old"),
            llen(&s, b"old"),
            lrange(&s, b"old", 0, -1),
            lrem(&s, b"old", 0, b"v"),
            ltrim(&s, b"old", 1, 0),
            rpoplpush(&s, b"old", b"new"),
        ] {
            let r = exec(&s, op).await;
            assert!(expect_error(&r).starts_with(b"ERR internal error"), "{r:?}");
        }
        assert_eq!(snapshot().await, before);
    }

    /// A list whose head or tail page is missing is reported as corrupt by
    /// every command that reads from that end or scans to it, and nothing is
    /// written. Issue #156.
    #[tokio::test]
    async fn a_missing_end_page_is_reported_and_nothing_is_written() {
        for missing_head in [true, false] {
            let s = test_session();
            let els: Vec<String> = (0..12).map(|i| format!("e{i}")).collect();
            let els: Vec<&str> = els.iter().map(String::as_str).collect();
            exec(&s, rpush(&s, b"l", &bs(&els))).await;
            let ns = crate::testutil::namespace_of(&s, b"l").await;
            let pages = crate::testutil::entries_snapshot(&s, &ns).await;
            assert_eq!(pages.len(), 3, "e0..e3, e4..e7, e8..e11");
            let victim = if missing_head { &pages[0] } else { &pages[2] };
            {
                let store = s.store();
                let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
                tx.delete(&victim.0).unwrap();
                tx.commit().await.expect("commit");
            }
            let before = crate::testutil::entries_snapshot(&s, b"").await;
            let ops = if missing_head {
                vec![
                    lpush(&s, b"l", &bs(&["x"])),
                    lpushx(&s, b"l", b"x"),
                    lpop(&s, b"l"),
                    lrange(&s, b"l", 0, -1),
                    lindex(&s, b"l", 0),
                    lindex(&s, b"l", 5),
                    lpos(&s, b"l", b"e11"),
                    lrem(&s, b"l", 0, b"e11"),
                    lset(&s, b"l", 5, b"x"),
                    ltrim(&s, b"l", 1, -2),
                    linsert(&s, b"l", true, b"e11", b"x"),
                ]
            } else {
                vec![
                    rpush(&s, b"l", &bs(&["x"])),
                    rpushx(&s, b"l", b"x"),
                    rpop(&s, b"l"),
                    rpoplpush(&s, b"l", b"dst"),
                    lrange(&s, b"l", 0, -1),
                    lindex(&s, b"l", -1),
                    lindex(&s, b"l", 6),
                    lpos(&s, b"l", b"missing"),
                    lrem(&s, b"l", 0, b"missing"),
                    lrem(&s, b"l", -1, b"e0"),
                    lset(&s, b"l", -1, b"x"),
                    ltrim(&s, b"l", 0, 5),
                    linsert(&s, b"l", true, b"missing", b"x"),
                ]
            };
            for op in ops {
                let r = exec(&s, op).await;
                assert_eq!(
                    expect_error(&r),
                    &b"ERR internal error: corrupt list"[..],
                    "missing head: {missing_head}"
                );
            }
            assert_eq!(
                crate::testutil::entries_snapshot(&s, b"").await,
                before,
                "missing head: {missing_head}"
            );
        }
    }

    // --- namespaces (RFC 0001) ---

    /// Every command that can create a list gives it a namespace of its own.
    #[tokio::test]
    async fn every_command_that_creates_a_list_gives_it_a_namespace() {
        let s = test_session();
        exec(&s, rpush(&s, b"src", &bs(&["1", "2"]))).await;
        exec(&s, lpush(&s, b"by_lpush", &bs(&["a"]))).await;
        exec(&s, rpush(&s, b"by_rpush", &bs(&["a", "b"]))).await;
        exec(&s, rpoplpush(&s, b"src", b"by_rpoplpush")).await;
        let mut seen = std::collections::HashSet::new();
        for key in ["src", "by_lpush", "by_rpush", "by_rpoplpush"] {
            let ns = crate::testutil::namespace_of(&s, key.as_bytes()).await;
            assert!(crate::testutil::entries_under(&s, &ns).await > 0, "{key}");
            assert_eq!(
                crate::testutil::entries_under(&s, &s.private_key(key.as_bytes())).await,
                0,
                "{key}: nothing under the name"
            );
            assert!(seen.insert(ns), "{key}: namespaces must be unique");
        }
    }

    #[tokio::test]
    async fn emptying_and_recreating_a_list_uses_a_new_namespace() {
        let s = test_session();
        exec(&s, rpush(&s, b"l", &bs(&["a"]))).await;
        let first = crate::testutil::namespace_of(&s, b"l").await;
        exec(&s, lpop(&s, b"l")).await;
        exec(&s, rpush(&s, b"l", &bs(&["b"]))).await;
        assert_ne!(crate::testutil::namespace_of(&s, b"l").await, first);
        assert_eq!(
            crate::testutil::entries_under(&s, &first).await,
            0,
            "the emptied list left nothing behind"
        );
    }

    /// Every way of emptying a list deletes its sentinel and every page.
    #[tokio::test]
    async fn a_list_emptied_by_any_command_leaves_nothing_behind() {
        let many: Vec<String> = (0..20).map(|i| format!("e{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        type Ops = fn(&Session) -> Vec<QueuedOp>;
        let empty_it: [(&str, Ops); 4] = [
            ("LPOP", |s| (0..20).map(|_| lpop(s, b"l")).collect()),
            ("RPOP", |s| (0..20).map(|_| rpop(s, b"l")).collect()),
            ("LTRIM", |s| vec![ltrim(s, b"l", 30, 40)]),
            ("RPOPLPUSH", |s| {
                (0..20).map(|_| rpoplpush(s, b"l", b"dst")).collect()
            }),
        ];
        for (name, ops) in empty_it {
            let s = test_session();
            exec(&s, rpush(&s, b"l", &bs(&many))).await;
            let ns = crate::testutil::namespace_of(&s, b"l").await;
            for op in ops(&s) {
                exec(&s, op).await;
            }
            assert_eq!(crate::testutil::entries_under(&s, &ns).await, 0, "{name}");
            assert_eq!(
                crate::testutil::stored_type_byte(&s, &s.public_key(b"l")).await,
                None,
                "{name}"
            );
        }
        let s = test_session();
        exec(&s, rpush(&s, b"l", &bs(&["a", "b", "a", "a", "b", "a"]))).await;
        let ns = crate::testutil::namespace_of(&s, b"l").await;
        exec(&s, lrem(&s, b"l", 0, b"a")).await;
        exec(&s, lrem(&s, b"l", -5, b"b")).await;
        assert_eq!(crate::testutil::entries_under(&s, &ns).await, 0, "LREM");
    }

    #[tokio::test]
    async fn a_namespaced_list_keeps_its_ttl() {
        let s = test_session();
        exec(&s, rpush(&s, b"l", &bs(&["a"]))).await;
        exec(&s, crate::keys::expire(&s, b"l", 100)).await;
        exec(&s, rpush(&s, b"l", &bs(&["b"]))).await;
        exec(&s, lpop(&s, b"l")).await;
        let ttl = exec(&s, crate::keys::ttl(&s, b"l")).await;
        assert!(
            matches!(ttl, RespValue::Integer(n) if (90..=100).contains(&n)),
            "ttl was {ttl:?}"
        );
    }
}
