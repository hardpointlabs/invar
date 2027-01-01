//! Secondary indexes: the catalog, the entries every write maintains, the
//! offline build (RFC "A document storage crate", phase 2), and reads
//! within bounds ([`bounds`], [`scan`]; query planning RFC).
//!
//! ```text
//! I ++ 01 ++ <idx>                          -> definition (see [`definition`])
//! I ++ 02 ++ <idx> ++ <key> ++ <doc id>     -> 00
//! unique: I ++ 03 ++ <idx> ++ <claim>       -> 01 ++ <doc id>
//! ```
//!
//! The entries (`02`) are what reads scan: `<key>` is a key of the document
//! for the index (see [`extract`] and [`encoding`]). A unique index also has
//! claims (`03`), what it refuses duplicates of. They are apart because the
//! two differ: a document matches `null` and sorts with it where it may not
//! clash with another that does. The first byte of a value says how to read
//! the rest: `00` nothing follows, `01` the owning document's id follows.
//!
//! An index of another [`encoding::FORMAT`] is neither maintained nor read
//! ([`IndexError::OutdatedFormat`]): writes to the collection fail until it
//! is created again, which rebuilds it, or dropped.
//!
//! # Maintenance
//!
//! Every document write (insert, put, delete) runs [`plan`] inside the
//! host's transaction, for every `Ready` index: with `old` and `new` the
//! document before and after, it adds the entries of keys in `new` but not
//! `old`, and removes those in `old` but not `new`. A unique index does the
//! same with claims:
//!
//! * it **adds** claim `k` by reading it: absent, it is written; owned by
//!   this document, it is left; owned by another document `O` that is live
//!   and still makes `k`, the write fails with
//!   [`IndexError::DuplicateKey`]; otherwise it is stale and is taken over;
//! * it **removes** `k` only if this document owns it.
//!
//! All checks, across all indexes, run before anything is written, so a
//! failed write leaves nothing in the transaction. Two transactions that
//! would both leave a document owning `k` both write `k`, so `kv` lets only
//! one commit.
//!
//! One claim can also clash with a different one (`null` with an existing
//! partly missing, see [`extract`]), which is checked by reading that one.
//! If a concurrent transaction writes it, both may commit: the outcome is
//! that of the `null` coming first, which is allowed.
//!
//! Entries and claims may be stale (point at a document that no longer has the key) but
//! are never missing for a live document.

pub mod bounds;
pub mod definition;
pub mod encoding;
mod extract;
pub mod scan;

use kv::kv::{Entry, Error as KvError, KeyValueStore, Tx, TxIsolation};

pub use bounds::{
    keys_in_bounds, Endpoint, FieldBounds, IndexBounds, Interval, KeyRanges, TypeClass,
};
pub use definition::{
    CreateIndex, Direction, IndexDefinition, IndexField, IndexId, IndexOptions, IndexSpec,
    IndexState,
};
pub use scan::{EntryPosition, IndexHit, IndexScan, IndexScanSpec, ScanCounters, ScanDirection};

use crate::collection::{Collection, ScanSpec};
use crate::error::{Error, IndexError};
use crate::gate::CatalogWriteGuard;
use crate::keyspace::Keyspace;
use crate::model::{Document, DocumentId};
use crate::path::Segment;
use crate::record;
use extract::{extract, Extracted};

/// Entry value format: nothing follows.
const ENTRY_EMPTY: u8 = 0x00;
/// Claim value format: the owning document's id follows.
const ENTRY_OWNER: u8 = 0x01;

/// Documents per backfill transaction.
pub const BUILD_BATCH_DOCS: usize = 500;

/// A change to make to the transaction, once every check has passed.
enum Write {
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// Every index definition in the catalog, in id order.
pub(crate) async fn load(keyspace: &Keyspace, tx: &dyn Tx) -> Result<Vec<IndexDefinition>, Error> {
    let prefix = keyspace.index_definitions_prefix();
    let mut iter = tx.new_prefix_iterator(&prefix).await?;
    let mut defs = vec![];
    let mut failed = None;
    while iter.next().await {
        let item = iter.item().expect("iterator has an item after next()");
        let id = item.key()[prefix.len()..]
            .try_into()
            .map(u32::from_be_bytes)
            .map_err(|_| Error::Corrupt {
                reason: "index definition key".into(),
            });
        match id.and_then(|id| IndexDefinition::decode(id, item.value())) {
            Ok(def) => defs.push(def),
            Err(e) => {
                failed = Some(e);
                break;
            }
        }
    }
    let iter_failed = iter.err().cloned();
    iter.close().await?;
    if let Some(e) = iter_failed {
        return Err(e.into());
    }
    match failed {
        Some(e) => Err(e),
        None => Ok(defs),
    }
}

/// Maintains the collection's `Ready` indexes for a write of document `id`
/// from `old` to `new` (`None`: absent). Writes nothing if any check fails.
pub(crate) async fn maintain(
    collection: &Collection,
    tx: &dyn Tx,
    id: &DocumentId,
    old: Option<&Document>,
    new: Option<&Document>,
) -> Result<(), Error> {
    let defs: Vec<IndexDefinition> = load(collection.keyspace(), tx)
        .await?
        .into_iter()
        .filter(|d| d.state == IndexState::Ready)
        .collect();
    for def in &defs {
        check_format(def)?;
    }
    if defs.is_empty() {
        return Ok(());
    }
    let writes = plan(collection, tx, &defs, id, old, new).await?;
    apply(tx, writes)
}

/// Fails for an index whose entries this version doesn't keep up or read.
fn check_format(def: &IndexDefinition) -> Result<(), IndexError> {
    if def.format == encoding::FORMAT {
        return Ok(());
    }
    Err(IndexError::OutdatedFormat {
        index: def.id,
        name: def.name.clone(),
    })
}

fn apply(tx: &dyn Tx, writes: Vec<Write>) -> Result<(), Error> {
    for write in writes {
        match write {
            Write::Set(key, value) => tx.set(Entry::new(key, value))?,
            Write::Delete(key) => tx.delete(&key)?,
        }
    }
    Ok(())
}

/// The entry key for document `id`'s key `key` in index `def`.
fn entry_key(keyspace: &Keyspace, def: &IndexDefinition, key: &[u8], id: &DocumentId) -> Vec<u8> {
    let mut out = keyspace.index_entries_prefix(def.id);
    out.extend_from_slice(key);
    out.extend_from_slice(id.as_bytes());
    out
}

fn owner_value(id: &DocumentId) -> Vec<u8> {
    let mut value = Vec::with_capacity(1 + id.as_bytes().len());
    value.push(ENTRY_OWNER);
    value.extend_from_slice(id.as_bytes());
    value
}

/// The document a claim names as its owner.
fn owner_of(value: &[u8]) -> Result<DocumentId, Error> {
    match value.split_first() {
        Some((&ENTRY_OWNER, id)) => Ok(DocumentId::from(id)),
        _ => Err(Error::Corrupt {
            reason: "unique index claim without an owner".into(),
        }),
    }
}

async fn get(tx: &dyn Tx, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    match tx.get(key).await {
        Ok(item) => Ok(Some(item.value().to_vec())),
        Err(KvError::KeyNotFound) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Who holds `claim` in the unique index `def`, as document `id` sees it.
async fn claimed(
    collection: &Collection,
    tx: &dyn Tx,
    def: &IndexDefinition,
    claim: &[u8],
    id: &DocumentId,
) -> Result<Claimed, Error> {
    let key = claim_key(collection.keyspace(), def, claim);
    let Some(value) = get(tx, &key).await? else {
        return Ok(Claimed::Free);
    };
    let owner = owner_of(&value)?;
    if &owner == id {
        return Ok(Claimed::Own);
    }
    Ok(match collection.get(tx, &owner).await? {
        Some(stored) if extract(def, &stored.doc)?.claims.contains_key(claim) => Claimed::By(owner),
        _ => Claimed::Free,
    })
}

enum Claimed {
    /// By no live document (a stale claim can be taken over).
    Free,
    Own,
    By(DocumentId),
}

fn claim_key(keyspace: &Keyspace, def: &IndexDefinition, claim: &[u8]) -> Vec<u8> {
    let mut out = keyspace.index_claims_prefix(def.id);
    out.extend_from_slice(claim);
    out
}

/// Works out the index changes for a write of `id` from `old` to `new`, and
/// runs every check. Nothing is written.
async fn plan(
    collection: &Collection,
    tx: &dyn Tx,
    defs: &[IndexDefinition],
    id: &DocumentId,
    old: Option<&Document>,
    new: Option<&Document>,
) -> Result<Vec<Write>, Error> {
    let keyspace = collection.keyspace();
    let mut writes = vec![];
    for def in defs {
        let old = match old {
            Some(doc) => extract(def, doc)?,
            None => Extracted::default(),
        };
        let new = match new {
            Some(doc) => extract(def, doc)?,
            None => Extracted::default(),
        };
        let multikey = &new.multikey;

        if multikey
            .iter()
            .zip(&def.multikey)
            .any(|(new, had)| *new && !*had)
        {
            // Read the definition as this transaction has it, so as not to
            // undo a flag set earlier in it.
            let def_key = keyspace.index_definition_key(def.id);
            let mut current = match get(tx, &def_key).await? {
                Some(value) => IndexDefinition::decode(def.id, &value)?,
                None => def.clone(),
            };
            let before = current.multikey.clone();
            for (flag, new) in current.multikey.iter_mut().zip(multikey) {
                *flag |= *new;
            }
            if current.multikey != before {
                writes.push(Write::Set(def_key, current.encode()?));
            }
        }

        for key in new.keys.keys().filter(|k| !old.keys.contains_key(*k)) {
            let entry = entry_key(keyspace, def, key, id);
            writes.push(Write::Set(entry, vec![ENTRY_EMPTY]));
        }
        for key in old.keys.keys().filter(|k| !new.keys.contains_key(*k)) {
            writes.push(Write::Delete(entry_key(keyspace, def, key, id)));
        }

        for (claim, values) in &new.claims {
            if old.claims.contains_key(claim) {
                continue;
            }
            let duplicate = |existing| IndexError::DuplicateKey {
                index: def.id,
                name: def.name.clone(),
                values: def
                    .fields
                    .iter()
                    .map(|f| f.path.clone())
                    .zip(values.iter().cloned())
                    .collect(),
                existing,
            };
            match claimed(collection, tx, def, claim, id).await? {
                Claimed::By(other) => return Err(duplicate(other).into()),
                Claimed::Own => {}
                Claimed::Free => {
                    writes.push(Write::Set(claim_key(keyspace, def, claim), owner_value(id)))
                }
            }
            if let Some(with) = new.also_clashes.get(claim) {
                if let Claimed::By(other) = claimed(collection, tx, def, with, id).await? {
                    return Err(duplicate(other).into());
                }
            }
        }
        for claim in old.claims.keys().filter(|c| !new.claims.contains_key(*c)) {
            // Only this document's own: another may have taken it over.
            let key = claim_key(keyspace, def, claim);
            if let Some(value) = get(tx, &key).await? {
                if &owner_of(&value)? == id {
                    writes.push(Write::Delete(key));
                }
            }
        }
    }
    Ok(writes)
}

/// Creates an index and builds it over the collection's documents, offline:
/// the caller holds the collection's gate for writing, so no document write
/// runs meanwhile. Each step is its own transaction: register the
/// definition as `Building`, backfill in batches of [`BUILD_BATCH_DOCS`],
/// then flip it to `Ready`.
///
/// First removes any index a dead build or drop left behind (anything not
/// `Ready`). Then compares the spec with the `Ready` indexes by name and by
/// key: an identical one is [`CreateIndex::AlreadyExists`], a partial match
/// [`CreateIndex::Clash`], and neither writes anything. An identical one of
/// another [`encoding::FORMAT`] is removed, and built again.
///
/// If the build fails (a [`IndexError::DuplicateKey`] between two existing
/// documents, say), the index is removed and the error returned.
pub(crate) async fn create(
    collection: &Collection,
    store: &dyn KeyValueStore,
    gate: &CatalogWriteGuard,
    spec: IndexSpec,
) -> Result<CreateIndex, Error> {
    assert!(
        gate.covers(collection.keyspace()),
        "create_index needs the collection's own gate"
    );
    validate(&spec)?;
    let keyspace = collection.keyspace();

    let tx = store.begin(false, TxIsolation::Snapshot).await?;
    let defs = load(keyspace, &*tx).await;
    tx.discard();
    let mut ready = vec![];
    for def in defs? {
        if def.state == IndexState::Ready {
            ready.push(def);
        } else {
            remove(store, keyspace, def.id).await?;
        }
    }

    let by_name = ready.iter().find(|d| d.name == spec.name).cloned();
    let by_key = ready.iter().find(|d| d.fields == spec.fields).cloned();
    match (&by_name, &by_key) {
        (None, None) => {}
        (Some(n), Some(k))
            if n.id == k.id && n.kind == definition::ORDERED && n.options == spec.options =>
        {
            if n.format == encoding::FORMAT {
                return Ok(CreateIndex::AlreadyExists(n.id));
            }
            remove(store, keyspace, n.id).await?;
        }
        _ => {
            return Ok(CreateIndex::Clash {
                by_name: by_name.map(Box::new),
                by_key: by_key.map(Box::new),
            })
        }
    }

    let tx = store.begin(true, TxIsolation::Snapshot).await?;
    let def = match register(collection, &*tx, spec).await {
        Ok(def) => def,
        Err(e) => {
            tx.discard();
            return Err(e);
        }
    };
    tx.commit().await?;

    let built = async {
        backfill(collection, store, &def).await?;
        set_state(store, keyspace, def.id, IndexState::Ready).await
    }
    .await;
    match built {
        Ok(()) => Ok(CreateIndex::Created(def.id)),
        Err(e) => {
            // If this fails too, the `Building` definition is removed by the
            // next create_index.
            let _ = remove(store, keyspace, def.id).await;
            Err(e)
        }
    }
}

fn validate(spec: &IndexSpec) -> Result<(), Error> {
    let invalid = |m: &str| Err(IndexError::InvalidSpec(m.to_string()).into());
    if spec.name.is_empty() {
        return invalid("an index needs a name");
    }
    if spec.fields.is_empty() {
        return invalid("an index needs at least one field");
    }
    for (i, field) in spec.fields.iter().enumerate() {
        let path = field.path.segments();
        if path.is_empty() || path.iter().any(|Segment::Field(name)| name.is_empty()) {
            return invalid("index field paths must be non-empty field names");
        }
        if spec.fields[..i].iter().any(|f| f.path == field.path) {
            return invalid("an index can't name the same field twice");
        }
    }
    Ok(())
}

/// Allocates an id and writes the definition, `Building`.
async fn register(
    collection: &Collection,
    tx: &dyn Tx,
    spec: IndexSpec,
) -> Result<IndexDefinition, Error> {
    let keyspace = collection.keyspace();
    collection.create(tx).await?;
    let record_key = keyspace.collection_key();
    let record = get(tx, &record_key).await?.ok_or_else(|| Error::Corrupt {
        reason: "collection record missing after create".into(),
    })?;
    let id = record::decode_next_index_id(&record)?;
    let next = id.checked_add(1).ok_or_else(|| Error::Corrupt {
        reason: "index ids exhausted".into(),
    })?;
    tx.set(Entry::new(
        record_key,
        record::encode_collection_record_with(next)?,
    ))?;
    let def = IndexDefinition {
        id,
        name: spec.name,
        kind: definition::ORDERED.to_string(),
        multikey: vec![false; spec.fields.len()],
        fields: spec.fields,
        options: spec.options,
        state: IndexState::Building,
        format: encoding::FORMAT,
    };
    tx.set(Entry::new(keyspace.index_definition_key(id), def.encode()?))?;
    Ok(def)
}

/// Adds every document's entries to `def`, a batch per transaction.
async fn backfill(
    collection: &Collection,
    store: &dyn KeyValueStore,
    def: &IndexDefinition,
) -> Result<(), Error> {
    let mut start_after = None;
    loop {
        let tx = store.begin(true, TxIsolation::Snapshot).await?;
        let batch = backfill_batch(collection, &*tx, def, start_after.clone()).await;
        match batch {
            Ok(last) => {
                tx.commit().await?;
                match last {
                    Some(last) => start_after = Some(last),
                    None => return Ok(()),
                }
            }
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        }
    }
}

/// Indexes up to [`BUILD_BATCH_DOCS`] documents after `start_after`.
/// Returns the last one's id if there may be more.
async fn backfill_batch(
    collection: &Collection,
    tx: &dyn Tx,
    def: &IndexDefinition,
    start_after: Option<DocumentId>,
) -> Result<Option<DocumentId>, Error> {
    let mut scan = collection.scan(tx, ScanSpec { start_after }).await?;
    let indexed = async {
        let mut n = 0;
        while let Some(stored) = scan.next().await? {
            let writes = plan(
                collection,
                tx,
                std::slice::from_ref(def),
                &stored.id,
                None,
                Some(&stored.doc),
            )
            .await?;
            apply(tx, writes)?;
            n += 1;
            if n == BUILD_BATCH_DOCS {
                return Ok(Some(stored.id));
            }
        }
        Ok(None)
    }
    .await;
    scan.close().await?;
    indexed
}

async fn set_state(
    store: &dyn KeyValueStore,
    keyspace: &Keyspace,
    id: IndexId,
    state: IndexState,
) -> Result<(), Error> {
    let tx = store.begin(true, TxIsolation::Snapshot).await?;
    let key = keyspace.index_definition_key(id);
    let updated = async {
        let Some(value) = get(&*tx, &key).await? else {
            return Err(Error::Corrupt {
                reason: format!("index definition {id} went missing"),
            });
        };
        let mut def = IndexDefinition::decode(id, &value)?;
        def.state = state;
        tx.set(Entry::new(key.clone(), def.encode()?))?;
        Ok::<_, Error>(())
    }
    .await;
    if let Err(e) = updated {
        tx.discard();
        return Err(e);
    }
    tx.commit().await?;
    Ok(())
}

/// Removes an index: marks it `Dropping`, then deletes its entries and
/// definition.
async fn remove(store: &dyn KeyValueStore, keyspace: &Keyspace, id: IndexId) -> Result<(), Error> {
    set_state(store, keyspace, id, IndexState::Dropping).await?;
    let tx = store.begin(true, TxIsolation::Snapshot).await?;
    match delete(&*tx, keyspace, id).await {
        Ok(_) => {
            tx.commit().await?;
            Ok(())
        }
        Err(e) => {
            tx.discard();
            Err(e)
        }
    }
}

/// Deletes an index's entries, claims and definition in `tx`. Returns whether it
/// had a definition.
pub(crate) async fn delete(tx: &dyn Tx, keyspace: &Keyspace, id: IndexId) -> Result<bool, Error> {
    let mut keys = vec![];
    for prefix in [
        keyspace.index_entries_prefix(id),
        keyspace.index_claims_prefix(id),
    ] {
        let mut iter = tx.new_prefix_iterator(&prefix).await?;
        while iter.next().await {
            keys.push(iter.item().expect("item after next()").key().to_vec());
        }
        let failed = iter.err().cloned();
        iter.close().await?;
        if let Some(e) = failed {
            return Err(e.into());
        }
    }
    for key in &keys {
        tx.delete(key)?;
    }
    let definition = keyspace.index_definition_key(id);
    let existed = get(tx, &definition).await?.is_some();
    tx.delete(&definition)?;
    Ok(existed)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::gate::CatalogGates;
    use crate::path::DocumentPath;
    use bson::{doc, Bson};

    pub(crate) async fn stores() -> Vec<(
        &'static str,
        Box<dyn KeyValueStore>,
        Option<tempfile::TempDir>,
    )> {
        let dir = tempfile::tempdir().unwrap();
        let fjall = kv::fjall::FjallDb::open(dir.path()).unwrap();
        vec![
            (
                "slate",
                Box::new(kv::slate::SlateDb::in_memory().await.unwrap()),
                None,
            ),
            ("fjall", Box::new(fjall), Some(dir)),
        ]
    }

    pub(crate) fn collection() -> Collection {
        Collection::open(
            Keyspace {
                records: b"r:".to_vec(),
                internal: b"i:".to_vec(),
                record_meta: 9,
            },
            std::sync::Arc::new(crate::insertion::NoInsertionNumbers),
        )
    }

    pub(crate) fn id(s: &str) -> DocumentId {
        DocumentId::from(s.as_bytes())
    }

    pub(crate) fn spec(name: &str, fields: &[&str], unique: bool) -> IndexSpec {
        IndexSpec {
            name: name.into(),
            fields: fields
                .iter()
                .map(|f| IndexField::new(DocumentPath::fields(f.split('.')), Direction::Asc))
                .collect(),
            options: IndexOptions {
                unique,
                missing_as_null: true,
            },
        }
    }

    pub(crate) async fn create(
        c: &Collection,
        store: &dyn KeyValueStore,
        spec: IndexSpec,
    ) -> Result<CreateIndex, Error> {
        let gates = CatalogGates::new();
        let gate = gates.write(c.keyspace()).await;
        c.create_index(store, &gate, spec).await
    }

    pub(crate) async fn created(
        c: &Collection,
        store: &dyn KeyValueStore,
        spec: IndexSpec,
    ) -> IndexId {
        match create(c, store, spec).await.unwrap() {
            CreateIndex::Created(id) => id,
            other => panic!("not created: {other:?}"),
        }
    }

    /// Runs `f` in a write transaction and commits it if it succeeds.
    pub(crate) async fn write<F, T>(store: &dyn KeyValueStore, f: F) -> Result<T, Error>
    where
        F: for<'a> FnOnce(
            &'a dyn Tx,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T, Error>> + 'a>,
        >,
    {
        let tx = store.begin(true, TxIsolation::Snapshot).await?;
        match f(&*tx).await {
            Ok(v) => {
                tx.commit().await?;
                Ok(v)
            }
            Err(e) => {
                tx.discard();
                Err(e)
            }
        }
    }

    pub(crate) async fn insert(
        store: &dyn KeyValueStore,
        k: &str,
        d: Document,
    ) -> Result<(), Error> {
        let c = collection();
        let k = id(k);
        write(store, move |tx| {
            Box::pin(async move { c.insert(tx, &k, d).await.map(|_| ()) })
        })
        .await
    }

    pub(crate) async fn put(store: &dyn KeyValueStore, k: &str, d: Document) -> Result<(), Error> {
        let c = collection();
        let k = id(k);
        write(store, move |tx| {
            Box::pin(async move { c.put(tx, &k, d).await.map(|_| ()) })
        })
        .await
    }

    pub(crate) async fn delete(store: &dyn KeyValueStore, k: &str) -> Result<(), Error> {
        let c = collection();
        let k = id(k);
        write(store, move |tx| {
            Box::pin(async move { c.delete(tx, &k).await.map(|_| ()) })
        })
        .await
    }

    /// Every entry of index `idx`: key bytes (after the prefix) and value.
    async fn entries(store: &dyn KeyValueStore, idx: IndexId) -> Vec<(Vec<u8>, Vec<u8>)> {
        under(store, collection().keyspace().index_entries_prefix(idx)).await
    }

    /// As [`entries`], of a unique index's claims.
    async fn claims(store: &dyn KeyValueStore, idx: IndexId) -> Vec<(Vec<u8>, Vec<u8>)> {
        under(store, collection().keyspace().index_claims_prefix(idx)).await
    }

    async fn under(store: &dyn KeyValueStore, prefix: Vec<u8>) -> Vec<(Vec<u8>, Vec<u8>)> {
        let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
        let mut iter = tx.new_prefix_iterator(&prefix).await.unwrap();
        let mut out = vec![];
        while iter.next().await {
            let item = iter.item().unwrap();
            out.push((item.key()[prefix.len()..].to_vec(), item.value().to_vec()));
        }
        iter.close().await.unwrap();
        tx.discard();
        out
    }

    /// The owners of a unique index's claims, in key order.
    async fn owners(store: &dyn KeyValueStore, idx: IndexId) -> Vec<DocumentId> {
        claims(store, idx)
            .await
            .iter()
            .map(|(_, v)| owner_of(v).unwrap())
            .collect()
    }

    async fn definitions(store: &dyn KeyValueStore) -> Vec<IndexDefinition> {
        let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
        let defs = load(collection().keyspace(), &*tx).await.unwrap();
        tx.discard();
        defs
    }

    fn is_dup(r: Result<(), Error>, existing: &str) -> bool {
        matches!(
            r,
            Err(Error::Index(IndexError::DuplicateKey { existing: e, .. })) if e == id(existing)
        )
    }

    #[tokio::test]
    async fn unique_index_refuses_duplicates_and_follows_writes() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            // 1.0 == 1: same key.
            let dup = insert(store, "b", doc! {"k": 1.0}).await;
            match &dup {
                Err(Error::Index(IndexError::DuplicateKey {
                    name: n, values, ..
                })) => {
                    assert_eq!(n, "u", "{name}");
                    assert_eq!(
                        values,
                        &vec![(DocumentPath::fields(["k"]), Some(Bson::Double(1.0)))],
                        "{name}"
                    );
                }
                other => panic!("{name}: {other:?}"),
            }
            insert(store, "b", doc! {"k": 2}).await.unwrap();
            assert_eq!(owners(store, idx).await, vec![id("a"), id("b")], "{name}");

            // Moving a's key frees 1 and takes 3.
            put(store, "a", doc! {"k": 3}).await.unwrap();
            assert!(is_dup(put(store, "a", doc! {"k": 2}).await, "b"), "{name}");
            insert(store, "c", doc! {"k": 1}).await.unwrap();
            assert_eq!(
                owners(store, idx).await,
                vec![id("c"), id("b"), id("a")],
                "{name}"
            );
            // Rewriting a document with its own key is fine.
            put(store, "a", doc! {"k": 3, "x": 1}).await.unwrap();

            // Deleting frees its key.
            delete(store, "b").await.unwrap();
            insert(store, "d", doc! {"k": 2}).await.unwrap();
            assert_eq!(
                owners(store, idx).await,
                vec![id("c"), id("d"), id("a")],
                "{name}"
            );

            // Missing is null: one document without the field at most.
            insert(store, "e", doc! {}).await.unwrap();
            assert!(
                is_dup(insert(store, "f", doc! {"k": null}).await, "e"),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn stale_entries_are_taken_over_and_not_removed_by_others() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            // Make a's claim stale: a no longer makes it, but it still names
            // a (as a crash between versions might leave it).
            let (key, value) = claims(store, idx).await.remove(0);
            let entry = [c.keyspace().index_claims_prefix(idx), key].concat();
            put(store, "a", doc! {"k": 2}).await.unwrap();
            {
                let entry = entry.clone();
                write(store, move |tx| {
                    Box::pin(async move { Ok(tx.set(Entry::new(entry, value))?) })
                })
                .await
                .unwrap();
            }
            // b takes the stale claim over.
            insert(store, "b", doc! {"k": 1}).await.unwrap();
            assert_eq!(owners(store, idx).await, vec![id("b"), id("a")], "{name}");
            // A document that never owned it can't remove b's claim.
            delete(store, "a").await.unwrap();
            assert_eq!(owners(store, idx).await, vec![id("b")], "{name}");
            delete(store, "b").await.unwrap();
            assert!(claims(store, idx).await.is_empty(), "{name}");
            assert!(entries(store, idx).await.is_empty(), "{name}");
        }
    }

    #[tokio::test]
    async fn checks_see_the_transactions_own_writes_and_precede_every_write() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let first = created(&c, store, spec("first", &["a"], true)).await;
            let second = created(&c, store, spec("second", &["b"], true)).await;

            // Two inserts in one transaction collide.
            let r = write(store, |tx| {
                Box::pin(async move {
                    let c = collection();
                    c.insert(tx, &id("x"), doc! {"a": 1, "b": 1}).await?;
                    c.insert(tx, &id("y"), doc! {"a": 1, "b": 2}).await?;
                    Ok(())
                })
            })
            .await;
            assert!(is_dup(r, "x"), "{name}");

            // The failing write leaves the transaction untouched: y's
            // `first` entry is checked fine but never written, because its
            // `second` key collides.
            write(store, |tx| {
                Box::pin(async move {
                    let c = collection();
                    c.insert(tx, &id("x"), doc! {"a": 1, "b": 1}).await?;
                    let dup = c.insert(tx, &id("y"), doc! {"a": 2, "b": 1}).await;
                    assert!(is_dup(dup.map(|_| ()), "x"));
                    assert_eq!(c.get(tx, &id("y")).await?, None);
                    // The key y would have taken is still free.
                    c.insert(tx, &id("z"), doc! {"a": 2, "b": 3}).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            assert_eq!(owners(store, first).await, vec![id("x"), id("z")], "{name}");
            assert_eq!(
                owners(store, second).await,
                vec![id("x"), id("z")],
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn concurrent_writers_of_one_key_do_not_both_commit() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            let t1 = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let t2 = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            c.insert(&*t1, &id("a"), doc! {"k": 1}).await.unwrap();
            c.insert(&*t2, &id("b"), doc! {"k": 1}).await.unwrap();
            t1.commit().await.unwrap();
            assert!(
                matches!(t2.commit().await, Err(KvError::Conflict)),
                "{name}"
            );
            assert_eq!(owners(store, idx).await, vec![id("a")], "{name}");
        }
    }

    #[tokio::test]
    async fn non_unique_entries_and_multikey() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("n", &["k"], false)).await;
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            insert(store, "b", doc! {"k": 1}).await.unwrap();
            insert(store, "c", doc! {"k": [1, 2]}).await.unwrap();
            let e = entries(store, idx).await;
            assert_eq!(e.len(), 4, "{name}");
            assert!(e.iter().all(|(_, v)| v == &[ENTRY_EMPTY]), "{name}");
            // Entries end with the document id, in key-then-id order.
            assert!(e[0].0.ends_with(b"a") && e[2].0.ends_with(b"c"), "{name}");
            assert_eq!(definitions(store).await[0].multikey, vec![true], "{name}");
            put(store, "c", doc! {"k": 3}).await.unwrap();
            delete(store, "a").await.unwrap();
            assert_eq!(entries(store, idx).await.len(), 2, "{name}");
            // Multikey stays set.
            assert_eq!(definitions(store).await[0].multikey, vec![true], "{name}");
        }
    }

    #[tokio::test]
    async fn refused_documents_are_not_written() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            created(&c, store, spec("ab", &["a", "b"], false)).await;
            assert!(
                matches!(
                    insert(store, "x", doc! {"a": [1], "b": [2]}).await,
                    Err(Error::Index(IndexError::ParallelArrays { .. }))
                ),
                "{name}"
            );
            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(c.get(&*tx, &id("x")).await.unwrap(), None, "{name}");
            tx.discard();
        }
    }

    #[tokio::test]
    async fn create_index_matches_existing_ones_by_name_and_key() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            assert_eq!(
                create(&c, store, spec("u", &["k"], true)).await.unwrap(),
                CreateIndex::AlreadyExists(idx),
                "{name}"
            );
            for clash in [
                spec("u", &["k"], false),
                spec("u", &["j"], true),
                spec("other", &["k"], true),
            ] {
                assert!(
                    matches!(
                        create(&c, store, clash).await.unwrap(),
                        CreateIndex::Clash { .. }
                    ),
                    "{name}"
                );
            }
            assert_eq!(definitions(store).await.len(), 1, "{name}");
            // Ids are never reused.
            let second = created(&c, store, spec("j", &["j"], false)).await;
            assert_eq!(second, idx + 1, "{name}");
            assert!(
                matches!(
                    create(&c, store, spec("bad", &["a", "a"], false)).await,
                    Err(Error::Index(IndexError::InvalidSpec(_)))
                ),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn build_indexes_existing_documents_in_batches() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let n = BUILD_BATCH_DOCS * 2 + 7;
            write(store, move |tx| {
                Box::pin(async move {
                    let c = collection();
                    for i in 0..n {
                        c.insert(tx, &id(&format!("{i:05}")), doc! {"k": i as i64})
                            .await?;
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            assert_eq!(entries(store, idx).await.len(), n, "{name}");
            assert_eq!(
                definitions(store).await[0].state,
                IndexState::Ready,
                "{name}"
            );
            assert!(
                is_dup(insert(store, "new", doc! {"k": 5}).await, "00005"),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn a_build_that_meets_a_duplicate_is_removed() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            insert(store, "b", doc! {"k": 2}).await.unwrap();
            insert(store, "c", doc! {"k": 1}).await.unwrap();
            let r = create(&c, store, spec("u", &["k"], true)).await;
            assert!(is_dup(r.map(|_| ()), "a"), "{name}");
            assert!(definitions(store).await.is_empty(), "{name}");
            assert!(entries(store, 1).await.is_empty(), "{name}");
            assert!(claims(store, 1).await.is_empty(), "{name}");
            // Writes are unaffected; the id isn't reused.
            insert(store, "d", doc! {"k": 1}).await.unwrap();
            delete(store, "c").await.unwrap();
            delete(store, "d").await.unwrap();
            assert_eq!(
                created(&c, store, spec("u", &["k"], true)).await,
                2,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn indexes_a_dead_build_left_are_ignored_then_removed() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            // A build that registered and indexed `a`, then died.
            write(store, |tx| {
                Box::pin(async move {
                    let c = collection();
                    let def = register(&c, tx, spec("u", &["k"], true)).await?;
                    let doc = c.get(tx, &id("a")).await?.unwrap().doc;
                    let writes = plan(&c, tx, &[def], &id("a"), None, Some(&doc)).await?;
                    apply(tx, writes)
                })
            })
            .await
            .unwrap();
            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert!(c.indexes(&*tx).await.unwrap().is_empty(), "{name}");
            tx.discard();
            // Writers ignore it: no duplicate, no entries.
            insert(store, "b", doc! {"k": 1}).await.unwrap();
            assert_eq!(entries(store, 1).await.len(), 1, "{name}");
            // The next create removes it before building its own.
            delete(store, "b").await.unwrap();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            assert_eq!(idx, 2, "{name}");
            let defs = definitions(store).await;
            assert_eq!(defs.len(), 1, "{name}");
            assert!(entries(store, 1).await.is_empty(), "{name}");
            assert_eq!(owners(store, 2).await, vec![id("a")], "{name}");
        }
    }

    #[tokio::test]
    async fn partly_missing_documents_clash_with_later_nulls_and_in_builds() {
        let partly = doc! {"a": [{"b": 1}, 5]};
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["a.b"], true)).await;
            insert(store, "null", doc! {}).await.unwrap();
            // Accepted after the null, not before it.
            insert(store, "partly", partly.clone()).await.unwrap();
            assert!(is_dup(
                insert(store, "again", doc! {"a": [{"b": 2}, 5]}).await,
                "partly"
            ));
            // Each can still be written with the claims it has.
            put(store, "null", doc! {"x": 1}).await.unwrap();
            let mut more = partly.clone();
            more.insert("x", 1);
            put(store, "partly", more).await.unwrap();
            delete(store, "null").await.unwrap();
            assert!(
                is_dup(insert(store, "null", doc! {}).await, "partly"),
                "{name}"
            );
            put(store, "partly", doc! {"a": {"b": 1}}).await.unwrap();
            insert(store, "null", doc! {}).await.unwrap();
            assert_eq!(claims(store, idx).await.len(), 2, "{name}");

            // A build refuses the pair in either order.
            put(store, "partly", partly.clone()).await.unwrap();
            let build = |n: &str| spec(n, &["a.b"], true);
            let gates = CatalogGates::new();
            let gate = gates.write(c.keyspace()).await;
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            c.drop_index(&*tx, &gate, idx).await.unwrap();
            tx.commit().await.unwrap();
            drop(gate);
            let r = create(&c, store, build("u2")).await;
            assert!(is_dup(r.map(|_| ()), "null"), "{name}");
            delete(store, "null").await.unwrap();
            insert(store, "z", doc! {}).await.unwrap();
            let r = create(&c, store, build("u3")).await;
            assert!(is_dup(r.map(|_| ()), "partly"), "{name}");
        }
    }

    #[tokio::test]
    async fn an_index_of_another_format_is_refused_until_rebuilt() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            insert(store, "a", doc! {"k": 1}).await.unwrap();
            let mut def = definitions(store).await.remove(0);
            def.format = 1;
            let key = c.keyspace().index_definition_key(idx);
            let value = def.encode().unwrap();
            write(store, move |tx| {
                Box::pin(async move { Ok(tx.set(Entry::new(key, value))?) })
            })
            .await
            .unwrap();
            let outdated = |r: Result<(), Error>| {
                matches!(r, Err(Error::Index(IndexError::OutdatedFormat { .. })))
            };
            assert!(outdated(insert(store, "b", doc! {"k": 2}).await), "{name}");
            assert!(outdated(delete(store, "a").await), "{name}");
            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            let scan = c
                .index_scan(
                    &*tx,
                    IndexScanSpec {
                        index: idx,
                        bounds: IndexBounds::all(1),
                        resume_after: None,
                        direction: ScanDirection::Forward,
                    },
                )
                .await;
            assert!(outdated(scan.map(|_| ())), "{name}");
            // The documents are still there.
            assert!(c.get(&*tx, &id("a")).await.unwrap().is_some(), "{name}");
            tx.discard();
            // A different index of that name is still a clash.
            assert!(matches!(
                create(&c, store, spec("u", &["j"], true)).await.unwrap(),
                CreateIndex::Clash { .. }
            ));
            // The same one is rebuilt.
            let rebuilt = created(&c, store, spec("u", &["k"], true)).await;
            assert!(rebuilt > idx, "{name}");
            assert!(entries(store, idx).await.is_empty(), "{name}");
            assert!(
                is_dup(insert(store, "b", doc! {"k": 1}).await, "a"),
                "{name}"
            );
            insert(store, "b", doc! {"k": 2}).await.unwrap();
        }
    }

    #[tokio::test]
    async fn drop_index_removes_entries_and_definition() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let kept = created(&c, store, spec("kept", &["j"], true)).await;
            let idx = created(&c, store, spec("u", &["k"], true)).await;
            insert(store, "a", doc! {"k": 1, "j": 1}).await.unwrap();
            let gates = CatalogGates::new();
            let gate = gates.write(c.keyspace()).await;
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            assert!(c.drop_index(&*tx, &gate, idx).await.unwrap(), "{name}");
            assert!(!c.drop_index(&*tx, &gate, idx).await.unwrap(), "{name}");
            tx.commit().await.unwrap();
            drop(gate);
            assert!(entries(store, idx).await.is_empty(), "{name}");
            assert!(claims(store, idx).await.is_empty(), "{name}");
            assert_eq!(entries(store, kept).await.len(), 1, "{name}");
            assert_eq!(claims(store, kept).await.len(), 1, "{name}");
            let defs = definitions(store).await;
            assert_eq!(
                defs.iter().map(|d| d.id).collect::<Vec<_>>(),
                vec![kept],
                "{name}"
            );
            // No longer enforced, and the other index still is.
            insert(store, "b", doc! {"k": 1, "j": 2}).await.unwrap();
            assert!(
                is_dup(insert(store, "c", doc! {"j": 1}).await, "a"),
                "{name}"
            );
        }
    }
}
