//! `Doc::set_bytes_durable_as`: a durable local insert signed by an author the
//! caller holds, which the docs store never sees.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use anyhow::{bail, Result};
use iroh::endpoint::presets;
use iroh_docs::{
    engine::LiveEvent,
    sync::{Clock, ClockUnavailable},
    Author, AuthorId,
};
use n0_future::StreamExt as _;
use tracing_test::traced_test;

mod util;
use util::Node;

/// Every local record is stamped with the same instant, so two insert paths
/// can be compared timestamp for timestamp.
#[derive(Debug)]
struct FixedClock(AtomicU64);

impl Clock for FixedClock {
    fn now(&self) -> Result<u64, ClockUnavailable> {
        Ok(self.0.load(Ordering::SeqCst))
    }

    fn observe(&self, _remote: u64) -> bool {
        true
    }
}

const NOW: u64 = 1_700_000_000_000_000;

fn clock() -> Arc<FixedClock> {
    Arc::new(FixedClock(AtomicU64::new(NOW)))
}

async fn memory_node() -> Result<Node> {
    let ep = iroh::Endpoint::bind(presets::Minimal).await?;
    Node::memory(ep).clock(clock()).spawn().await
}

async fn authors(node: &Node) -> Result<Vec<AuthorId>> {
    let mut list = Box::pin(node.client().docs().author_list().await?);
    let mut out = Vec::new();
    while let Some(id) = list.next().await {
        out.push(id?);
    }
    Ok(out)
}

async fn next_insert_local(
    events: &mut (impl n0_future::Stream<Item = Result<LiveEvent>> + Unpin),
) -> Result<iroh_docs::Entry> {
    loop {
        match events.next().await {
            Some(Ok(LiveEvent::InsertLocal { entry })) => return Ok(entry),
            Some(Ok(_)) => {}
            Some(Err(err)) => return Err(err),
            None => bail!("event stream ended"),
        }
    }
}

/// The entry is signed by the explicit author, reads like any local entry, and
/// matches the stored-author durable insert in timestamp, content and event.
#[tokio::test]
#[traced_test]
async fn explicit_author_entry_matches_the_stored_author_insert() -> Result<()> {
    let node = memory_node().await?;
    let docs = node.client().docs();
    let stored = docs.author_default().await?;
    let signer = Author::new(&mut rand::rng());
    let doc = docs.create().await?;
    let mut events = doc.subscribe().await?;

    let h_stored = doc.set_bytes_durable(stored, "k", "value").await?;
    let h_as = doc.set_bytes_durable_as(&signer, "k", "value").await?;
    assert_eq!(h_stored, h_as);

    let ev_stored = next_insert_local(&mut events).await?;
    let ev_as = next_insert_local(&mut events).await?;
    assert_eq!(ev_as.author(), signer.id());
    assert_eq!(ev_stored.author(), stored);
    assert_eq!(ev_as.timestamp(), NOW);
    assert_eq!(ev_as.timestamp(), ev_stored.timestamp());
    assert_eq!(ev_as.content_hash(), ev_stored.content_hash());
    assert_eq!(ev_as.content_len(), ev_stored.content_len());

    // Readable like any local entry, content included.
    let entry = doc
        .get_exact(signer.id(), "k", false)
        .await?
        .expect("entry readable");
    assert_eq!(entry.author(), signer.id());
    assert_eq!(entry.timestamp(), NOW);
    let bytes = node
        .client()
        .blobs()
        .get_bytes(entry.content_hash())
        .await?;
    assert_eq!(&bytes[..], b"value");

    // Signed by the explicit author and the namespace, not merely labelled.
    let signed = node
        .client()
        .sync()
        .get_exact(doc.id(), signer.id(), "k".into(), false)
        .await?
        .expect("signed entry");
    let ns_key = doc.id().into_public_key()?;
    signed
        .signature()
        .verify(signed.entry(), &ns_key, &signer.public_key())
        .expect("signature verifies under the explicit author");
    assert!(signed
        .signature()
        .verify(signed.entry(), &ns_key, &stored.into_public_key()?)
        .is_err());

    node.shutdown().await?;
    Ok(())
}

/// The store never learns the author: not listed, not exportable, and the
/// stored-author path cannot resolve it.
#[tokio::test]
#[traced_test]
async fn the_explicit_author_is_never_stored() -> Result<()> {
    let node = memory_node().await?;
    let docs = node.client().docs();
    let signer = Author::new(&mut rand::rng());
    let doc = docs.create().await?;
    let before = authors(&node).await?;

    doc.set_bytes_durable_as(&signer, "k", "v").await?;

    assert_eq!(authors(&node).await?, before);
    assert!(docs.author_export(signer.id()).await?.is_none());
    assert!(doc.set_bytes_durable(signer.id(), "k2", "v").await.is_err());
    node.shutdown().await?;
    Ok(())
}

/// Same, across a restart of a persistent (file) store: the entry survived the
/// reopen, the author did not appear.
#[cfg(feature = "fs-store")]
#[tokio::test]
#[traced_test]
async fn the_explicit_author_is_absent_after_reopening_a_file_store() -> Result<()> {
    let dir = tempfile::TempDir::new()?;
    let signer = Author::new(&mut rand::rng());
    let ep = iroh::Endpoint::bind(presets::Minimal).await?;
    let node = Node::persistent(dir.path(), ep)
        .clock(clock())
        .spawn()
        .await?;
    let doc = node.client().docs().create().await?;
    let namespace = doc.id();
    let before = authors(&node).await?;
    doc.set_bytes_durable_as(&signer, "k", "v").await?;
    assert_eq!(authors(&node).await?, before);
    drop(doc);
    node.shutdown().await?;

    let ep = iroh::Endpoint::bind(presets::Minimal).await?;
    let node = Node::persistent(dir.path(), ep)
        .clock(clock())
        .spawn()
        .await?;
    let docs = node.client().docs();
    assert_eq!(authors(&node).await?, before);
    assert!(docs.author_export(signer.id()).await?.is_none());
    let doc = docs.open(namespace).await?.expect("doc persisted");
    let entry = doc
        .get_exact(signer.id(), "k", false)
        .await?
        .expect("entry persisted");
    assert_eq!(entry.timestamp(), NOW);
    let bytes = node
        .client()
        .blobs()
        .get_bytes(entry.content_hash())
        .await?;
    assert_eq!(&bytes[..], b"v");
    node.shutdown().await?;
    Ok(())
}

/// The existing stored-author path is unchanged: it signs with the stored
/// author, still refuses an unknown one, and a second write replaces the first.
#[tokio::test]
#[traced_test]
async fn the_stored_author_path_is_unchanged() -> Result<()> {
    let node = memory_node().await?;
    let docs = node.client().docs();
    let stored = docs.author_default().await?;
    let doc = docs.create().await?;

    doc.set_bytes_durable(stored, "k", "one").await?;
    doc.set_bytes(stored, "k2", "two").await?;
    let entry = doc.get_exact(stored, "k", false).await?.expect("entry");
    assert_eq!(entry.author(), stored);
    assert_eq!(entry.timestamp(), NOW);

    let unknown = Author::new(&mut rand::rng()).id();
    let err = doc.set_bytes_durable(unknown, "k", "x").await.unwrap_err();
    assert!(format!("{err:#}").contains("author not found"), "{err:#}");
    assert!(doc.set_bytes(unknown, "k", "x").await.is_err());
    node.shutdown().await?;
    Ok(())
}
