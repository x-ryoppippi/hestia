//! End-to-end tests for the write pipeline: hermetic scratch Nix stores +
//! the fake GHA backend.
//!
//! Tests skip themselves (with a notice) when nix tooling is unavailable
//! (e.g. inside the Nix build sandbox).

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use hestia::chunker::pack_cache_key;
use hestia::gha::twirp::{DownloadUrl, Reservation};
use hestia::manifest::PathHash;
use hestia::pathinfo::StoreDatabase;
use hestia::pipeline::{AccessLog, PipelineContext, now_unix};
use hestia::upstream::UpstreamFilter;

use support::common::{
    TEST_ROOT_KEY, assert_all_chunks_locatable, committed_manifest, path_hash_of,
    pipeline_context as context, to_path_set,
};
use support::fake_gha::FakeGha;
use support::store::ScratchStore;

/// The store path basename (`<hash>-<name>`).
fn fixture_name(store_path: &Path) -> String {
    store_path
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_string()
}

/// Number of `pack-*` entries in the fake backend.
async fn pack_count(fake: &FakeGha, http: &reqwest::Client) -> usize {
    fake.rest(http)
        .list_caches("pack-")
        .await
        .expect("listing packs failed")
        .len()
}

#[tokio::test]
async fn pushes_paths_end_to_end() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    // A multi-chunk fixture plus a pair of small paths with a reference
    // between them: covers chunking, packing, and reference recording.
    let fixture = store.add_fixture("e2e", 7);
    let (top, dep) = store.add_paths_with_reference("e2e");
    let (expected_hash, expected_size) = store
        .nar_hash_oracle(&fixture)
        .expect("nix path-info oracle unavailable");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let now = now_unix();
    let stats = ctx
        .run(to_path_set(&[&fixture, &top, &dep]), BTreeSet::new(), now)
        .await
        .expect("pipeline run failed");

    // Stats: three new paths, one new pack, nothing skipped.
    assert_eq!(stats.paths_received, 3);
    assert_eq!(stats.pushed, 3);
    assert_eq!(stats.skipped_existing, 0);
    assert_eq!(stats.skipped_upstream, 0);
    assert_eq!(stats.skipped_invalid, 0);
    assert_eq!(stats.failed_verification, 0);
    assert_eq!(stats.packs_uploaded, 1);
    assert!(stats.new_chunks > 0);
    assert!(stats.bytes_uploaded > 0);
    assert_eq!(stats.manifest_version, 1);

    // The committed manifest is correct.
    let (version, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert_eq!(version, 1);
    assert_eq!(manifest.paths.len(), 3);

    // The fixture entry's NAR hash/size match nix's record (this is what
    // narinfo responses serve).
    let fixture_entry = &manifest.paths[&path_hash_of(&fixture)];
    assert_eq!(fixture_entry.nar_hash, expected_hash, "nar_hash mismatch");
    assert_eq!(fixture_entry.nar_size, expected_size, "nar_size mismatch");
    assert!(fixture_entry.ca.is_some(), "added paths are CA");
    assert_eq!(fixture_entry.last_pushed, now);

    // top's entry records its reference to dep (full basename, so the
    // substituter can put it on the narinfo References line).
    let top_entry = &manifest.paths[&path_hash_of(&top)];
    assert_eq!(
        top_entry.store_path.to_string(),
        fixture_name(&top),
        "entry must record its own full basename"
    );
    let reference_names: Vec<String> = top_entry
        .references
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(reference_names, vec![fixture_name(&dep)]);

    // All chunks of all paths are locatable in uploaded packs.
    assert_all_chunks_locatable(&manifest);

    // The root for this branch+system pins all three paths.
    let root = manifest.roots.get(TEST_ROOT_KEY).expect("root must exist");
    for path in [&fixture, &top, &dep] {
        assert!(root.paths.contains(&path_hash_of(path)));
    }
    assert_eq!(root.updated, now);

    // Exactly one pack blob landed in the (fake) GHA cache.
    assert_eq!(pack_count(&fake, &http).await, 1);
}

#[tokio::test]
async fn closure_expansion_pushes_dependencies() {
    // Hooking only `top` must push `dep` too: dependencies never trigger
    // the post-build-hook themselves.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let (top, dep) = store.add_paths_with_reference("closure");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let now = now_unix();
    let stats = ctx
        .run(to_path_set(&[&top]), BTreeSet::new(), now)
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.paths_received, 1, "only top was hooked");
    assert_eq!(stats.pushed, 2, "top and its dependency must be pushed");

    let (_, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert!(manifest.paths.contains_key(&path_hash_of(&top)));
    assert!(
        manifest.paths.contains_key(&path_hash_of(&dep)),
        "dependency must be cached even though it was never hooked"
    );
    assert_all_chunks_locatable(&manifest);

    let root = &manifest.roots[TEST_ROOT_KEY];
    assert!(root.paths.contains(&path_hash_of(&top)));
    assert!(root.paths.contains(&path_hash_of(&dep)));
}

#[tokio::test]
async fn registered_drv_is_pushed_with_its_input_closure() {
    // Eval-only jobs register .drv paths from nix-eval-jobs via
    // `hestia hook`; the drain must cache the drv plus its input closure
    // so build jobs can run `nix build /nix/store/<hash>-x.drv^*`.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let drv = store.instantiate_drv("eval-only");

    // Oracle: the drv's registered references (input drv + source).
    let references = match store
        .database()
        .query(&drv.to_string_lossy())
        .expect("store database query failed")
    {
        hestia::pathinfo::Lookup::Found(info) => info.references,
        other => panic!("drv must be valid in the store database, got {other:?}"),
    };
    assert!(
        references.len() >= 2,
        "drv must reference its input drv and input source, got {references:?}"
    );

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let stats = ctx
        .run(to_path_set(&[&drv]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.paths_received, 1);
    assert_eq!(stats.pushed as usize, 1 + references.len());

    let (_, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert!(manifest.paths.contains_key(&path_hash_of(&drv)));
    for reference in &references {
        let path = store.store_dir_path().join(reference.to_string());
        assert!(
            manifest.paths.contains_key(&path_hash_of(&path)),
            "input {reference} must be cached"
        );
    }
    assert_all_chunks_locatable(&manifest);
}

#[tokio::test]
async fn no_closure_pushes_only_hooked_paths() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let (top, dep) = store.add_paths_with_reference("no-closure");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = PipelineContext {
        expand_closure: false,
        ..context(&fake, &http, store.database())
    };

    let stats = ctx
        .run(to_path_set(&[&top]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.pushed, 1, "only the hooked path must be pushed");

    let (_, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert!(manifest.paths.contains_key(&path_hash_of(&top)));
    assert!(
        !manifest.paths.contains_key(&path_hash_of(&dep)),
        "dependency must not be pushed with --no-closure"
    );
}

#[tokio::test]
async fn disabled_upstream_filter_caches_signed_paths() {
    // Production default: no filter, upstream-signed paths are cached too.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let signed = store.add_fixture("signed-cached", 41);
    store.sign_path(&signed, "cache.nixos.org-1");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = PipelineContext {
        upstream: UpstreamFilter::new(Vec::new()),
        ..context(&fake, &http, store.database())
    };

    let stats = ctx
        .run(to_path_set(&[&signed]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.skipped_upstream, 0);
    assert_eq!(stats.pushed, 1, "signed path must be cached");

    let (_, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert!(manifest.paths.contains_key(&path_hash_of(&signed)));
}

#[tokio::test]
async fn second_run_dedups_and_uploads_nothing() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let fixture = store.add_fixture("dedup", 11);

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());
    let path_set = to_path_set(&[&fixture]);

    let first_now = now_unix();
    let first = ctx
        .run(path_set.clone(), BTreeSet::new(), first_now)
        .await
        .expect("first run failed");
    assert_eq!(first.pushed, 1);
    assert_eq!(first.packs_uploaded, 1);

    // Second run with the same path: dedup-skip, no uploads, but the
    // manifest gets a new version with a bumped last_pushed clock.
    let second_now = first_now + 100;
    let second = ctx
        .run(path_set, BTreeSet::new(), second_now)
        .await
        .expect("second run failed");
    assert_eq!(second.pushed, 0);
    assert_eq!(second.skipped_existing, 1);
    assert_eq!(second.packs_uploaded, 0);
    assert_eq!(second.new_chunks, 0);
    assert_eq!(second.bytes_uploaded, 0);
    assert_eq!(second.manifest_version, 2);

    // Still exactly one pack in the cache.
    assert_eq!(pack_count(&fake, &http).await, 1);

    // The path entry survived with its push clock bumped, and stays in
    // the root (dedup-skipped paths remain pinned).
    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    let hash = path_hash_of(&fixture);
    assert_eq!(manifest.paths.len(), 1);
    assert_eq!(manifest.paths[&hash].last_pushed, second_now);
    assert!(manifest.roots[TEST_ROOT_KEY].paths.contains(&hash));
}

#[tokio::test]
async fn unreadable_pack_key_is_uploaded_again_under_a_salted_key() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let fixture = store.add_fixture("unreadable", 13);
    let http = reqwest::Client::new();

    // Packs are deterministic: learn the key this drain will produce.
    let probe = FakeGha::start().await;
    context(&probe, &http, store.database())
        .run(to_path_set(&[&fixture]), BTreeSet::new(), now_unix())
        .await
        .expect("probe run failed");
    let (_, probed) = committed_manifest(&probe, &http).await.unwrap();
    let blocked = *probed.packs.keys().next().expect("one pack uploaded");

    // The key exists but this ref cannot read it (another scope's entry,
    // or a reservation that was never finalized).
    let fake = FakeGha::start().await;
    let twirp = fake.twirp(&http);
    assert!(matches!(
        twirp
            .create_cache_entry(&pack_cache_key(&blocked))
            .await
            .unwrap(),
        Reservation::Created { .. }
    ));

    let stats = context(&fake, &http, store.database())
        .run(to_path_set(&[&fixture]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");
    assert_eq!(stats.pushed, 1);
    assert_eq!(stats.packs_uploaded, 1);

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert!(!manifest.packs.contains_key(&blocked));
    assert_all_chunks_locatable(&manifest);
    for pack in manifest.packs.keys() {
        assert!(
            matches!(
                twirp
                    .get_download_url(&pack_cache_key(pack), &[])
                    .await
                    .unwrap(),
                DownloadUrl::Hit { .. }
            ),
            "every committed pack must be readable from this ref"
        );
    }
}

#[tokio::test]
async fn acknowledged_but_lost_upload_is_uploaded_again() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let fixture = store.add_fixture("lost-upload", 17);
    let http = reqwest::Client::new();
    let fake = FakeGha::start().await;
    // The service accepts the first pack's finalize and never serves it.
    fake.lose_finalized(&http, 1).await;

    let stats = context(&fake, &http, store.database())
        .run(to_path_set(&[&fixture]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");
    assert_eq!(stats.pushed, 1);

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert_all_chunks_locatable(&manifest);
    let twirp = fake.twirp(&http);
    for pack in manifest.packs.keys() {
        assert!(
            matches!(
                twirp
                    .get_download_url(&pack_cache_key(pack), &[])
                    .await
                    .unwrap(),
                DownloadUrl::Hit { .. }
            ),
            "the committed pack must be the readable re-upload"
        );
    }
}

#[tokio::test]
async fn a_pushed_path_never_dedups_against_an_unreadable_pack() {
    // The substituter only finds the first dead pack a path needs; a path
    // pushed later must not lean on any other dead pack either.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let path_a = store.add_fixture("dead-twin-a", 41);
    let path_b = store.add_fixture("dead-twin-b", 41);

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let mut ctx = context(&fake, &http, store.database());
    let first_now = now_unix() - 3600;
    ctx.run(to_path_set(&[&path_a]), BTreeSet::new(), first_now)
        .await
        .unwrap();
    let (_, first) = committed_manifest(&fake, &http).await.unwrap();
    let dead = *first.packs.keys().next().expect("one pack uploaded");
    fake.evict(&http, &pack_cache_key(&dead)).await;

    ctx.run_id = Some("later-run".to_string());
    let second = ctx
        .run(to_path_set(&[&path_b]), BTreeSet::new(), now_unix())
        .await
        .unwrap();
    assert_eq!(second.pushed, 1);
    assert!(
        second.packs_uploaded >= 1,
        "B's chunks must be stored again"
    );

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert!(
        manifest.gone_packs.contains_key(&dead),
        "an old unreadable pack is tombstoned"
    );
    assert!(manifest.paths.contains_key(&path_hash_of(&path_b)));
    assert!(
        !manifest.paths.contains_key(&path_hash_of(&path_a)),
        "A depended on the dead pack and leaves the manifest"
    );
    assert!(manifest.unservable_paths().is_empty());
    assert!(
        manifest
            .chunks
            .values()
            .all(|location| location.pack != dead)
    );
}

#[tokio::test]
async fn upstream_signed_path_is_skipped() {
    // Hermetic upstream-filter test: a path signed with a key named like
    // cache.nixos.org's must be skipped; an unsigned path pushed alongside
    // it must still go through.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let signed = store.add_fixture("upstream", 13);
    let local = store.add_fixture("local", 17);
    store.sign_path(&signed, "cache.nixos.org-1");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let stats = ctx
        .run(to_path_set(&[&signed, &local]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.skipped_upstream, 1);
    assert_eq!(stats.pushed, 1);
    assert_eq!(stats.manifest_version, 1);

    // Only the local path made it into the manifest and the root.
    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert!(manifest.paths.contains_key(&path_hash_of(&local)));
    assert!(!manifest.paths.contains_key(&path_hash_of(&signed)));
    let root = &manifest.roots[TEST_ROOT_KEY];
    assert!(root.paths.contains(&path_hash_of(&local)));
    assert!(
        !root.paths.contains(&path_hash_of(&signed)),
        "upstream paths must not be pinned by our roots"
    );
}

#[tokio::test]
async fn only_upstream_paths_means_nothing_is_committed() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let signed = store.add_fixture("only-upstream", 19);
    store.sign_path(&signed, "cache.nixos.org-1");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let stats = ctx
        .run(to_path_set(&[&signed]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.skipped_upstream, 1);
    assert_eq!(stats.pushed, 0);
    assert_eq!(stats.manifest_version, 0, "nothing should be committed");
    assert!(committed_manifest(&fake, &http).await.is_none());
    assert_eq!(pack_count(&fake, &http).await, 0);
}

#[tokio::test]
async fn invalid_and_malformed_paths_are_skipped_without_failing_the_drain() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let fixture = store.add_fixture("good", 23);
    let database = store.database();
    let unknown = format!(
        "{}/00000000000000000000000000000000-does-not-exist",
        database.store_dir()
    );

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, database);

    // One real path mixed with one unknown and one malformed path: the bad
    // ones are skipped, the good one still gets pushed.
    let mut paths = to_path_set(&[&fixture]);
    paths.insert(unknown);
    paths.insert("/not/a/store/path".to_string());

    let stats = ctx
        .run(paths, BTreeSet::new(), now_unix())
        .await
        .expect("pipeline must not fail because of bad input paths");

    assert_eq!(stats.paths_received, 3);
    assert_eq!(stats.skipped_invalid, 2);
    assert_eq!(stats.pushed, 1);
    assert_eq!(stats.manifest_version, 1);

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert_eq!(manifest.paths.len(), 1);
}

#[tokio::test]
async fn accessed_paths_join_the_root_without_store_queries() {
    // The AccessLog interface (substituter integration): accessed
    // paths must end up in the root even though they are never queried,
    // chunked, or uploaded. Needs no Nix store at all.
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(
        &fake,
        &http,
        // Never opened: no buffered paths means no queries.
        StoreDatabase::new("/nonexistent/db.sqlite"),
    );

    let access_log = AccessLog::new();
    let accessed_hash: PathHash = "76yk8b7ny30zl1wsq2vd66j9vrcgrkah".parse().unwrap();
    access_log.record(accessed_hash);

    let now = now_unix();
    let stats = ctx
        .run(BTreeSet::new(), access_log.snapshot(), now)
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.pushed, 0);
    assert_eq!(stats.packs_uploaded, 0);
    assert_eq!(stats.manifest_version, 1, "root-only update still commits");

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    let root = &manifest.roots[TEST_ROOT_KEY];
    assert!(root.paths.contains(&accessed_hash));
    assert_eq!(root.updated, now);
    assert!(manifest.paths.is_empty());
    assert!(manifest.packs.is_empty());
}

#[tokio::test]
async fn unchunkable_path_is_skipped_without_failing_the_drain() {
    // A path that deterministically fails chunking (here: its contents
    // vanished from disk while staying registered in the store database)
    // must not abort the whole drain: the healthy path still gets cached
    // and the drain reports success.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let good = store.add_fixture("chunkable", 29);
    let bad = store.add_fixture("unchunkable", 31);
    // Make the bad path unreadable on disk; the DB still lists it.
    std::process::Command::new("chmod")
        .arg("-R")
        .arg("u+w")
        .arg(&bad)
        .status()
        .unwrap();
    std::fs::remove_dir_all(&bad).unwrap();

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    let stats = ctx
        .run(to_path_set(&[&good, &bad]), BTreeSet::new(), now_unix())
        .await
        .expect("a per-path chunking failure must not fail the drain");

    assert_eq!(stats.failed_chunking, 1);
    assert_eq!(stats.pushed, 1);
    assert_eq!(stats.manifest_version, 1);

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert!(manifest.paths.contains_key(&path_hash_of(&good)));
    assert!(!manifest.paths.contains_key(&path_hash_of(&bad)));

    // The rejected path must not be pinned by the root either: a root
    // member without a PathEntry is a dangling hash the cache can never
    // serve.
    let root = &manifest.roots[TEST_ROOT_KEY];
    assert!(root.paths.contains(&path_hash_of(&good)));
    assert!(
        !root.paths.contains(&path_hash_of(&bad)),
        "rejected paths must not join the committed root"
    );
}

#[tokio::test]
async fn redundant_root_refresh_does_not_commit() {
    // The SIGTERM final drain re-runs with the same access-log snapshot a
    // previous drain already committed. When nothing changed but the
    // root's `updated` clock, no new manifest version must be burned.
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, StoreDatabase::new("/nonexistent/db.sqlite"));

    let accessed_hash: PathHash = "76yk8b7ny30zl1wsq2vd66j9vrcgrkah".parse().unwrap();
    let accessed = BTreeSet::from([accessed_hash]);

    let now = now_unix();
    let first = ctx
        .run(BTreeSet::new(), accessed.clone(), now)
        .await
        .expect("first drain failed");
    assert_eq!(first.manifest_version, 1);

    // Same snapshot a few seconds later: pure clock refresh, no commit.
    let second = ctx
        .run(BTreeSet::new(), accessed, now + 5)
        .await
        .expect("second drain failed");
    assert_eq!(
        second.manifest_version, 0,
        "a drain that would only bump the root clock must not commit"
    );

    let (version, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert_eq!(version, 1, "no second manifest version");
    assert_eq!(manifest.roots[TEST_ROOT_KEY].updated, now);
}

#[tokio::test]
async fn identical_content_across_paths_shares_chunks() {
    // Chunk-level dedup across store paths: two different paths with the
    // same blob content must not store the blob twice.
    let Some(store) = ScratchStore::create() else {
        return;
    };
    // Same seed -> same blob content, but different names -> different paths.
    let path_a = store.add_fixture("twin-a", 37);
    let path_b = store.add_fixture("twin-b", 37);
    assert_ne!(path_a, path_b, "paths must differ");

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = context(&fake, &http, store.database());

    // Push A first, then B: B's blob chunks must all dedup against A's.
    let first = ctx
        .run(to_path_set(&[&path_a]), BTreeSet::new(), now_unix())
        .await
        .unwrap();
    let second = ctx
        .run(to_path_set(&[&path_b]), BTreeSet::new(), now_unix())
        .await
        .unwrap();

    assert_eq!(first.pushed, 1);
    assert_eq!(second.pushed, 1);
    assert!(
        second.new_chunks < first.new_chunks,
        "second path must reuse the first path's blob chunks \
         (first: {} chunks, second: {} chunks)",
        first.new_chunks,
        second.new_chunks
    );

    let (_, manifest) = committed_manifest(&fake, &http).await.unwrap();
    assert_eq!(manifest.paths.len(), 2);
    assert_all_chunks_locatable(&manifest);
}

#[tokio::test]
async fn small_pack_target_splits_a_drain_into_multiple_packs() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    // ~600 KB of pseudo-random data -> several FastCDC chunks.
    let fixture = store.add_fixture("multipack", 7);

    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let ctx = PipelineContext {
        // Every chunk exceeds the target, so every chunk seals its own pack.
        pack_target_size: 1,
        ..context(&fake, &http, store.database())
    };

    let stats = ctx
        .run(to_path_set(&[&fixture]), BTreeSet::new(), now_unix())
        .await
        .expect("pipeline run failed");

    assert_eq!(stats.pushed, 1);
    assert!(
        stats.packs_uploaded >= 2,
        "expected multiple packs, got {}",
        stats.packs_uploaded
    );
    assert_eq!(stats.packs_uploaded, pack_count(&fake, &http).await);

    // Every chunk must remain locatable across the pack split.
    let (_, manifest) = committed_manifest(&fake, &http)
        .await
        .expect("manifest committed");
    assert_eq!(manifest.packs.len(), stats.packs_uploaded);
    assert_all_chunks_locatable(&manifest);
}

/// A read-only runtime token skips the write pipeline entirely: nothing is
/// reserved, nothing is uploaded, and no manifest is committed. The drain
/// still succeeds so the post-step never marks the job failed.
#[tokio::test]
async fn read_only_token_skips_the_write_pipeline() {
    let Some(store) = ScratchStore::create() else {
        return;
    };
    let fixture = store.add_fixture("read-only", 3);

    let fake = FakeGha::start().await;
    fake.deny_writes();
    let http = reqwest::Client::new();
    let ctx = PipelineContext {
        read_only: Arc::new(AtomicBool::new(true)),
        ..context(&fake, &http, store.database())
    };

    let stats = ctx
        .run(to_path_set(&[&fixture]), BTreeSet::new(), now_unix())
        .await
        .expect("read-only drain must succeed");

    assert_eq!(stats.paths_received, 1);
    assert_eq!(stats.pushed, 0);
    assert_eq!(stats.packs_uploaded, 0);
    assert_eq!(stats.manifest_version, 0);
    assert_eq!(pack_count(&fake, &http).await, 0);
    assert!(committed_manifest(&fake, &http).await.is_none());
}

/// The startup probe reports a read-only token against a backend that
/// denies writes, and a writable one otherwise.
#[tokio::test]
async fn write_probe_detects_a_read_only_token() {
    let http = reqwest::Client::new();

    let writable = FakeGha::start().await;
    assert!(
        writable.twirp(&http).probe_writable().await.unwrap(),
        "a normal backend must probe as writable"
    );

    let read_only = FakeGha::start().await;
    read_only.deny_writes();
    assert!(
        !read_only.twirp(&http).probe_writable().await.unwrap(),
        "a write-denying backend must probe as read-only"
    );
}
