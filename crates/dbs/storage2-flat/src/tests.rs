use super::*;

fn id(n: u8) -> CommitId { [n; 32] }

fn set(k: &str, v: &str) -> (Box<[u8]>, Option<Box<[u8]>>) {
    (k.as_bytes().into(), Some(v.as_bytes().into()))
}

fn del(k: &str) -> (Box<[u8]>, Option<Box<[u8]>>) {
    (k.as_bytes().into(), None)
}

fn get(store: &FlatStore, c: u8, k: &str) -> Option<String> {
    store
        .get(&id(c), k.as_bytes())
        .unwrap()
        .map(|v| String::from_utf8(v.into_vec()).unwrap())
}

#[test]
fn commits_reads_and_forks() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    assert_eq!(
        store
            .commit(None, id(1), vec![set("a", "1"), set("b", "1")])
            .unwrap(),
        CommitOutcome::Added
    );
    assert_eq!(
        store
            .commit(Some(id(1)), id(2), vec![set("a", "2"), del("b")])
            .unwrap(),
        CommitOutcome::Added
    );
    // A fork off 1.
    assert_eq!(
        store
            .commit(Some(id(1)), id(3), vec![set("c", "3")])
            .unwrap(),
        CommitOutcome::Added
    );
    assert_eq!(
        store.commit(Some(id(2)), id(2), vec![]).unwrap(),
        CommitOutcome::AlreadyPresent
    );
    assert_eq!(
        store.commit(Some(id(9)), id(4), vec![]).unwrap(),
        CommitOutcome::ParentMissing
    );
    assert_eq!(get(&store, 1, "a").as_deref(), Some("1"));
    assert_eq!(get(&store, 2, "a").as_deref(), Some("2"));
    assert_eq!(get(&store, 2, "b"), None);
    assert_eq!(get(&store, 3, "b").as_deref(), Some("1"));
    assert_eq!(get(&store, 3, "c").as_deref(), Some("3"));
    assert_eq!(
        store
            .get_batch(&id(3), &[b"a", b"c", b"z"])
            .unwrap()
            .into_iter()
            .map(|v| v.map(|v| v.into_vec()))
            .collect::<Vec<_>>(),
        vec![Some(b"1".to_vec()), Some(b"3".to_vec()), None]
    );
    let items = store.iter_prefix(&id(3), b"").unwrap();
    let keys: Vec<_> = items.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
}

#[test]
fn confirm_drops_forks_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = FlatStore::open(dir.path()).unwrap();
        store.commit(None, id(1), vec![set("a", "1")]).unwrap();
        store
            .commit(Some(id(1)), id(2), vec![set("a", "2")])
            .unwrap();
        store
            .commit(Some(id(1)), id(3), vec![set("a", "3")])
            .unwrap();
        store
            .commit(Some(id(2)), id(4), vec![set("a", "4")])
            .unwrap();
        store
            .commit(Some(id(4)), id(5), vec![set("b", "5")])
            .unwrap();
        // Heights: 1 → 0, 2 and 3 → 1, 4 → 2, 5 → 3. 2 becomes the pending
        // root, 1 goes to history, the fork 3 is dropped.
        store.confirm(1, &id(5)).unwrap();
        assert_eq!(store.historical_tip().unwrap(), Some((id(1), 0)));
        assert!(!store.is_readable(&id(3)).unwrap());
        assert!(store.is_readable(&id(1)).unwrap());
        assert_eq!(
            store.commit(Some(id(2)), id(6), vec![]).unwrap(),
            CommitOutcome::Added
        );
        assert_eq!(
            store.commit(Some(id(3)), id(7), vec![]).unwrap(),
            CommitOutcome::ParentMissing
        );
        // The tip cannot be a parent while the pending part has a root.
        assert_eq!(
            store.commit(Some(id(1)), id(8), vec![]).unwrap(),
            CommitOutcome::ParentMissing
        );
        assert_eq!(
            store.commit(None, id(9), vec![]).unwrap(),
            CommitOutcome::ParentMissing
        );
    }
    let store = FlatStore::open(dir.path()).unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((id(1), 0)));
    assert_eq!(get(&store, 1, "a").as_deref(), Some("1"));
    assert_eq!(get(&store, 5, "a").as_deref(), Some("4"));
    assert_eq!(get(&store, 5, "b").as_deref(), Some("5"));
    assert_eq!(store.commit_height(&id(5)).unwrap(), Some(3));
    assert_eq!(
        store.commit(Some(id(4)), id(5), vec![]).unwrap(),
        CommitOutcome::AlreadyPresent
    );
}

/// A key written then deleted on the path to a commit, read from that
/// commit checked out or not, before and after a confirmation.
#[test]
fn deleted_on_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    store.commit(None, id(1), vec![set("a", "1")]).unwrap();
    store
        .commit(Some(id(1)), id(2), vec![set("pk", "2"), set("pz", "2")])
        .unwrap();
    store.commit(Some(id(2)), id(3), vec![del("pk")]).unwrap();
    store
        .commit(Some(id(3)), id(4), vec![set("b", "4")])
        .unwrap();
    let keys = |c: u8| -> Vec<Vec<u8>> {
        store
            .iter_prefix(&id(c), b"p")
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect()
    };
    // 4 is checked out.
    assert_eq!(keys(4), vec![b"pz".to_vec()]);
    assert_eq!(keys(3), vec![b"pz".to_vec()]);
    assert_eq!(get(&store, 3, "pk"), None);
    assert_eq!(get(&store, 4, "pk"), None);
    // A fork off 4, checked out: 3 and 4 are not.
    store
        .commit(Some(id(2)), id(5), vec![set("c", "5")])
        .unwrap();
    assert_eq!(keys(4), vec![b"pz".to_vec()]);
    assert_eq!(keys(3), vec![b"pz".to_vec()]);
    assert_eq!(get(&store, 4, "pk"), None);
    // 2 and 3 go to history.
    store.confirm(3, &id(4)).unwrap();
    assert_eq!(keys(4), vec![b"pz".to_vec()]);
    assert_eq!(get(&store, 4, "pk"), None);
    store.commit(Some(id(4)), id(6), vec![]).unwrap();
    assert_eq!(keys(6), vec![b"pz".to_vec()]);
    assert_eq!(keys(4), vec![b"pz".to_vec()]);
}

/// Waits for the reclamation thread, if any, to be done.
fn wait_reclaimed(store: &FlatStore) {
    while store.reclaim_running.load(Ordering::Acquire) {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

#[test]
fn gc_keeps_the_states_at_the_floor_and_above() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    store
        .commit(None, id(1), vec![set("a", "1"), set("b", "1")])
        .unwrap();
    store
        .commit(Some(id(1)), id(2), vec![set("a", "2"), del("b")])
        .unwrap();
    store
        .commit(Some(id(2)), id(3), vec![set("a", "3")])
        .unwrap();
    store
        .commit(Some(id(3)), id(4), vec![set("c", "4")])
        .unwrap();
    // 1, 2, 3 (heights 0, 1, 2) go to history.
    store.confirm(3, &id(4)).unwrap();
    let raise = store.raise_floor(2).unwrap();
    assert_eq!(raise.floor, 2);
    wait_reclaimed(&store);
    assert_eq!(store.history_floor().unwrap(), 2);
    assert!(!store.is_readable(&id(1)).unwrap());
    assert!(!store.is_readable(&id(2)).unwrap());
    assert_eq!(get(&store, 3, "a").as_deref(), Some("3"));
    assert_eq!(get(&store, 3, "b"), None);
    assert_eq!(get(&store, 4, "c").as_deref(), Some("4"));
    // Not above the historical tip.
    assert_eq!(store.raise_floor(10).unwrap().floor, 2);
}

#[test]
fn gc_with_the_smallest_batch_limits() {
    let dir = tempfile::tempdir().unwrap();
    // 0 is taken as 1: every batch does one row, version or commit.
    let store = FlatStore::open(dir.path()).unwrap().with_reclaim_limits(
        ReclaimLimits {
            log_rows: 0,
            versions: 1,
            commits: 1,
        },
    );
    let mut parent = None;
    for n in 1..=20u8 {
        let value = n.to_string();
        store
            .commit(
                parent,
                id(n),
                vec![set("a", &value), set(&format!("k{}", n), &value)],
            )
            .unwrap();
        parent = Some(id(n));
    }
    // 1..=19 (heights 0..=18) go to history.
    store.confirm(19, &id(20)).unwrap();
    assert_eq!(store.raise_floor(15).unwrap().floor, 15);
    wait_reclaimed(&store);
    assert_eq!(store.history_floor().unwrap(), 15);
    assert!(!store.is_readable(&id(15)).unwrap());
    assert!(store.is_readable(&id(16)).unwrap());
    assert_eq!(get(&store, 16, "a").as_deref(), Some("16"));
    assert_eq!(get(&store, 16, "k3").as_deref(), Some("3"));
    assert_eq!(get(&store, 20, "a").as_deref(), Some("20"));
}

#[test]
fn an_import_is_built_on() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    // The genesis, pending.
    store.commit(None, id(1), vec![set("g", "1")]).unwrap();
    let mut import = store.begin_import(&id(7), 100).unwrap();
    import
        .chunk(vec![(b"a".to_vec().into(), b"7".to_vec().into())])
        .unwrap();
    import
        .chunk(vec![(b"b".to_vec().into(), b"7".to_vec().into())])
        .unwrap();
    import.finish().unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((id(7), 100)));
    assert_eq!(get(&store, 7, "a").as_deref(), Some("7"));
    assert_eq!(get(&store, 7, "g"), None);
    assert_eq!(
        store
            .commit(Some(id(7)), id(8), vec![set("a", "8")])
            .unwrap(),
        CommitOutcome::Added
    );
    assert_eq!(get(&store, 8, "a").as_deref(), Some("8"));
    assert_eq!(get(&store, 8, "b").as_deref(), Some("7"));
    assert_eq!(store.commit_height(&id(8)).unwrap(), Some(101));
}

#[test]
fn an_import_holding_the_store_is_built_on() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FlatStore::open(dir.path()).unwrap());
    store.commit(None, id(1), vec![set("g", "1")]).unwrap();
    // The session outlives the borrow it was begun from.
    let mut import = { store.begin_import_shared(&id(7), 100).unwrap() };
    import
        .chunk(vec![(b"b".to_vec().into(), b"7".to_vec().into())])
        .unwrap();
    import
        .chunk(vec![(b"a".to_vec().into(), b"7".to_vec().into())])
        .unwrap();
    assert!(!store.is_readable(&id(7)).unwrap());
    import.finish().unwrap();
    assert_eq!(store.historical_tip().unwrap(), Some((id(7), 100)));
    assert_eq!(get(&store, 7, "a").as_deref(), Some("7"));
    assert_eq!(get(&store, 7, "b").as_deref(), Some("7"));
    assert_eq!(get(&store, 7, "g"), None);
}

#[test]
fn an_import_dropped_unfinished_is_aborted() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    store.commit(None, id(1), vec![set("g", "1")]).unwrap();
    {
        let mut import = store.begin_import(&id(7), 100).unwrap();
        import
            .chunk(vec![(b"a".to_vec().into(), b"7".to_vec().into())])
            .unwrap();
    }
    // The store is as it was before the import, the pending part included.
    assert_eq!(store.historical_tip().unwrap(), None);
    assert!(!store.is_readable(&id(7)).unwrap());
    assert_eq!(get(&store, 1, "g").as_deref(), Some("1"));
    assert_eq!(get(&store, 1, "a"), None);
    assert_eq!(
        store
            .commit(Some(id(1)), id(2), vec![set("g", "2")])
            .unwrap(),
        CommitOutcome::Added
    );
}

/// A snapshot sync changing its target begins the new import before it drops
/// the old one.
#[test]
fn an_import_replaced_does_not_abort_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FlatStore::open(dir.path()).unwrap());
    let mut old = store.begin_import_shared(&id(7), 100).unwrap();
    old.chunk(vec![(Box::from(*b"old"), Box::from(*b"1"))])
        .unwrap();
    let mut new = store.begin_import_shared(&id(8), 200).unwrap();
    drop(old);
    new.chunk(vec![(Box::from(*b"new"), Box::from(*b"2"))])
        .unwrap();
    new.finish().unwrap();
    assert_eq!(
        store.get(&id(8), b"new").unwrap().as_deref(),
        Some(&b"2"[..])
    );
    assert_eq!(store.get(&id(8), b"old").unwrap(), None);
}

#[test]
fn an_import_over_a_history_hides_it() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = FlatStore::open(dir.path()).unwrap();
        store
            .commit(None, id(1), vec![set("a", "1"), set("b", "1")])
            .unwrap();
        store
            .commit(Some(id(1)), id(2), vec![set("c", "2")])
            .unwrap();
        store
            .commit(Some(id(2)), id(3), vec![set("a", "3")])
            .unwrap();
        // 1 and 2 (heights 0 and 1) go to history; 3 stays pending.
        store.confirm(2, &id(3)).unwrap();
        assert_eq!(store.historical_tip().unwrap(), Some((id(2), 1)));
        // The import need not be on the chain of the historical tip.
        let mut import = store.begin_import(&id(9), 10).unwrap();
        import
            .chunk(vec![(b"a".to_vec().into(), b"9".to_vec().into())])
            .unwrap();
        assert_eq!(import.finish().unwrap(), 10);
        wait_reclaimed(&store);
        assert_eq!(store.historical_tip().unwrap(), Some((id(9), 10)));
        assert_eq!(store.history_floor().unwrap(), 10);
        // The keys of the previous history the import does not have are
        // gone from it.
        assert_eq!(get(&store, 9, "a").as_deref(), Some("9"));
        assert_eq!(get(&store, 9, "b"), None);
        assert_eq!(get(&store, 9, "c"), None);
        for old in [1, 2, 3] {
            assert!(!store.is_readable(&id(old)).unwrap());
        }
        assert_eq!(
            store
                .commit(Some(id(9)), id(10), vec![set("b", "10")])
                .unwrap(),
            CommitOutcome::Added
        );
        // A commit on the previous history is not taken.
        assert_eq!(
            store.commit(Some(id(2)), id(11), vec![]).unwrap(),
            CommitOutcome::ParentMissing
        );
    }
    let store = FlatStore::open(dir.path()).unwrap();
    assert_eq!(store.history_floor().unwrap(), 10);
    for old in [1, 2, 3] {
        assert!(!store.is_readable(&id(old)).unwrap());
    }
    assert_eq!(get(&store, 10, "a").as_deref(), Some("9"));
    assert_eq!(get(&store, 10, "b").as_deref(), Some("10"));
    assert_eq!(get(&store, 10, "c"), None);
}

/// `first_in_range` against a scan of the whole state, on historical and
/// pending commits, with ranges that start between keys, on keys, and run
/// past the last one.
#[test]
fn first_in_range_matches_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    let k = |i: u32| -> Box<[u8]> {
        let b = i.wrapping_mul(2654435761u32).to_be_bytes();
        Box::from(&b[..1 + (i % 3) as usize])
    };
    let mut parent = None;
    for c in 1..=6u8 {
        let mut changes = vec![];
        for i in 0..200u32 {
            if (i + c as u32) % 5 == 0 {
                changes.push((k(i), None));
            } else if (i * c as u32) % 3 == 0 {
                changes.push((k(i), Some(Box::from([c, i as u8]))));
            }
        }
        changes.sort_by(|a, b| a.0.cmp(&b.0));
        changes.dedup_by(|a, b| a.0 == b.0);
        store.commit(parent, id(c), changes).unwrap();
        parent = Some(id(c));
    }
    store.confirm(3, &id(6)).unwrap();
    for c in 1..=6u8 {
        if !store.is_readable(&id(c)).unwrap() {
            continue;
        }
        let all = store.iter_prefix(&id(c), &[]).unwrap();
        for from in 0..=255u8 {
            for (from, to) in [
                (vec![from], Some(vec![from, 0x80])),
                (vec![from, 0x40], Some(vec![from.saturating_add(1)])),
                (vec![from], None),
            ] {
                let expect = all
                    .iter()
                    .find(|(key, _)| {
                        key.as_slice() >= from.as_slice()
                            && to.as_ref().map_or(true, |to| key < to)
                    })
                    .map(|(key, v)| {
                        (key.clone().into_boxed_slice(), v.clone())
                    });
                let got =
                    store.first_in_range(&id(c), &from, to.as_deref()).unwrap();
                assert_eq!(
                    got, expect,
                    "commit {} from {:?} to {:?}",
                    c, from, to
                );
            }
        }
    }
}

/// `range_iter` read to its end, in batches of several sizes, against a
/// scan of the whole state, on historical and pending commits.
#[test]
fn range_iter_matches_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let store = FlatStore::open(dir.path()).unwrap();
    let k = |i: u32| -> Box<[u8]> {
        let b = i.wrapping_mul(2654435761u32).to_be_bytes();
        Box::from(&b[..2 + (i % 3) as usize])
    };
    let mut parent = None;
    for c in 1..=6u8 {
        let mut changes = vec![];
        for i in 0..3000u32 {
            if (i + c as u32) % 5 == 0 {
                changes.push((k(i), None));
            } else if (i * c as u32) % 3 == 0 {
                changes.push((k(i), Some(Box::from([c, i as u8]))));
            }
        }
        changes.sort_by(|a, b| a.0.cmp(&b.0));
        changes.dedup_by(|a, b| a.0 == b.0);
        store.commit(parent, id(c), changes).unwrap();
        parent = Some(id(c));
    }
    store.confirm(3, &id(6)).unwrap();
    let (mut historical, mut pending) = (0, 0);
    for c in 1..=6u8 {
        if !store.is_readable(&id(c)).unwrap() {
            continue;
        }
        match c {
            1..=2 => historical += 1,
            _ => pending += 1,
        }
        let all = store.iter_prefix(&id(c), &[]).unwrap();
        assert!(all.len() > 500, "{} keys", all.len());
        for (from, to) in [
            (vec![], None),
            (vec![0x30], None),
            (vec![0x30, 0x41], Some(vec![0x90])),
            (vec![0x30, 0x41], Some(vec![0x30, 0x80])),
            (vec![0xff], None),
        ] {
            let expect: Vec<(Box<[u8]>, Box<[u8]>)> = all
                .iter()
                .filter(|(key, _)| {
                    key.as_slice() >= from.as_slice()
                        && to.as_ref().map_or(true, |to| key < to)
                })
                .map(|(key, v)| (key.clone().into_boxed_slice(), v.clone()))
                .collect();
            for limit in [1, 7, 4096, 100_000] {
                let mut iter =
                    store.range_iter(&id(c), &from, to.as_deref()).unwrap();
                let mut got = vec![];
                while let Some(batch) = iter.next_batch(limit).unwrap() {
                    assert!(!batch.is_empty() && batch.len() <= limit);
                    got.extend(batch);
                }
                assert!(
                    got == expect,
                    "commit {} from {:?} to {:?} limit {}: {} keys, {} expected",
                    c,
                    from,
                    to,
                    limit,
                    got.len(),
                    expect.len()
                );
            }
        }
    }
    assert!(historical > 0 && pending > 0, "{} {}", historical, pending);
}
