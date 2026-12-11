use super::*;

const MIB: usize = 1024 * 1024;

fn search(index: &TextIndex, mode: TextMode, q: &str) -> Vec<TextHit> {
    index
        .search(
            &TextQuery {
                mode,
                text: q.into(),
            },
            10,
            |_| true,
            || Ok(()),
        )
        .unwrap()
}

fn ids(rows: &[TextHit]) -> Vec<&str> {
    rows.iter().map(|h| h.id.as_str()).collect()
}

#[test]
fn positions_unicode_exact_identifiers_filters_and_bm25() {
    let mut index = TextIndex::new(4 * MIB);
    index
        .upsert("a", "Café bleu bleu", &["SKU/Ab-99".into()])
        .unwrap();
    index
        .upsert("b", "un café très bleu", &["SKU/AB-99".into()])
        .unwrap();
    index.upsert("c", "カメラ livraison rapide", &[]).unwrap();
    assert_eq!(ids(&search(&index, TextMode::Phrase, "cafe BLEU")), ["a"]);
    assert_eq!(ids(&search(&index, TextMode::Phrase, "bleu bleu")), ["a"]);
    assert_eq!(
        ids(&search(&index, TextMode::Phrase, "bleu bleu bleu")),
        Vec::<&str>::new()
    );
    assert_eq!(ids(&search(&index, TextMode::Terms, "bleu")), ["a", "b"]);
    assert_eq!(
        ids(&search(&index, TextMode::All, "bleu rapide")),
        Vec::<&str>::new()
    );
    assert_eq!(
        ids(&search(&index, TextMode::Identifier, "SKU/Ab-99")),
        ["a"]
    );
    assert_eq!(
        ids(&search(&index, TextMode::Identifier, "sku/ab-99")),
        Vec::<&str>::new()
    );
    assert_eq!(ids(&search(&index, TextMode::Prefix, "livr")), ["c"]);
    assert_eq!(ids(&search(&index, TextMode::Terms, "カメラ")), ["c"]);
    let filtered = index
        .search(
            &TextQuery {
                mode: TextMode::Terms,
                text: "bleu".into(),
            },
            1,
            |id| id != "a",
            || Ok(()),
        )
        .unwrap();
    assert_eq!(ids(&filtered), ["b"]);
    let h = &search(&index, TextMode::Terms, "bleu")[0];
    let expected = (1.0_f64 + (3.0 - 2.0 + 0.5) / (2.0 + 0.5)).ln() * 2.0 * 2.2
        / (2.0 + 1.2 * (0.25 + 0.75 * 3.0 / (10.0 / 3.0)));
    assert!((h.score - expected).abs() < 1e-10);
    index.verify().unwrap();
}

#[test]
fn replace_delete_and_refused_replacement_preserve_consistent_indexes() {
    let mut index = TextIndex::new(200_000);
    index.upsert("a", "old", &["Sku1".into()]).unwrap();
    let charge = index.memory_bytes();
    assert!(matches!(
        index.upsert("a", &"long ".repeat(1000), &[]),
        Err(Error::Overloaded)
    ));
    assert_eq!(charge, index.memory_bytes());
    assert_eq!(ids(&search(&index, TextMode::Terms, "old")), ["a"]);
    index.upsert("a", "new", &["Sku2".into()]).unwrap();
    assert!(search(&index, TextMode::Terms, "old").is_empty());
    assert!(search(&index, TextMode::Identifier, "Sku1").is_empty());
    assert_eq!(ids(&search(&index, TextMode::Identifier, "Sku2")), ["a"]);
    assert!(index.remove("a"));
    assert!(!index.remove("a"));
    assert_eq!(index.memory_bytes(), 0);
    index.verify().unwrap();
}

#[test]
fn shared_document_key_survives_identifier_alias_replacement() {
    let mut index = TextIndex::new(MIB);
    index.upsert("source", "alias", &["target".into()]).unwrap();
    index.upsert("target", "record", &[]).unwrap();
    assert_eq!(
        ids(&search(&index, TextMode::Identifier, "target")),
        ["source", "target"]
    );
    index.verify().unwrap();
    assert!(index.remove("target"));
    assert_eq!(
        ids(&search(&index, TextMode::Identifier, "target")),
        ["source"]
    );
    index.upsert("target", "replacement", &[]).unwrap();
    index.upsert("source", "new alias", &[]).unwrap();
    assert_eq!(
        ids(&search(&index, TextMode::Identifier, "target")),
        ["target"]
    );
    index.verify().unwrap();
    assert!(index.remove("source"));
    assert!(index.remove("target"));
    assert_eq!(index.memory_bytes(), 0);
    index.verify().unwrap();
}

#[test]
fn query_bounds_fail_closed_and_check_execution_throughout_common_postings() {
    let mut index = TextIndex::new(4 * MIB);
    for i in 0..90 {
        index
            .upsert(&i.to_string(), &format!("common prefix{i}"), &[])
            .unwrap();
    }
    let q = TextQuery {
        mode: TextMode::Terms,
        text: "common".into(),
    };
    let mut calls = 0;
    let result = index.search(
        &q,
        1,
        |_| true,
        || {
            calls += 1;
            if calls == 3 {
                Err(Error::Unauthorized)
            } else {
                Ok(())
            }
        },
    );
    assert!(matches!(result, Err(Error::Unauthorized)));
    assert!(matches!(
        index.search(
            &TextQuery {
                mode: TextMode::Prefix,
                text: "prefix".into()
            },
            1,
            |_| true,
            || Ok(())
        ),
        Err(Error::Overloaded)
    ));
    assert!(matches!(
        index.search(&q, 257, |_| true, || Ok(())),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        index.verify_checked(|| Err(Error::Unauthorized)),
        Err(Error::Unauthorized)
    ));
    index.verify().unwrap();
}

#[test]
fn verification_detects_missing_positions_and_orphan_postings() {
    let mut index = TextIndex::new(MIB);
    index.upsert("a", "a b a", &[]).unwrap();
    index.verify().unwrap();
    index
        .postings
        .get_mut("a")
        .unwrap()
        .insert(0, vec![0, 0].into());
    assert!(matches!(index.verify(), Err(Error::Layout(_))));
    index
        .postings
        .get_mut("a")
        .unwrap()
        .insert(0, vec![0, 2].into());
    index.exact.entry("ghost".into()).or_default().insert(1, ());
    assert!(matches!(index.verify(), Err(Error::Layout(_))));
}

#[test]
fn duplicate_reverse_alias_cannot_hide_orphan_posting() {
    let mut index = TextIndex::new(MIB);
    index.upsert("a", "text", &["alias".into()]).unwrap();
    let doc = index.docs.get_mut(&0).unwrap();
    doc.identifiers[1] = Arc::clone(&doc.identifiers[0]);
    assert!(matches!(index.verify(), Err(Error::Layout(_))));
}

#[test]
fn every_alias_collision_in_a_small_index_preserves_consistency() {
    let keys = ["a", "b", "c"];
    for id in keys {
        for old in keys {
            for replacement in keys {
                let mut index = TextIndex::new(MIB);
                for owner in keys {
                    index.upsert(owner, "first", &[old.into()]).unwrap();
                }
                index
                    .upsert(id, "second", &[replacement.into(), replacement.into()])
                    .unwrap();
                for query in keys {
                    let expected: Vec<_> = keys
                        .into_iter()
                        .filter(|&owner| {
                            let alias = if owner == id { replacement } else { old };
                            owner == query || alias == query
                        })
                        .collect();
                    assert_eq!(ids(&search(&index, TextMode::Identifier, query)), expected);
                }
                index.verify().unwrap();
                index.remove(id);
                index.verify().unwrap();
            }
        }
    }
}

#[test]
fn phrase_membership_matches_token_windows_exhaustively() {
    let words = ["a", "b", "c"];
    let sequences = |min, max| {
        (min..=max).flat_map(|length| {
            (0..3usize.pow(length)).map(move |mut digits| {
                (0..length)
                    .map(|_| {
                        let word = words[digits % words.len()];
                        digits /= words.len();
                        word
                    })
                    .collect::<Vec<_>>()
            })
        })
    };
    let documents: Vec<_> = sequences(0, 5).collect();
    let mut index = TextIndex::new(MIB);
    for (id, tokens) in documents.iter().enumerate() {
        index
            .upsert(&id.to_string(), &tokens.join(" "), &[])
            .unwrap();
    }
    let mut comparisons = 0;
    for phrase in sequences(1, 4) {
        let query = TextQuery {
            text: phrase.join(" "),
            mode: TextMode::Phrase,
        };
        let expected: BTreeSet<_> = documents
            .iter()
            .enumerate()
            .filter(|(_, tokens)| tokens.windows(phrase.len()).any(|window| window == phrase))
            .map(|(id, _)| id)
            .collect();
        let hits: Vec<_> = (0..2)
            .flat_map(|parity| {
                index
                    .search(
                        &query,
                        256,
                        |id| id.parse::<usize>().unwrap() % 2 == parity,
                        || Ok(()),
                    )
                    .unwrap()
            })
            .collect();
        assert_eq!(
            hits.iter()
                .map(|h| h.id.parse::<usize>().unwrap())
                .collect::<BTreeSet<_>>(),
            expected,
            "phrase {phrase:?}"
        );
        assert_eq!(hits.len(), expected.len());
        comparisons += documents.len();
    }
    assert_eq!(comparisons, 43_680);
}

#[test]
fn incremental_stream_matches_clean_rebuild_after_updates_and_deletes() {
    let mut index = TextIndex::new(8 * MIB);
    let mut state = BTreeMap::new();
    for t in 0..140usize {
        let id = format!("doc-{:02}", t * 13 % 31);
        if t % 5 == 0 {
            index.remove(&id);
            state.remove(&id);
        } else {
            let text = format!("tok{} tok{} tok{}", t % 11, t % 7, t % 11);
            let aliases = vec![format!("sku-{}", t % 13)];
            index.upsert(&id, &text, &aliases).unwrap();
            state.insert(id, (text, aliases));
        }
    }
    let mut fresh = TextIndex::new(8 * MIB);
    for (id, (text, aliases)) in state {
        fresh.upsert(&id, &text, &aliases).unwrap();
    }
    for (mode, q) in [
        (TextMode::Terms, "tok1 tok3"),
        (TextMode::All, "tok3 tok6"),
        (TextMode::Phrase, "tok2 tok2"),
        (TextMode::Identifier, "sku-3"),
        (TextMode::Prefix, "tok"),
    ] {
        assert_eq!(search(&index, mode, q), search(&fresh, mode, q));
    }
    fresh.verify().unwrap();
    index.verify().unwrap();
}

#[test]
fn scratch_and_cancelled_build_fail_before_publication() {
    let mut index = TextIndex::new(2 * MIB);
    index.upsert("a", "old", &[]).unwrap();
    let query = TextQuery {
        mode: TextMode::Terms,
        text: "old".into(),
    };
    let charge = query.scratch_bytes(10).unwrap();
    assert!(
        index
            .search_bounded(
                &query,
                10,
                charge - 1,
                1,
                |_| panic!("budget must precede the scan"),
                || Ok(())
            )
            .is_err()
    );
    assert_eq!(
        index
            .search_bounded(&query, 10, charge, 1, |_| true, || Ok(()))
            .unwrap()
            .len(),
        1
    );
    let mut checks = 0;
    let err = index.upsert_checked("a", "new", &[], || {
        checks += 1;
        if checks >= 2 {
            Err(Error::Unauthorized)
        } else {
            Ok(())
        }
    });
    assert!(matches!(err, Err(Error::Unauthorized)));
    assert_eq!(ids(&search(&index, TextMode::Terms, "old")), ["a"]);
}

#[test]
fn missing_required_token_revalidates_authority_before_an_empty_reply() {
    let mut index = TextIndex::new(MIB);
    index.upsert("a", "first second", &[]).unwrap();
    for mode in [TextMode::All, TextMode::Phrase] {
        for text in [
            "missing",
            "missing first",
            "first missing second",
            "first second missing",
        ] {
            let query = TextQuery {
                mode,
                text: text.into(),
            };
            let mut checks = 0;
            assert!(matches!(
                index.search(
                    &query,
                    2,
                    |_| panic!("no candidates"),
                    || {
                        checks += 1;
                        if checks > 1 {
                            Err(Error::Forbidden)
                        } else {
                            Ok(())
                        }
                    }
                ),
                Err(Error::Forbidden)
            ));
            assert_eq!(checks, 2);
        }
    }
}

#[test]
fn visit_budget_bounds_lexical_and_exact_identifier_postings() {
    let mut index = TextIndex::new(MIB);
    index.upsert("a", "connector", &["CATALOG".into()]).unwrap();
    index.upsert("b", "connector", &["CATALOG".into()]).unwrap();
    for (mode, text) in [
        (TextMode::Terms, "connector"),
        (TextMode::Identifier, "CATALOG"),
    ] {
        let query = TextQuery {
            mode,
            text: text.into(),
        };
        assert!(matches!(
            index.search_bounded(&query, 1, MIB, 1, |id| id == "b", || Ok(())),
            Err(Error::Overloaded)
        ));
        assert_eq!(
            ids(&index
                .search_bounded(&query, 1, MIB, 2, |id| id == "b", || Ok(()))
                .unwrap()),
            ["b"]
        );
    }
}

#[test]
fn phrases_and_required_terms_visit_the_shortest_posting_list() {
    let mut index = TextIndex::new(MIB);
    for i in 0..64 {
        index.upsert(&i.to_string(), "common text", &[]).unwrap();
    }
    index.upsert("one", "rare common", &[]).unwrap();
    for mode in [TextMode::All, TextMode::Phrase] {
        let query = TextQuery {
            mode,
            text: "rare common".into(),
        };
        assert_eq!(
            ids(&index
                .search_bounded(&query, 1, MIB, 1, |_| true, || Ok(()))
                .unwrap()),
            ["one"]
        );
    }
    index.verify().unwrap();
}
