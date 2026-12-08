//! Scenario tests: each one is a situation that breaks a naive join.

use strata_core::{EntityKey, JoinOptions, ReadMode, Record, SpineRow, Timestamp};
use strata_query::{asof_join, asof_join_parallel, oracle::asof_join_bruteforce};

const ACME: EntityKey = EntityKey(1);
const BETA: EntityKey = EntityKey(2);

fn day(d: i64) -> Timestamp {
    Timestamp::from_days(d)
}

/// Run all three implementations and insist they agree.
fn join(spine: &[SpineRow], records: &[Record], opts: JoinOptions) -> Vec<Option<usize>> {
    let a = asof_join(spine, records, &opts);
    let b = asof_join_parallel(spine, records, &opts, 4);
    let c = asof_join_bruteforce(spine, records, &opts);
    assert_eq!(a, c, "sweep disagrees with oracle");
    assert_eq!(b, c, "parallel disagrees with oracle");
    a
}

/// Q3 revenue (event day 273) published day 301 as 100, restated day 335 as 97.
fn restated_revenue() -> Vec<Record> {
    vec![
        Record::new(ACME, day(273), day(301), 0), // 100.0
        Record::new(ACME, day(273), day(335), 1), // 97.0
    ]
}

#[test]
fn value_is_invisible_before_it_is_published() {
    let spine = [SpineRow::new(ACME, day(290))]; // after quarter end, before publication
    assert_eq!(
        join(&spine, &restated_revenue(), JoinOptions::point_in_time()),
        vec![None]
    );
}

#[test]
fn restatement_is_invisible_until_it_is_published() {
    let spine = [
        SpineRow::new(ACME, day(319)), // between publication and restatement
        SpineRow::new(ACME, day(336)), // after restatement
    ];
    assert_eq!(
        join(&spine, &restated_revenue(), JoinOptions::point_in_time()),
        vec![Some(0), Some(1)]
    );
}

#[test]
fn latest_mode_leaks_the_restatement_and_is_flagged_unsafe() {
    let spine = [SpineRow::new(ACME, day(319))];
    let opts = JoinOptions::point_in_time().with_mode(ReadMode::Latest);
    assert!(!opts.mode.is_training_safe_at(day(319)));
    // Latest returns the restated 97.0 at a time nobody knew it yet.
    assert_eq!(join(&spine, &restated_revenue(), opts), vec![Some(1)]);
}

#[test]
fn as_of_knowledge_reproduces_a_past_belief() {
    // "On day 320, what did we believe Q3 revenue was?" asked about day 400.
    let spine = [SpineRow::new(ACME, day(400))];
    let opts = JoinOptions::point_in_time().with_mode(ReadMode::AsOfKnowledge(day(320)));
    assert_eq!(join(&spine, &restated_revenue(), opts), vec![Some(0)]);
    assert!(opts.mode.is_training_safe_at(day(400)));
}

#[test]
fn as_of_knowledge_leaks_for_rows_before_the_cutoff() {
    // Asked about day 290 with a day-320 cutoff: returns a value published on
    // day 301, after the row's own time. Correct for the question, unsafe for
    // training, and flagged as such.
    let spine = [SpineRow::new(ACME, day(290))];
    let opts = JoinOptions::point_in_time().with_mode(ReadMode::AsOfKnowledge(day(320)));
    assert_eq!(join(&spine, &restated_revenue(), opts), vec![Some(0)]);
    assert!(!opts.mode.is_training_safe_at(day(290)));
}

#[test]
fn later_event_beats_earlier_event() {
    let records = vec![
        Record::new(ACME, day(10), day(10), 0),
        Record::new(ACME, day(20), day(20), 1),
    ];
    let spine = [SpineRow::new(ACME, day(15)), SpineRow::new(ACME, day(25))];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(0), Some(1)]
    );
}

#[test]
fn late_arriving_older_event_does_not_replace_a_newer_one() {
    // Day-20 event known on day 20; a day-15 event arrives late on day 30.
    let records = vec![
        Record::new(ACME, day(20), day(20), 0),
        Record::new(ACME, day(15), day(30), 1),
    ];
    let spine = [SpineRow::new(ACME, day(31))];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(0)]
    );
}

#[test]
fn tombstone_hides_the_value_from_then_on() {
    let mut deleted = Record::new(ACME, day(10), day(50), 1);
    deleted.tombstone = true;
    let records = vec![Record::new(ACME, day(10), day(10), 0), deleted];
    let spine = [SpineRow::new(ACME, day(40)), SpineRow::new(ACME, day(60))];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(0), None]
    );
}

#[test]
fn ttl_drops_stale_values() {
    let records = vec![Record::new(ACME, day(10), day(10), 0)];
    let spine = [SpineRow::new(ACME, day(15)), SpineRow::new(ACME, day(45))];
    let opts = JoinOptions::point_in_time().with_ttl_micros(30 * Timestamp::MICROS_PER_DAY);
    assert_eq!(join(&spine, &records, opts), vec![Some(0), None]);
}

#[test]
fn strict_excludes_data_at_the_same_instant() {
    let records = vec![Record::new(ACME, day(10), day(10), 0)];
    let spine = [SpineRow::new(ACME, day(10))];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(0)]
    );
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time().strict()),
        vec![None]
    );
}

#[test]
fn entities_never_mix_and_spine_order_is_kept() {
    let records = vec![
        Record::new(BETA, day(1), day(1), 0),
        Record::new(ACME, day(2), day(2), 1),
    ];
    let spine = [
        SpineRow::new(BETA, day(5)),
        SpineRow::new(EntityKey(99), day(5)), // unknown entity
        SpineRow::new(ACME, day(5)),
        SpineRow::new(ACME, day(1)),
    ];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(0), None, Some(1), None]
    );
}

#[test]
fn identical_versions_resolve_to_the_later_write() {
    let records = vec![
        Record::new(ACME, day(10), day(10), 0),
        Record::new(ACME, day(10), day(10), 1),
    ];
    let spine = [SpineRow::new(ACME, day(10))];
    assert_eq!(
        join(&spine, &records, JoinOptions::point_in_time()),
        vec![Some(1)]
    );
}

#[test]
fn empty_inputs() {
    assert!(join(&[], &[], JoinOptions::point_in_time()).is_empty());
    let spine = [SpineRow::new(ACME, day(1))];
    assert_eq!(join(&spine, &[], JoinOptions::point_in_time()), vec![None]);
}
