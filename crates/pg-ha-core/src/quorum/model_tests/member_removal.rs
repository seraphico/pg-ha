//! Model proof for member removal: removing a node from the Raft membership
//! never writes `/sync`. A node that is being removed is seen by the quorum
//! executor as `nosync` (the drain overlay) and leaves `V` through the same
//! planner steps and mark gate as any `nosync` node; the membership change
//! runs after that. The existing models already cover that input
//! (`Reconfig { excluded }`, see `executor_model.rs`).
//!
//! The mutation here is the removal that edits `/sync` itself: it takes the
//! node out of `V` and sets `q = |V'| - n` at once. The model must find an
//! acknowledged commit that sits on `q + 1` or more voters of the new `V`
//! only partly, or an SI-1 violation.
use super::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};

fn removing(remove_without_drain: bool) -> Fixes {
    Fixes {
        remove_without_drain,
        ..Fixes::default()
    }
}

fn run_removal(
    fix: Fixes,
    standbys: usize,
    n0: usize,
    actions: &[Action],
) -> Result<Stats, String> {
    let mut w = World::new(standbys, n0, true);
    w.fix = fix;
    for (k, a) in actions.iter().enumerate() {
        w.apply(a).map_err(|e| format!("step {k} {a:?}: {e}"))?;
    }
    Ok(w.stats)
}

fn with_removals() -> impl Strategy<Value = Action> {
    prop_oneof![
        12 => action_strategy(),
        3 => any::<usize>().prop_map(Action::RemoveNow),
    ]
}

/// A deterministic three-voter script: the commit sits on the leader and one
/// voter only, which is all `ANY 1 (V)` needs to acknowledge it; the removal
/// then takes exactly that voter out of `V` and lowers `q` behind the mark
/// gate's back.
fn script() -> Vec<Action> {
    vec![
        Action::Commit(1),
        Action::Advance(1, 1),
        Action::RemoveNow(1),
    ]
}

#[test]
fn mutation_removal_that_edits_sync_itself_is_caught() {
    let err = run_removal(removing(true), 3, 1, &script()).unwrap_err();
    assert!(
        err.contains("invariant I violated") || err.contains("SI-1 violated"),
        "{err}"
    );
    // Control: without the mutation `RemoveNow` does nothing, and the same
    // script is fine.
    assert!(run_removal(removing(false), 3, 1, &script()).is_ok());
    // Random histories find it too.
    let mut runner = TestRunner::new(Config {
        cases: 2000,
        failure_persistence: None,
        ..Config::default()
    });
    let found = runner.run(
        &(
            2usize..6,
            1usize..4,
            prop::collection::vec(with_removals(), 5..60),
        ),
        |(s, n0, actions)| {
            run_removal(removing(true), s, n0, &actions)
                .map(|_| ())
                .map_err(TestCaseError::fail)
        },
    );
    assert!(
        found.is_err(),
        "the removal that edits /sync survived the model"
    );
}

/// Without the mutation the same histories, `RemoveNow` included, break
/// nothing: the action is not part of the real removal.
#[test]
fn without_the_mutation_removals_change_nothing_in_the_model() {
    let mut runner = TestRunner::new(Config {
        cases: 500,
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(
            &(
                2usize..6,
                1usize..4,
                prop::collection::vec(with_removals(), 5..60),
            ),
            |(s, n0, actions)| {
                run_removal(removing(false), s, n0, &actions)
                    .map(|_| ())
                    .map_err(TestCaseError::fail)
            },
        )
        .unwrap();
}
