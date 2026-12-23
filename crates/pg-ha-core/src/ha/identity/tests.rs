use super::*;

const ALL_IDENTITIES: [PgIdentity; 5] = [
    PgIdentity::Primary,
    PgIdentity::ManagedStandby,
    PgIdentity::UnmanagedRecovery,
    PgIdentity::Unknown {
        has_standby_signal: false,
    },
    PgIdentity::Unknown {
        has_standby_signal: true,
    },
];

#[test]
fn classify_covers_every_observation() {
    use PgIdentity::*;
    assert_eq!(PgIdentity::classify(Some(false), false), Primary);
    assert_eq!(PgIdentity::classify(Some(false), true), Primary);
    assert_eq!(PgIdentity::classify(Some(true), true), ManagedStandby);
    assert_eq!(PgIdentity::classify(Some(true), false), UnmanagedRecovery);
    assert_eq!(
        PgIdentity::classify(None, false),
        Unknown {
            has_standby_signal: false
        }
    );
    assert_eq!(
        PgIdentity::classify(None, true),
        Unknown {
            has_standby_signal: true
        }
    );
}

#[test]
fn standby_signal_never_overrides_observation() {
    // A file on disk says how the server will start, not what it is now.
    assert_eq!(PgIdentity::classify(Some(false), true), PgIdentity::Primary);
}

#[test]
fn leader_table() {
    use LeaderAction::*;
    assert_eq!(leader_action(PgIdentity::Primary), Hold);
    assert_eq!(leader_action(PgIdentity::ManagedStandby), Promote);
    assert_eq!(leader_action(PgIdentity::UnmanagedRecovery), Relinquish);
    for s in [false, true] {
        assert_eq!(
            leader_action(PgIdentity::Unknown {
                has_standby_signal: s
            }),
            Wait
        );
    }
}

#[test]
fn only_a_managed_standby_is_ever_promoted() {
    for id in ALL_IDENTITIES {
        let promotes = leader_action(id) == LeaderAction::Promote;
        assert_eq!(promotes, id == PgIdentity::ManagedStandby, "{id:?}");
    }
}

const UNKNOWN_NO_SIGNAL: PgIdentity = PgIdentity::Unknown {
    has_standby_signal: false,
};
const UNKNOWN_SIGNAL: PgIdentity = PgIdentity::Unknown {
    has_standby_signal: true,
};

#[test]
fn follower_table() {
    use FollowerAction::*;
    // (identity, stop_pending, marker, expected)
    let table = [
        (PgIdentity::Primary, false, false, Rejoin),
        (PgIdentity::Primary, false, true, Rejoin),
        (PgIdentity::Primary, true, false, Rejoin),
        (PgIdentity::Primary, true, true, Rejoin),
        (PgIdentity::ManagedStandby, false, false, Follow),
        (PgIdentity::ManagedStandby, false, true, RewindCheck),
        (PgIdentity::ManagedStandby, true, false, Follow),
        (PgIdentity::ManagedStandby, true, true, RewindCheck),
        (PgIdentity::UnmanagedRecovery, false, false, HandOff),
        (PgIdentity::UnmanagedRecovery, false, true, HandOff),
        (PgIdentity::UnmanagedRecovery, true, false, HandOff),
        (PgIdentity::UnmanagedRecovery, true, true, HandOff),
        (UNKNOWN_NO_SIGNAL, false, false, Fence),
        (UNKNOWN_NO_SIGNAL, false, true, Fence),
        (UNKNOWN_NO_SIGNAL, true, false, Fence),
        (UNKNOWN_NO_SIGNAL, true, true, Fence),
        (UNKNOWN_SIGNAL, false, false, Wait),
        (UNKNOWN_SIGNAL, false, true, Wait),
        (UNKNOWN_SIGNAL, true, false, Fence),
        (UNKNOWN_SIGNAL, true, true, Fence),
    ];
    assert_eq!(table.len(), ALL_IDENTITIES.len() * 4);
    for (id, pending, marker, expected) in table {
        assert_eq!(
            follower_action(id, pending, marker),
            expected,
            "{id:?} {pending} {marker}"
        );
    }
}

#[test]
fn marker_only_turns_follow_into_rewind_check() {
    for id in ALL_IDENTITIES {
        for pending in [false, true] {
            let without = follower_action(id, pending, false);
            let with = follower_action(id, pending, true);
            if id == PgIdentity::ManagedStandby {
                assert_eq!(
                    (without, with),
                    (FollowerAction::Follow, FollowerAction::RewindCheck)
                );
            } else {
                assert_eq!(without, with, "{id:?} {pending}");
                assert_ne!(with, FollowerAction::RewindCheck, "{id:?} {pending}");
            }
        }
    }
}

#[test]
fn unmanaged_recovery_is_never_rewound_or_campaigned() {
    let id = PgIdentity::UnmanagedRecovery;
    for s in [false, true] {
        for marker in [false, true] {
            let action = follower_action(id, s, marker);
            assert_ne!(action, FollowerAction::Rejoin);
            assert_ne!(action, FollowerAction::RewindCheck);
        }
        assert_eq!(election_stance(id, s), ElectionStance::StandAside);
    }
    assert_ne!(leader_action(id), LeaderAction::Promote);
}

#[test]
fn election_table() {
    use ElectionStance::*;
    let table = [
        (PgIdentity::Primary, false, Participate),
        (PgIdentity::Primary, true, Fence),
        (PgIdentity::ManagedStandby, false, Participate),
        (PgIdentity::ManagedStandby, true, Participate),
        (PgIdentity::UnmanagedRecovery, false, StandAside),
        (PgIdentity::UnmanagedRecovery, true, StandAside),
        (UNKNOWN_NO_SIGNAL, false, Wait),
        (UNKNOWN_NO_SIGNAL, true, Fence),
        (UNKNOWN_SIGNAL, false, Wait),
        (UNKNOWN_SIGNAL, true, Fence),
    ];
    assert_eq!(table.len(), ALL_IDENTITIES.len() * 2);
    for (id, pending, expected) in table {
        assert_eq!(election_stance(id, pending), expected, "{id:?} {pending}");
    }
}

#[test]
fn stop_pending_only_changes_unknown_and_primary_election() {
    for id in ALL_IDENTITIES {
        for marker in [false, true] {
            let follower_changes =
                follower_action(id, false, marker) != follower_action(id, true, marker);
            assert_eq!(
                follower_changes,
                matches!(id, PgIdentity::Unknown { .. })
                    && follower_action(id, false, marker) != FollowerAction::Fence,
                "{id:?} {marker}"
            );
            if follower_changes {
                assert_eq!(
                    follower_action(id, true, marker),
                    FollowerAction::Fence,
                    "{id:?} {marker}"
                );
            }
        }
        let election_changes = election_stance(id, false) != election_stance(id, true);
        assert_eq!(
            election_changes,
            matches!(id, PgIdentity::Unknown { .. } | PgIdentity::Primary),
            "{id:?}"
        );
        if election_changes {
            assert_eq!(election_stance(id, true), ElectionStance::Fence, "{id:?}");
        }
    }
}

#[test]
fn unknown_with_stop_pending_is_always_fenced() {
    for s in [false, true] {
        let id = PgIdentity::Unknown {
            has_standby_signal: s,
        };
        for marker in [false, true] {
            assert_eq!(
                follower_action(id, true, marker),
                FollowerAction::Fence,
                "{id:?}"
            );
        }
        assert_eq!(election_stance(id, true), ElectionStance::Fence, "{id:?}");
    }
}

#[test]
fn shutdown_needs_fence_table() {
    for id in ALL_IDENTITIES {
        let expected = match id {
            PgIdentity::Primary | PgIdentity::Unknown { .. } => true,
            PgIdentity::ManagedStandby | PgIdentity::UnmanagedRecovery => false,
        };
        assert_eq!(shutdown_needs_fence(id), expected, "{id:?}");
    }
    assert!(shutdown_needs_fence(PgIdentity::Primary));
    assert!(shutdown_needs_fence(UNKNOWN_NO_SIGNAL));
    assert!(shutdown_needs_fence(UNKNOWN_SIGNAL));
    assert!(!shutdown_needs_fence(PgIdentity::ManagedStandby));
    assert!(!shutdown_needs_fence(PgIdentity::UnmanagedRecovery));
}

#[test]
fn shutdown_may_leave_running_table() {
    for id in ALL_IDENTITIES {
        assert!(!shutdown_may_leave_running(id, true), "lock holder {id:?}");
        assert_eq!(
            shutdown_may_leave_running(id, false),
            id == PgIdentity::ManagedStandby,
            "{id:?}"
        );
    }
    assert!(!shutdown_may_leave_running(
        PgIdentity::UnmanagedRecovery,
        false
    ));
}

#[test]
fn start_marker_table() {
    let table = [
        (Some("in production"), true),
        (Some("shut down"), true),
        (Some("shutting down"), true),
        (Some("in crash recovery"), true),
        (Some("starting up"), true),
        (Some("shut down in recovery"), false),
        (Some("in archive recovery"), false),
        (Some("something else"), true),
        (None, true),
    ];
    for (state, expected) in table {
        assert_eq!(last_ran_as_primary(state), expected, "{state:?}");
    }
    // Compared after trim().
    assert!(!last_ran_as_primary(Some("  in archive recovery ")));
}

#[test]
fn only_standby_states_skip_the_marker() {
    // Every DBState value PostgreSQL 16 prints (pg_controldata.c dbState()).
    let all = [
        "starting up",
        "shut down",
        "shut down in recovery",
        "shutting down",
        "in crash recovery",
        "in archive recovery",
        "in production",
        "unrecognized status code",
    ];
    let skipped: Vec<&str> = all
        .into_iter()
        .filter(|s| !last_ran_as_primary(Some(s)))
        .collect();
    assert_eq!(skipped, ["shut down in recovery", "in archive recovery"]);
}

#[test]
fn standby_start_upstream_table() {
    let leader_url = "host=node1 port=5432";
    let table = [
        (None, Some(leader_url), None),
        (Some("self"), Some("host=self port=5432"), None),
        (Some("node1"), None, None),
        (Some("node1"), Some(""), None),
        (Some("node1"), Some("port=5432"), None),
        (Some("node1"), Some(leader_url), Some(leader_url)),
    ];
    for (leader, url, expected) in table {
        assert_eq!(
            standby_start_upstream(leader, "self", url),
            expected,
            "{leader:?} {url:?}"
        );
    }
}

#[test]
fn reconcile_only_lowers_primary_and_labels_a_managed_standby() {
    let roles = [
        MemberRole::Primary,
        MemberRole::Replica,
        MemberRole::StandbyLeader,
        MemberRole::Uninitialized,
    ];
    for role in roles {
        for id in ALL_IDENTITIES {
            let got = reconcile_role(role.clone(), id);
            let in_recovery = matches!(
                id,
                PgIdentity::ManagedStandby | PgIdentity::UnmanagedRecovery
            );
            if (role == MemberRole::Primary && in_recovery)
                || (role == MemberRole::Uninitialized && id == PgIdentity::ManagedStandby)
            {
                assert_eq!(got, MemberRole::Replica, "{role:?} {id:?}");
            } else {
                assert_eq!(got, role, "{role:?} {id:?}");
            }
            // Reconciliation never manufactures a primary.
            if role != MemberRole::Primary {
                assert_ne!(got, MemberRole::Primary);
            }
        }
    }
}

#[test]
fn an_uninitialized_role_becomes_replica_only_for_a_managed_standby() {
    let table = [
        (PgIdentity::ManagedStandby, MemberRole::Replica),
        (PgIdentity::UnmanagedRecovery, MemberRole::Uninitialized),
        (PgIdentity::Primary, MemberRole::Uninitialized),
        (
            PgIdentity::Unknown {
                has_standby_signal: true,
            },
            MemberRole::Uninitialized,
        ),
        (
            PgIdentity::Unknown {
                has_standby_signal: false,
            },
            MemberRole::Uninitialized,
        ),
    ];
    for (id, expected) in table {
        assert_eq!(
            reconcile_role(MemberRole::Uninitialized, id),
            expected,
            "{id:?}"
        );
    }
}
#[test]
fn watchdog_is_disarmed_only_when_postgres_cannot_write() {
    use WatchdogAction::*;
    let rec = [None, Some(false), Some(true)];
    for running in [false, true] {
        for in_recovery in rec {
            for paused in [false, true] {
                for lease in [false, true] {
                    let action = watchdog_action(running, in_recovery, paused, lease);
                    let may_write = running && in_recovery != Some(true);
                    let expected = match (may_write, paused, lease) {
                        (false, _, _) => Disarm,
                        (true, true, _) => Disarm,
                        (true, false, true) => Pet,
                        (true, false, false) => Hold,
                    };
                    assert_eq!(
                        action, expected,
                        "{running} {in_recovery:?} {paused} {lease}"
                    );
                    // Never petted without a valid lease.
                    assert!(action != Pet || lease);
                }
            }
        }
    }
}

#[test]
fn advertised_state_table() {
    for id in ALL_IDENTITIES {
        assert_eq!(
            advertised_state(false, PgState::Running, id),
            MemberState::Stopped
        );
        assert_eq!(
            advertised_state(false, PgState::Crashed, id),
            MemberState::Crashed
        );
        let expected = match id {
            PgIdentity::Primary | PgIdentity::ManagedStandby => MemberState::Running,
            _ => MemberState::Unknown,
        };
        // The in-memory PgState does not matter while the process runs:
        // after an agent restart it is still `Unknown`.
        for pg_state in [PgState::Unknown, PgState::Running, PgState::Stopped] {
            assert_eq!(advertised_state(true, pg_state, id), expected, "{id:?}");
        }
    }
}

// D6 election rules live in `ha::lineage`.

fn member_tl(name: &str, timeline: Option<u64>) -> crate::cluster::Member {
    crate::cluster::Member {
        name: name.to_string(),
        conn_url: String::new(),
        api_url: String::new(),
        state: MemberState::Running,
        role: MemberRole::Replica,
        wal_position: None,
        timeline,
        tags: Default::default(),
        version: None,
        rewind_check: false,
        lineage: None,
        watchdog_failed: false,
        node_id: None,
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

#[test]
fn honour_designated_candidate_table() {
    let table = [
        (true, None, true),
        (true, Some(true), true),
        (true, Some(false), true),
        (false, None, true),
        (false, Some(true), true),
        (false, Some(false), false),
    ];
    for (is_self, may, expected) in table {
        assert_eq!(
            honour_designated_candidate(is_self, may),
            expected,
            "{is_self} {may:?}"
        );
    }
}

// ─── D4 / D5: rewind check, source readiness, rewind hold ───

fn dcs_member(state: MemberState, role: MemberRole) -> crate::cluster::Member {
    crate::cluster::Member {
        state,
        role,
        ..member_tl("node1", Some(1))
    }
}

/// The 7 DCS situations of the plan's readiness table, with whether the
/// DCS part says ready.
fn dcs_cases() -> Vec<(
    &'static str,
    Option<&'static str>,
    Option<crate::cluster::Member>,
    bool,
)> {
    vec![
        (
            "no lock holder",
            None,
            Some(dcs_member(MemberState::Running, MemberRole::Primary)),
            false,
        ),
        (
            "lock holder is another node",
            Some("node3"),
            Some(dcs_member(MemberState::Running, MemberRole::Primary)),
            false,
        ),
        ("no member record", Some("node1"), None, false),
        (
            "running primary",
            Some("node1"),
            Some(dcs_member(MemberState::Running, MemberRole::Primary)),
            true,
        ),
        (
            "running replica",
            Some("node1"),
            Some(dcs_member(MemberState::Running, MemberRole::Replica)),
            false,
        ),
        (
            "stopped primary",
            Some("node1"),
            Some(dcs_member(MemberState::Stopped, MemberRole::Primary)),
            false,
        ),
        (
            "unknown primary",
            Some("node1"),
            Some(dcs_member(MemberState::Unknown, MemberRole::Primary)),
            false,
        ),
    ]
}

const PROBES: [Option<bool>; 3] = [None, Some(false), Some(true)];

#[test]
fn leader_ready_in_dcs_table() {
    let cases = dcs_cases();
    assert_eq!(cases.len(), 7);
    for (what, holder, member, expected) in cases {
        assert_eq!(
            leader_ready_in_dcs(holder, "node1", member.as_ref()),
            expected,
            "{what}"
        );
    }
}

#[test]
fn leader_ready_for_rewind_table() {
    let mut cells = 0;
    for (what, holder, member, dcs_ready) in dcs_cases() {
        for probe in PROBES {
            let expected = dcs_ready && probe == Some(true);
            assert_eq!(
                leader_ready_for_rewind(holder, "node1", member.as_ref(), probe),
                expected,
                "{what} {probe:?}"
            );
            cells += 1;
        }
    }
    assert_eq!(cells, 21);
    // The only ready cell.
    assert!(leader_ready_for_rewind(
        Some("node1"),
        "node1",
        Some(&dcs_member(MemberState::Running, MemberRole::Primary)),
        Some(true)
    ));
}

#[test]
fn ready_for_rewind_implies_ready_in_dcs() {
    for (what, holder, member, _) in dcs_cases() {
        for probe in PROBES {
            if leader_ready_for_rewind(holder, "node1", member.as_ref(), probe) {
                assert!(
                    leader_ready_in_dcs(holder, "node1", member.as_ref()),
                    "{what} {probe:?}"
                );
            }
        }
    }
}

#[test]
fn rewind_source_not_ready_reason_table() {
    let table = [
        (
            false,
            None,
            "is not the leader-lock holder running as a primary yet",
        ),
        (
            false,
            Some(false),
            "is not the leader-lock holder running as a primary yet",
        ),
        (
            false,
            Some(true),
            "is not the leader-lock holder running as a primary yet",
        ),
        (
            true,
            Some(false),
            "does not answer as a primary yet (it is in recovery)",
        ),
        (
            true,
            None,
            "does not answer as a primary yet (connection or query failed)",
        ),
        (true, Some(true), ""),
    ];
    for (dcs_ready, probe, expected) in table {
        assert_eq!(
            rewind_source_not_ready_reason(dcs_ready, probe),
            expected,
            "{dcs_ready} {probe:?}"
        );
    }
}

#[test]
fn after_rewind_start_table() {
    use AfterRewindStart::*;
    let table = [
        (true, true, Started),
        (true, false, Started),
        (false, true, StillStarting),
        (false, false, Failed),
    ];
    for (start_ok, running, expected) in table {
        assert_eq!(
            after_rewind_start(start_ok, running),
            expected,
            "{start_ok} {running}"
        );
    }
}

#[test]
fn held_node_action_table() {
    use HeldNodeAction::*;
    let table = [
        (false, false, false, NotHeld),
        (false, false, true, NotHeld),
        (false, true, false, NotHeld),
        (false, true, true, NotHeld),
        (true, false, false, Hold),
        (true, false, true, Hold),
        (true, true, true, Rebuild),
        (true, true, false, WaitForLeader),
    ];
    for (hold, rebuild, ready, expected) in table {
        assert_eq!(
            held_node_action(hold, rebuild, ready),
            expected,
            "{hold} {rebuild} {ready}"
        );
    }
}

#[test]
fn held_node_never_rebuilds_when_disabled() {
    for ready in [false, true] {
        assert_eq!(held_node_action(true, false, ready), HeldNodeAction::Hold);
    }
}

#[test]
fn rewind_hold_state_table() {
    // (file_exists, in_memory, persisted) -> (held, operator_removed)
    let table = [
        (true, false, false, (true, false)),
        (true, false, true, (true, false)),
        (true, true, false, (true, false)),
        (true, true, true, (true, false)),
        (false, true, false, (true, false)),
        (false, true, true, (false, true)),
        (false, false, false, (false, false)),
        (false, false, true, (false, false)),
    ];
    for (file, mem, persisted, expected) in table {
        assert_eq!(
            rewind_hold_state(file, mem, persisted),
            expected,
            "{file} {mem} {persisted}"
        );
    }
}
