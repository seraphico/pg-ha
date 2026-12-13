use super::*;

fn req(name: &str, addr: &str, node_id: &str) -> AddMemberRequest {
    AddMemberRequest {
        name: name.into(),
        addr: addr.into(),
        node_id: node_id.into(),
    }
}

const ID: &str = "00ab12cd34ef5678";

fn field_of(err: MemberOpError) -> String {
    assert_eq!(err.code, MemberOpCode::InvalidRequest);
    err.details["field"].as_str().unwrap().to_string()
}

#[test]
fn valid_requests_pass() {
    for (name, addr) in [
        ("node4", "10.0.0.4:2380"),
        ("a", "h:1"),
        ("A.b_c-d", "Host.Example.COM:65535"),
        (&"x".repeat(63), "[::1]:2380"),
    ] {
        assert_eq!(req(name, addr, ID).validate(), Ok(()), "{name} {addr}");
    }
    // Upper-case hex is a valid id.
    assert_eq!(req("n", "h:1", "00AB12CD34EF5678").validate(), Ok(()));
}

#[test]
fn invalid_names_are_refused() {
    for name in [
        "",
        "-a",
        ".a",
        "_a",
        "a b",
        "a,b",
        "a'b",
        "a\"b",
        "näme",
        &"x".repeat(64),
    ] {
        assert_eq!(
            field_of(req(name, "h:1", ID).validate().unwrap_err()),
            "name",
            "{name:?}"
        );
    }
}

#[test]
fn invalid_addresses_are_refused() {
    let too_long = format!("{}:1", "h".repeat(254));
    for addr in [
        "",
        "host",
        ":2380",
        "host:",
        "host:0",
        "host:65536",
        "host:-1",
        "host:12a",
        "host:99999999999",
        "http://host:2380",
        "host :2380",
        "host:23 80",
        &too_long,
    ] {
        assert_eq!(
            field_of(req("n", addr, ID).validate().unwrap_err()),
            "addr",
            "{addr:?}"
        );
    }
    // The longest address that is still accepted.
    let longest = format!("{}:1", "h".repeat(253));
    assert_eq!(longest.len(), 255);
    assert_eq!(req("n", &longest, ID).validate(), Ok(()));
}

#[test]
fn invalid_node_ids_are_refused() {
    for id in [
        "",
        "0000000000000000",
        "00ab12cd34ef567",
        "00ab12cd34ef56789",
        "00ab12cd34ef567g",
        " 0ab12cd34ef5678",
        "+0ab12cd34ef5678",
    ] {
        assert_eq!(
            field_of(req("n", "h:1", id).validate().unwrap_err()),
            "node_id",
            "{id:?}"
        );
    }
    assert_eq!(req("n", "h:1", "0000000000000001").node_id_value(), Some(1));
}

#[test]
fn the_first_invalid_field_is_reported() {
    let e = req("", "", "").validate().unwrap_err();
    assert_eq!(e.details["field"], "name");
    let e = req("n", "", "").validate().unwrap_err();
    assert_eq!(e.details["field"], "addr");
}

#[test]
fn unknown_request_fields_are_rejected() {
    let ok = r#"{"name":"n","addr":"h:1","node_id":"00ab12cd34ef5678"}"#;
    assert!(serde_json::from_str::<AddMemberRequest>(ok).is_ok());
    let extra = r#"{"name":"n","addr":"h:1","node_id":"00ab12cd34ef5678","x":1}"#;
    assert!(serde_json::from_str::<AddMemberRequest>(extra).is_err());
}

#[test]
fn normalize_addr_lowercases_only_the_host() {
    assert_eq!(normalize_addr("Node4.Example:2380"), "node4.example:2380");
    assert_eq!(normalize_addr("10.0.0.4:2380"), "10.0.0.4:2380");
    assert_eq!(normalize_addr("[::A]:2380"), "[::a]:2380");
    assert_eq!(normalize_addr("HOST"), "host");
}

#[test]
fn code_strings_and_statuses_are_fixed() {
    let table = [
        (MemberOpCode::InvalidRequest, "invalid_request", 400),
        (
            MemberOpCode::MemberChangeRefused,
            "member_change_refused",
            409,
        ),
        (MemberOpCode::MemberConflict, "member_conflict", 409),
        (MemberOpCode::JoinerMismatch, "joiner_mismatch", 409),
        (MemberOpCode::JoinerUnreachable, "joiner_unreachable", 502),
        (MemberOpCode::NoRaftLeader, "no_raft_leader", 503),
        (MemberOpCode::RaftUnavailable, "raft_unavailable", 503),
        (MemberOpCode::NotRaftLeader, "not_raft_leader", 503),
        (MemberOpCode::DcsUnavailable, "dcs_unavailable", 503),
        (MemberOpCode::MemberNotFound, "member_not_found", 404),
        (MemberOpCode::MembershipJoint, "membership_joint", 503),
        (
            MemberOpCode::ChangePastPointOfNoReturn,
            "change_past_point_of_no_return",
            409,
        ),
        (MemberOpCode::NodeRemoved, "node_removed", 409),
    ];
    assert_eq!(table.len(), MemberOpCode::ALL.len());
    for (code, text, status) in table {
        assert_eq!(code.as_str(), text);
        assert_eq!(code.http_status(), status, "{text}");
        // serde spells it the same way.
        assert_eq!(serde_json::to_value(code).unwrap(), text);
        assert_eq!(
            serde_json::from_value::<MemberOpCode>(json!(text)).unwrap(),
            code
        );
    }
}

#[test]
fn error_object_keeps_all_three_keys() {
    let e = MemberOpError::with_reason(
        MemberOpCode::MemberChangeRefused,
        "cluster_paused",
        "the cluster is paused",
        json!({"extra": 1}),
    );
    let v = serde_json::to_value(&e).unwrap();
    assert_eq!(v["code"], "member_change_refused");
    assert_eq!(v["message"], "the cluster is paused");
    assert_eq!(
        v["details"],
        json!({"reason": "cluster_paused", "extra": 1})
    );
    assert_eq!(e.reason(), Some("cluster_paused"));
    assert_eq!(e.http_status(), 409);
    let back: MemberOpError = serde_json::from_value(v).unwrap();
    assert_eq!(back, e);
    // `details` missing in a body reads as null, not as a parse error.
    let bare: MemberOpError =
        serde_json::from_value(json!({"code": "no_raft_leader", "message": "m"})).unwrap();
    assert_eq!(bare.details, Value::Null);
}
