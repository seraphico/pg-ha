//! `StandbyCluster::cascade_promote` removes `standby_cluster` from the stored
//! `/config` without losing a change another writer made meanwhile.
use super::fake_pg::FakePg;
use super::*;
use crate::dynamic_config::GlobalConfig;

const STANDBY_DOC: &str =
    r#"{"ttl":30,"standby_cluster":{"host":"remote.example.com","port":5432}}"#;

async fn promotable_ha(label: &str) -> (Ha, Arc<MockDcs>, PathBuf, FakePg) {
    let pg = fresh_primary_pg(&[]).await;
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlRecords)),
        pg.port,
    );
    (ha, dcs, dir, pg)
}

fn stored(dcs: &MockDcs) -> serde_json::Value {
    serde_json::from_str(dcs.config_value.lock().unwrap().as_deref().unwrap()).unwrap()
}

/// Another writer sets `maximum_lag_on_failover` after the caller read its
/// copy of the document and right after the promote step's own read: that
/// change is still there after the cascade promote.
#[tokio::test]
#[ignore = "reproduces the lost update; enabled by the fix"]
async fn cascade_promote_keeps_a_change_made_after_the_callers_read() {
    let (mut ha, dcs, dir, _pg) = promotable_ha("cascade-keeps-change").await;
    store_config(&dcs, STANDBY_DOC);
    let callers_copy: GlobalConfig = serde_json::from_str(STANDBY_DOC).unwrap();
    *dcs.config_after_read.lock().unwrap() = Some(
        r#"{"ttl":30,"maximum_lag_on_failover":777,"standby_cluster":{"host":"remote.example.com","port":5432}}"#
            .into(),
    );
    let dyn_dcs: Arc<dyn DcsAdapter> = dcs.clone();
    StandbyCluster::cascade_promote(&dyn_dcs, &mut ha.postgresql, &callers_copy)
        .await
        .unwrap();
    let doc = stored(&dcs);
    assert!(
        doc.get("standby_cluster").is_none_or(|v| v.is_null()),
        "{doc}"
    );
    assert_eq!(doc["maximum_lag_on_failover"], 777, "{doc}");
    assert_eq!(doc["ttl"], 30, "{doc}");
    let _ = std::fs::remove_dir_all(dir);
}
