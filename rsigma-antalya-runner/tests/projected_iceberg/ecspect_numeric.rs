use super::*;

fn expected(
    appended: bool,
) -> Result<std::collections::BTreeMap<String, Vec<String>>, ecspect_tuples_fixture::Error> {
    ecspect_tuples_fixture::expected_for(
        include_bytes!("../fixtures/ecspect-numeric/iceberg-contract.json"),
        include_str!("../fixtures/ecspect-cardinality/rules.yml"),
        include_bytes!("../fixtures/ecspect-cardinality/events.json"),
        4,
        appended,
    )
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_CARDINALITY=1"]
async fn qualified_numeric_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    ecspect_tuples::qualify(ecspect_tuples::Fixture {
        kind: "cardinality",
        contract: include_bytes!("../fixtures/ecspect-numeric/iceberg-contract.json"),
        descriptor: include_bytes!("../fixtures/ecspect-cardinality/descriptor.json"),
        rules: include_str!("../fixtures/ecspect-cardinality/rules.yml"),
        expected,
        counts: ["2", "3"],
        count_id: "62000003-3333-4333-8333-333333333333",
    })
    .await
}
