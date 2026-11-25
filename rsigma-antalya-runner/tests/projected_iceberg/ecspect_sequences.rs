use super::*;

fn expected(
    appended: bool,
) -> Result<std::collections::BTreeMap<String, Vec<String>>, ecspect_tuples_fixture::Error> {
    ecspect_tuples_fixture::expected_for(
        include_bytes!("../fixtures/ecspect-sequences/contract.json"),
        include_str!("../fixtures/ecspect-sequences/rules.yml"),
        include_bytes!("../fixtures/ecspect-sequences/events.json"),
        5,
        appended,
    )
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_SEQUENCES=1"]
async fn qualified_sequences_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    ecspect_tuples::qualify(ecspect_tuples::Fixture {
        kind: "sequences",
        contract: include_bytes!("../fixtures/ecspect-sequences/contract.json"),
        descriptor: include_bytes!("../fixtures/ecspect-sequences/descriptor.json"),
        rules: include_str!("../fixtures/ecspect-sequences/rules.yml"),
        expected,
        counts: ["1", "2"],
        count_id: "61000003-3333-4333-8333-333333333333",
    })
    .await
}
