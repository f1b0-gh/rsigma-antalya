use crate::{Contract, Error, Result};
use rsigma_convert::backends::clickhouse::{
    ClickHouseBackend, DISTINCT_ESTIMATE_WARNING, DistinctMode, TaggedJsonStorage,
};
use rsigma_eval::pipeline::{apply_pipelines, apply_pipelines_to_correlation, parse_pipeline};
use rsigma_parser::{CorrelationCondition, CorrelationType, SigmaCollection};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Issue {
    pub code: String,
    pub field: Option<String>,
}
#[derive(Debug, Clone, Serialize)]
pub struct RuleReport {
    pub rule: String,
    pub compatible: bool,
    /// Cardinality policy for this rule, including its dependencies.
    #[serde(skip_serializing_if = "DistinctMode::is_exact")]
    pub distinct_mode: DistinctMode,
    pub fields: BTreeMap<String, String>,
    pub issues: Vec<Issue>,
}
impl RuleReport {
    pub(crate) fn issue(&mut self, code: &str, field: Option<&str>) {
        self.compatible = false;
        let issue = Issue {
            code: code.into(),
            field: field.map(str::to_owned),
        };
        if !self.issues.contains(&issue) {
            self.issues.push(issue);
        }
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub version: u32,
    pub contract_id: String,
    pub dataset: String,
    pub rules: Vec<RuleReport>,
    pub issues: Vec<Issue>,
}
impl Report {
    pub fn is_compatible(&self) -> bool {
        self.issues.is_empty() && !self.rules.is_empty() && self.rules.iter().all(|r| r.compatible)
    }
}
/// The checked collection/backend are kept private so callers cannot substitute
/// untransformed rules when extracting an executable result.
pub struct Qualification {
    report: Report,
    collection: SigmaCollection,
    backend: ClickHouseBackend,
}
impl Qualification {
    pub fn report(&self) -> &Report {
        &self.report
    }
    pub fn into_executable(
        self,
    ) -> std::result::Result<(SigmaCollection, ClickHouseBackend), Report> {
        if self.report.is_compatible() {
            Ok((self.collection, self.backend))
        } else {
            Err(self.report)
        }
    }
}
#[derive(Clone, Copy)]
enum Use {
    Predicate,
    Clock,
    Group,
    Value,
    Distinct,
}
fn field(
    contract: &Contract,
    columns: &BTreeMap<String, String>,
    name: &str,
    usage: Use,
    r: &mut RuleReport,
) {
    if contract.nested_storage() {
        let Some(_) = crate::shape::lookup(contract, None, name) else {
            r.issue("field_unmapped", Some(name));
            return;
        };
        r.fields.insert(name.into(), name.into());
        return;
    }
    let Some(f) = contract.fields().get(name) else {
        r.issue("field_unmapped", Some(name));
        return;
    };
    r.fields.insert(name.into(), f.column.clone());
    match columns.get(&f.column) {
        None => r.issue("column_missing", Some(name)),
        Some(t) if t != &f.sql_type() => r.issue("column_type_mismatch", Some(name)),
        _ => {}
    }
    if let Some(state) = &f.state_column
        && columns.get(state).map(String::as_str) != Some("UInt8")
    {
        r.issue("state_column_type_mismatch", Some(name));
    }
    if !matches!(usage, Use::Clock)
        && f.array
        && (f.optional || f.nullable)
        && f.state_column.is_none()
    {
        r.issue("array_presence_lost", Some(name));
    }
    if matches!(usage, Use::Distinct) && f.optional && f.nullable && f.state_column.is_none() {
        r.issue("presence_lost", Some(name));
    }
}
fn label(id: &Option<String>, name: &Option<String>, title: &str) -> String {
    id.as_ref()
        .or(name.as_ref())
        .cloned()
        .unwrap_or_else(|| title.into())
}
/// Qualifies the declared flat-column profile against host-supplied metadata.
/// This is a schema/conversion gate, not proof that ingestion obeyed the contract.
pub fn qualify(
    contract: &Contract,
    collection: &SigmaCollection,
    columns: &BTreeMap<String, String>,
    backend: ClickHouseBackend,
) -> Result<Qualification> {
    qualify_output(contract, collection, columns, backend, false)
}

/// Qualify the same input contract for bounded per-trigger correlation replay.
/// Suppression/reset are validated by the converter; unknown behavior is refused.
pub fn qualify_events(
    contract: &Contract,
    collection: &SigmaCollection,
    columns: &BTreeMap<String, String>,
    backend: ClickHouseBackend,
) -> Result<Qualification> {
    qualify_output(contract, collection, columns, backend, true)
}

fn qualify_output(
    contract: &Contract,
    collection: &SigmaCollection,
    columns: &BTreeMap<String, String>,
    mut backend: ClickHouseBackend,
    events: bool,
) -> Result<Qualification> {
    if collection.rules.len() + collection.correlations.len() + collection.filters.len() > 1024
        || columns.len() > 1024
        || columns.iter().any(|(k, v)| k.len() > 128 || v.len() > 256)
    {
        return Err(Error::Limit);
    }
    let mut input = InputBudget(4 * 1024 * 1024);
    serde_json::to_writer(&mut input, collection).map_err(Error::InputSerialization)?;
    let input_size = 4 * 1024 * 1024 - input.0;
    let expanded;
    let collection = if collection.filters.is_empty() {
        collection
    } else {
        expanded = crate::expand_filters(collection)?;
        &expanded
    };
    let requirements: Vec<_> = collection
        .rules
        .iter()
        .map(|r| crate::requirements::collect(&r.detection))
        .collect();
    // Repeated selections and correlation branches can amplify a small AST into
    // huge intermediate queries. Bound conservative expansion before conversion.
    let repetitions = requirements
        .iter()
        .map(|r| r.expansion)
        .max()
        .unwrap_or(1)
        .max(1);
    let branches = collection
        .correlations
        .iter()
        .map(|c| c.rules.len())
        .sum::<usize>()
        .saturating_add(1);
    if input_size
        .saturating_mul(repetitions)
        .saturating_mul(branches)
        .saturating_mul(8)
        > 64 * 1024 * 1024
    {
        return Err(Error::Limit);
    }
    let mut report = Report {
        version: 1,
        contract_id: contract.id(),
        dataset: contract.dataset().into(),
        rules: Vec::new(),
        issues: Vec::new(),
    };
    let mut global = |code: &str| {
        report.issues.push(Issue {
            code: code.into(),
            field: None,
        })
    };
    if !collection.diagnostics.is_empty() {
        global("parser_diagnostics");
    }
    let json_text = contract.nested_storage();
    let tagged = contract
        .tagged_json_column()
        .map(|_| crate::tagged_json::schema(contract));
    let tagged_storage = if contract
        .tagged_json_column()
        .and_then(|column| columns.get(column))
        .map(String::as_str)
        == Some("String")
    {
        TaggedJsonStorage::Text
    } else {
        TaggedJsonStorage::Json
    };
    if (backend.tagged_json.is_some()
        && (backend.tagged_json != tagged || backend.tagged_json_storage != tagged_storage))
        || (tagged.is_none() && backend.tagged_json_storage != TaggedJsonStorage::Json)
        || (backend.tagged_json_storage != TaggedJsonStorage::Json
            && backend.tagged_json_storage != tagged_storage)
    {
        global("execution_profile_unsupported");
    }
    backend.tagged_json = tagged;
    backend.tagged_json_storage = tagged_storage;
    if let Some(column) = contract
        .json_string_column()
        .or(contract.tagged_json_column())
    {
        if backend.json_field.is_some()
            || !backend.array_fields.is_empty()
            || backend
                .json_string_field
                .as_deref()
                .is_some_and(|c| c != column)
        {
            global("execution_profile_unsupported");
        }
        let ty = if contract.tagged_json_column().is_some() {
            tagged_storage.physical_type()
        } else {
            "String"
        };
        if columns.get(column).map(String::as_str) != Some(ty) {
            global("payload_column_type_mismatch");
        }
        backend.json_string_field = Some(column.into());
    } else if backend.json_field.is_some() || backend.json_string_field.is_some() {
        global("execution_profile_unsupported");
    }
    if contract
        .fields()
        .values()
        .filter_map(|f| f.state_column.as_deref())
        .any(|state| columns.get(state).map(String::as_str) != Some("UInt8"))
    {
        global("state_column_type_mismatch");
    }
    if let Some(column) = &backend.correlation_event_field
        && columns.get(column).map(String::as_str) != Some("String")
    {
        global("original_event_column_type_mismatch");
    }
    if backend.tagged_json.is_some()
        && backend.correlation_event_field.is_some()
        && backend.correlation_event_field == backend.json_string_field
    {
        global("original_event_aliases_tagged_payload");
    }
    if backend.allow_approximate_session {
        global("execution_profile_unsupported");
    }
    if let Some(id) = &backend.event_id_field
        && !columns.get(id).is_some_and(|t| {
            matches!(
                t.as_str(),
                "String" | "UUID" | "UInt64" | "UInt32" | "Int64"
            )
        })
    {
        global("event_identity_schema");
    }
    backend.array_fields = contract
        .fields()
        .values()
        .filter(|f| f.array && !json_text)
        .map(|f| f.column.clone())
        .collect();
    backend.keyword_fields = (!json_text && requirements.iter().any(|r| r.keywords)).then(|| {
        contract
            .fields()
            .values()
            .map(|f| (f.column.clone(), f.sql_type()))
            .collect()
    });
    // Use only the effective, contract-bound scalar columns. Invalid source
    // contracts cannot become executable; emitted SQL also guards type drift.
    backend
        .validate_numeric_schema(
            columns
                .iter()
                .map(|(name, ty)| (name.as_str(), ty.as_str())),
        )
        .map_err(Error::NumericSchema)?;
    backend
        .validate_scalar_schema(
            columns
                .iter()
                .map(|(name, ty)| (name.as_str(), ty.as_str())),
        )
        .map_err(Error::ScalarSchema)?;
    let scalar_columns = if json_text {
        BTreeMap::new()
    } else {
        contract
            .fields()
            .values()
            .filter_map(|field| {
                columns
                    .get(&field.column)
                    .map(|ty| (field.column.clone(), ty.clone()))
            })
            .collect()
    };
    backend.set_numeric_schema(&scalar_columns);
    backend.set_scalar_schema(&scalar_columns);
    backend.canonical_field_refs = true;
    backend.literal_select_fields = true;
    backend.required_fields = contract
        .fields()
        .values()
        .filter(|field| !field.optional && !json_text)
        .map(|field| field.column.clone())
        .collect();
    backend.optional_fields = contract
        .fields()
        .values()
        .filter(|field| field.optional && !json_text)
        .map(|field| field.column.clone())
        .collect();
    backend.state_fields = contract
        .fields()
        .values()
        .filter_map(|f| {
            f.state_column.as_ref().map(|state| {
                (
                    f.column.clone(),
                    rsigma_convert::backends::clickhouse::FieldState {
                        column: state.clone(),
                        optional: f.optional,
                        nullable: f.nullable,
                        array: f.array,
                    },
                )
            })
        })
        .collect();
    let mut references: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (idx, (id, name, title)) in collection
        .rules
        .iter()
        .map(|r| (&r.id, &r.name, r.title.as_str()))
        .chain(
            collection
                .correlations
                .iter()
                .map(|r| (&r.id, &r.name, r.title.as_str())),
        )
        .enumerate()
    {
        report.rules.push(RuleReport {
            rule: label(id, name, title),
            compatible: true,
            distinct_mode: DistinctMode::Exact,
            fields: BTreeMap::new(),
            issues: Vec::new(),
        });
        for key in id.iter().chain(name.iter()).collect::<BTreeSet<_>>() {
            references.entry(key.clone()).or_default().push(idx);
        }
    }
    for (i, rule) in collection.rules.iter().enumerate() {
        let r = &mut report.rules[i];
        if !contract.logsource().matches(&rule.logsource) {
            r.issue("logsource_mismatch", None);
        }
        if rule.custom_attributes.keys().any(|k| {
            (k.starts_with("clickhouse.") || k.starts_with("rsigma."))
                && !(matches!(
                    k.as_str(),
                    "rsigma.max_group_entries"
                        | "rsigma.timestamp_field"
                        | "rsigma.correlation_event_mode"
                        | "rsigma.max_correlation_events"
                ) || (events && matches!(k.as_str(), "rsigma.suppress" | "rsigma.action")))
        }) {
            r.issue("custom_behavior_not_qualified", None);
        }
        let required = &requirements[i];
        if json_text {
            crate::nested::check(contract, &rule.detection, r);
        }
        if required.keywords {
            if backend.keyword_field.is_some() {
                r.issue("execution_profile_unsupported", None);
            }
            for name in contract.fields().keys() {
                field(contract, columns, name, Use::Predicate, r);
            }
        }
        if required.unsupported && !json_text {
            r.issue("detection_shape_unsupported", None);
        }
        if !json_text {
            for name in &required.fields {
                field(contract, columns, name, Use::Predicate, r);
            }
        }
        for name in &rule.fields {
            field(contract, columns, name, Use::Predicate, r);
        }
        for name in &required.exists {
            if !json_text
                && contract
                    .fields()
                    .get(name)
                    .is_some_and(|f| f.optional && f.nullable && f.state_column.is_none())
            {
                r.issue("presence_lost", Some(name));
            }
        }
        for (left, right) in required.exact_refs.iter().filter(|_| !json_text) {
            if let (Some(a), Some(b)) = (contract.fields().get(left), contract.fields().get(right))
                && ((a.optional && a.nullable && a.state_column.is_none())
                    || (b.optional && b.nullable && b.state_column.is_none()))
            {
                r.issue("fieldref_semantics_unsupported", Some(left));
            }
        }
    }
    let mut dependencies = Vec::new();
    for (offset, corr) in collection.correlations.iter().enumerate() {
        let index = collection.rules.len() + offset;
        let r = &mut report.rules[index];
        let mut deps = BTreeSet::new();
        let mut value_reads = BTreeSet::new();
        if corr.custom_attributes.keys().any(|k| {
            (k.starts_with("clickhouse.") || k.starts_with("rsigma."))
                && !(matches!(
                    k.as_str(),
                    "rsigma.max_group_entries"
                        | "rsigma.timestamp_field"
                        | "rsigma.correlation_event_mode"
                        | "rsigma.max_correlation_events"
                ) || (events && matches!(k.as_str(), "rsigma.suppress" | "rsigma.action")))
        }) {
            r.issue("custom_behavior_not_qualified", None);
        }
        if backend
            .validate_correlation_timestamp(columns.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .is_err()
        {
            r.issue("timestamp_schema", Some(&backend.timestamp_field));
        }
        for reference in &corr.rules {
            let Some(indices) = references.get(reference).filter(|v| v.len() == 1) else {
                r.issue("dependency_unresolved", None);
                continue;
            };
            let dep = indices[0];
            deps.insert(dep);
            let child = collection
                .correlations
                .get(dep.saturating_sub(collection.rules.len()))
                .filter(|_| dep >= collection.rules.len());
            let emitted = |name: &str| {
                child.is_some_and(|child| {
                    child.group_by.iter().any(|group| group == name)
                        || child.emits_metric_field(name)
                })
            };
            if let CorrelationCondition::Threshold {
                field: Some(fields),
                ..
            } = &corr.condition
            {
                value_reads.extend(fields.iter().filter(|name| !emitted(name)).cloned());
            }
            let identities = if let Some(base) = collection.rules.get(dep) {
                base.id
                    .iter()
                    .chain(base.name.iter())
                    .chain(std::iter::once(&base.title))
                    .collect::<Vec<_>>()
            } else if let Some(child) = child {
                child.id.iter().chain(child.name.iter()).collect::<Vec<_>>()
            } else {
                r.issue("dependency_unresolved", None);
                continue;
            };
            for group in &corr.group_by {
                let alias = corr.aliases.iter().find(|a| &a.alias == group);
                let actual = alias
                    .and_then(|a| identities.iter().find_map(|id| a.mapping.get(*id)))
                    .unwrap_or(group);
                // Emitted summaries need no physical column. Other child fields
                // are original-event reads and must pass the source contract.
                if !emitted(actual) {
                    field(contract, columns, actual, Use::Group, r);
                }
            }
        }
        for name in &value_reads {
            field(
                contract,
                columns,
                name,
                if corr.correlation_type == CorrelationType::ValueCount {
                    Use::Distinct
                } else {
                    Use::Value
                },
                r,
            );
        }
        dependencies.push((index, deps));
    }
    // Build exactly one mapping used by both conversion qualification and runner.
    let mapping: BTreeMap<_, _> = contract
        .fields()
        .iter()
        .map(|(name, f)| (name.clone(), f.column.clone()))
        .collect();
    let pipeline=parse_pipeline(&serde_json::json!({"name":"data_contract","transformations":[{"id":"data_contract_mapping","type":"field_name_mapping","mapping":mapping}]}).to_string()).map_err(Error::Mapping)?;
    let pipelines = [pipeline];
    let mut mapped = collection.clone();
    for r in &mut mapped.rules {
        apply_pipelines(&pipelines, r).map_err(Error::Mapping)?;
    }
    for c in &mut mapped.correlations {
        apply_pipelines_to_correlation(&pipelines, c).map_err(Error::Mapping)?;
    }
    let mut clock = rsigma_convert::backends::clickhouse::CorrelationClock::from_collection(
        collection,
        backend.timestamp_fallback.clone(),
    )
    .map_err(Error::Sql)?;
    if let Some(clock) = &clock {
        for rule in report.rules.iter_mut().skip(collection.rules.len()) {
            for name in clock.fields() {
                if contract.fields().contains_key(name)
                    || (contract.nested_storage()
                        && crate::shape::lookup(contract, None, name).is_some())
                {
                    field(contract, columns, name, Use::Clock, rule);
                }
                if !json_text
                    && contract
                        .fields()
                        .get(name)
                        .is_none_or(|literal| literal.optional)
                {
                    use rsigma_convert::backends::clickhouse::CorrelationClock;
                    let dependencies = CorrelationClock::flat_path_fields(name, &mapping);
                    if !dependencies.is_empty() {
                        for root in dependencies {
                            field(contract, columns, &root, Use::Clock, rule);
                        }
                        for presence in std::iter::once(name.clone())
                            .chain(CorrelationClock::flat_path_presence_root(name))
                        {
                            if contract.fields().get(&presence).is_some_and(|literal| {
                                literal.optional
                                    && (literal.nullable || literal.array)
                                    && literal.state_column.is_none()
                            }) {
                                rule.issue("timestamp_path_state_lost", Some(&presence));
                            }
                        }
                    }
                }
            }
            if let rsigma_convert::backends::clickhouse::TimestampFallback::Recorded(column) =
                clock.fallback()
            {
                let mut recorded = backend.clone();
                recorded.timestamp_field = column.clone();
                if recorded
                    .validate_correlation_timestamp(
                        columns.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    )
                    .is_err()
                {
                    rule.issue("timestamp_fallback_schema", Some(column));
                }
            }
        }
    }
    if !json_text && let Some(clock) = &mut clock {
        let optional = contract
            .fields()
            .iter()
            .filter(|(_, field)| field.optional)
            .map(|(name, _)| name.clone())
            .collect();
        clock.map_flat_fields_with_paths(&mapping, &optional);
    }
    if backend
        .timestamp_clock
        .as_ref()
        .is_some_and(|configured| Some(configured) != clock.as_ref())
        || backend.timestamp_clock_column.is_some()
    {
        return Err(Error::Sql(
            rsigma_convert::backends::clickhouse::CorrelationError::TimestampPolicy.into(),
        ));
    }
    backend.timestamp_clock = clock;
    if !json_text {
        backend.timestamp_schema = Some(
            contract
                .fields()
                .values()
                .map(|f| (f.column.clone(), f.sql_type()))
                .collect(),
        );
    }
    // Conversion errors can contain rule values: expose stable codes only.
    match rsigma_convert::convert_collection(
        &backend,
        &mapped,
        &[],
        if events {
            "correlation_events"
        } else {
            "default"
        },
    ) {
        Err(_) => report.issues.push(Issue {
            code: "backend_conversion_failed".into(),
            field: None,
        }),
        Ok(output) => {
            for (title, error) in output.errors {
                let ambiguous = mapped
                    .rules
                    .iter()
                    .map(|r| &r.title)
                    .chain(mapped.correlations.iter().map(|r| &r.title))
                    .filter(|t| *t == &title)
                    .count()
                    > 1;
                for (i, rule_title) in mapped
                    .rules
                    .iter()
                    .map(|r| &r.title)
                    .chain(mapped.correlations.iter().map(|r| &r.title))
                    .enumerate()
                {
                    if rule_title == &title {
                        report.rules[i].issue(
                            if ambiguous {
                                "backend_error_title_ambiguous"
                            } else {
                                backend_issue(&error)
                            },
                            None,
                        );
                    }
                }
            }
            for query in output.queries {
                if query.warnings.iter().any(|warning| {
                    backend.distinct_mode != DistinctMode::Hll
                        || warning != DISTINCT_ESTIMATE_WARNING
                }) {
                    for (i, title) in mapped
                        .rules
                        .iter()
                        .map(|r| &r.title)
                        .chain(mapped.correlations.iter().map(|r| &r.title))
                        .enumerate()
                    {
                        if title == &query.rule_title {
                            report.rules[i].issue("backend_approximation", None);
                        }
                    }
                }
            }
        }
    }
    // Conversion omits standalone outputs for suppressed children. Seed policy
    // from the typed rules and propagate through the resolved graph, never titles.
    if backend.distinct_mode == DistinctMode::Hll {
        for (offset, rule) in mapped.correlations.iter().enumerate() {
            if rule.correlation_type == CorrelationType::ValueCount {
                report.rules[mapped.rules.len() + offset].distinct_mode = DistinctMode::Hll;
            }
        }
    }
    for _ in 0..=dependencies.len() {
        let mut changed = false;
        for (index, deps) in &dependencies {
            if report.rules[*index].distinct_mode.is_exact()
                && deps
                    .iter()
                    .any(|i| report.rules[*i].distinct_mode == DistinctMode::Hll)
            {
                report.rules[*index].distinct_mode = DistinctMode::Hll;
                changed = true;
            }
            if deps.iter().any(|i| !report.rules[*i].compatible) && report.rules[*index].compatible
            {
                report.rules[*index].issue("dependency_incompatible", None);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    if report
        .rules
        .iter()
        .any(|rule| rule.distinct_mode == DistinctMode::Hll)
    {
        report.version = 2;
    }
    Ok(Qualification {
        report,
        collection: mapped,
        backend,
    })
}

pub(crate) struct InputBudget(pub(crate) usize);
impl std::io::Write for InputBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.0 {
            return Err(std::io::Error::other("qualification input budget exceeded"));
        }
        self.0 -= bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn backend_issue(error: &rsigma_convert::ConvertError) -> &'static str {
    use rsigma_convert::{ConvertError as E, backends::clickhouse::CorrelationError as C};
    match error {
        E::ClickHouseCorrelation(C::SessionCapUnsupported) => "backend_session_unsupported",
        E::ClickHouseCorrelation(C::UnresolvedReference { .. }) => "backend_dependency_unresolved",
        E::ClickHouseCorrelation(_) | E::UnsupportedCorrelation(_) => {
            "backend_correlation_unsupported"
        }
        E::UnsupportedArrayMatching | E::ClickHouseArrayProfile(_) => "backend_array_unsupported",
        E::ClickHouseRegex(_) | E::Regex(_) => "backend_regex_unsupported",
        E::UnsupportedModifier(_) => "backend_modifier_unsupported",
        E::ClickHouseConfiguration(_) => "backend_configuration_invalid",
        E::ClickHouseTemplate(_) => "backend_template_unsupported",
        _ => "backend_unsupported",
    }
}
