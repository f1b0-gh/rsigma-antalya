//! Restore through checked constructors; never deserialize private invariants.
use super::ecspect::ProjectionBinding;
use super::{
    ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion, identifier, swarm_name,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved<'a> {
    version: u8,
    #[serde(borrow)]
    source: Manifest<'a>,
    window: Window,
    #[serde(default)]
    clock: Option<rsigma_convert::backends::clickhouse::CorrelationClock>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest<'a> {
    dataset: &'a str,
    tenant: &'a str,
    tenant_field: &'a str,
    event_id: &'a str,
    timestamp: &'a str,
    #[serde(borrow)]
    sources: Vec<Physical<'a>>,
    #[serde(default)]
    swarm: Option<&'a str>,
    #[serde(default)]
    lease: Option<&'a str>,
    #[serde(default)]
    row_selection: Option<super::selection::RowSelection>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Physical<'a> {
    database: &'a str,
    table: &'a str,
    version: SourceVersion,
    #[serde(borrow)]
    columns: BTreeMap<&'a str, &'a str>,
    #[serde(default, borrow)]
    column_mapping: Option<BTreeMap<&'a str, &'a str>>,
    #[serde(default, borrow)]
    projection: Option<ProjectionBinding<&'a str>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    #[serde(default)]
    unit: super::TimeUnit,
    from: i64,
    to: i64,
    history: i64,
    scan_from: i64,
    as_of: i64,
    #[serde(default)]
    session_history: Option<i64>,
}

impl SourceManifest {
    /// Restore a persisted manifest and its window, including swarm/lease records
    /// literal column mappings and detached ECSpect selections. Bind original
    /// projections before SQL.
    /// The caller owns the
    /// already-parsed JSON buffer (the host must bound reads before parsing). Collection
    /// counts are checked before deserializing; strings are borrowed until their
    /// limits are checked. No SQL or current catalog snapshot is read here.
    pub fn restore(value: &Value) -> Result<(Self, ScanWindow), SourceError> {
        if let Some(selection) = value.get("source").and_then(|s| s.get("row_selection")) {
            let mut scopes = Vec::new();
            match (selection.get("equals"), selection.get("any_of")) {
                (Some(scope), None) => scopes.push(scope),
                (None, Some(list)) => {
                    let list = list.as_array().ok_or(SourceError::Manifest)?;
                    if list.len() < 2 || list.len() > 8 {
                        return Err(SourceError::Limit);
                    }
                    scopes.extend(list.iter());
                }
                _ => return Err(SourceError::Manifest),
            }
            let reference = selection
                .get("reference")
                .and_then(Value::as_str)
                .ok_or(SourceError::Manifest)?;
            if reference.len() != 64
                || !reference
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(SourceError::Manifest);
            }
            for scope in scopes {
                let equals = scope.as_object().ok_or(SourceError::Manifest)?;
                if equals.is_empty() || equals.len() > 8 {
                    return Err(SourceError::Limit);
                }
                for (name, value) in equals {
                    identifier(name)?;
                    let value = value.as_str().ok_or(SourceError::Manifest)?;
                    if value.len() > 1024 {
                        return Err(SourceError::Limit);
                    }
                    if value.is_empty() || value.chars().any(char::is_control) {
                        return Err(SourceError::Identity);
                    }
                }
            }
        }

        let sources = value
            .get("source")
            .and_then(|s| s.get("sources"))
            .and_then(Value::as_array)
            .ok_or(SourceError::Manifest)?;
        if sources.is_empty() || sources.len() > 2 {
            return Err(SourceError::Limit);
        }
        for source in sources {
            let columns = source
                .get("columns")
                .and_then(Value::as_object)
                .ok_or(SourceError::Manifest)?;
            if columns.is_empty() || columns.len() > 64 {
                return Err(SourceError::Limit);
            }
            if let Some(mapping) = source.get("column_mapping") {
                let mapping = mapping.as_object().ok_or(SourceError::Manifest)?;
                if mapping.is_empty() || mapping.len() > 64 {
                    return Err(SourceError::Limit);
                }
            }
            if let Some(projection) = source.get("projection") {
                let columns = projection
                    .get("columns")
                    .and_then(Value::as_array)
                    .ok_or(SourceError::Manifest)?;
                if columns.len() < 3 || columns.len() > 64 {
                    return Err(SourceError::Limit);
                }
            }
        }
        if let Some(clock) = value.get("clock") {
            if let Some(recorded) = clock.get("fallback").and_then(|f| f.get("recorded")) {
                identifier(recorded.as_str().ok_or(SourceError::Manifest)?)?;
            }
            let fields = clock
                .get("fields")
                .and_then(Value::as_array)
                .ok_or(SourceError::Manifest)?;
            if fields.len() > 64
                || fields
                    .iter()
                    .any(|v| v.as_str().is_none_or(|s| s.len() > 256))
            {
                return Err(SourceError::Limit);
            }
        }
        let saved = Saved::deserialize(value)?;
        if (saved.version == 9) != saved.source.row_selection.is_some()
            || (saved.version != 9 && (saved.version == 8) != saved.clock.is_some())
        {
            return Err(SourceError::Manifest);
        }
        if let Some(clock) = &saved.clock {
            clock.validate()?;
        }
        let projected = saved.source.sources.iter().any(|s| s.projection.is_some());
        let mapped = saved
            .source
            .sources
            .iter()
            .any(|s| s.column_mapping.is_some());
        let native = saved
            .source
            .sources
            .iter()
            .any(|s| s.projection.as_ref().is_some_and(|p| p.native));
        if saved.version != 8 && native != (saved.version == 7) {
            return Err(SourceError::Manifest);
        }
        if saved.version == 9 {
            if mapped || projected || saved.window.session_history.is_some() {
                return Err(SourceError::Manifest);
            }
        } else if saved.version == 8 {
            // The clock policy is retained independently of carrier/projection shape.
        } else if saved.version == 7 {
            // Native projections carry an explicit format marker and reattach
            // only against their exact original physical schema.
        } else if saved.version == 6 {
            if !mapped {
                return Err(SourceError::Manifest);
            }
        } else if mapped
            || (saved.version != 5 && projected != (saved.version == 4))
            || ((saved.version == 5) != saved.window.session_history.is_some())
        {
            return Err(SourceError::Manifest);
        }
        let has_swarm = value
            .get("source")
            .and_then(Value::as_object)
            .is_some_and(|source| source.contains_key("swarm"));
        let has_lease = value
            .get("source")
            .and_then(Value::as_object)
            .is_some_and(|source| source.contains_key("lease"));
        match (saved.version, saved.source.swarm, saved.source.lease) {
            (1 | 9, None, None) if !has_swarm && !has_lease => {}
            (2, Some(cluster), None) if !has_lease => swarm_name(cluster)?,
            (3, swarm, Some(_))
            | (4, swarm, _)
            | (5, swarm, _)
            | (6, swarm, _)
            | (7, swarm, _)
            | (8, swarm, _) => {
                if let Some(lease) = saved.source.lease {
                    if lease.len() != 64
                        || !lease
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    {
                        return Err(SourceError::Manifest);
                    }
                } else if has_lease {
                    return Err(SourceError::Manifest);
                }
                if let Some(cluster) = swarm {
                    swarm_name(cluster)?;
                } else if has_swarm {
                    return Err(SourceError::Manifest);
                }
            }
            _ => return Err(SourceError::Manifest),
        }
        let w = saved.window;
        let mut window = match w.session_history {
            Some(origin) => ScanWindow::with_session_history(w.from, w.to, w.history, origin)?,
            None => ScanWindow::new(w.from, w.to, w.history)?,
        };
        window.unit = w.unit;
        if window.scan_from != w.scan_from || window.as_of != w.as_of {
            return Err(SourceError::Manifest);
        }
        let m = saved.source;
        for name in [m.dataset, m.tenant_field, m.event_id, m.timestamp] {
            identifier(name)?;
        }
        if m.tenant.is_empty() || m.tenant.len() > 1024 || m.tenant.chars().any(char::is_control) {
            return Err(SourceError::Identity);
        }
        let mut sources = Vec::with_capacity(m.sources.len());
        for s in m.sources {
            identifier(s.database)?;
            identifier(s.table)?;
            if let Some(projection) = &s.projection {
                projection.logical()?;
                projection.validate_raw_columns(s.columns.iter().map(|(n, t)| (*n, *t)))?;
            }
            let mut columns = Vec::with_capacity(s.columns.len());
            for (name, ty) in s.columns {
                identifier(name)?;
                if ty.len()
                    > if s.projection.is_some() || s.column_mapping.is_some() {
                        8192
                    } else {
                        256
                    }
                {
                    return Err(SourceError::Limit);
                }
                columns.push((name.to_owned(), ty.to_owned()));
            }
            let mapping = s
                .column_mapping
                .map(|mapping| -> Result<BTreeMap<String, String>, SourceError> {
                    for (name, physical) in &mapping {
                        identifier(name)?;
                        identifier(physical)?;
                    }
                    Ok(mapping
                        .into_iter()
                        .map(|(name, physical)| (name.to_owned(), physical.to_owned()))
                        .collect())
                })
                .transpose()?;
            let source = match (s.projection, mapping) {
                (Some(projection), mapping) => {
                    let source = SourceSpec::detached(
                        s.database.into(),
                        s.table.into(),
                        s.version,
                        columns,
                        projection.into_owned(),
                    )?;
                    match mapping {
                        Some(mapping) => source.with_column_mapping(mapping)?,
                        None => source,
                    }
                }
                (None, Some(mapping)) => SourceSpec::mapped(
                    s.database.into(),
                    s.table.into(),
                    s.version,
                    columns,
                    mapping,
                )?,
                (None, None) => {
                    SourceSpec::new(s.database.into(), s.table.into(), s.version, columns)?
                }
            };
            sources.push(source);
        }
        let mut source = Self::new(
            m.dataset.to_owned(),
            m.tenant.to_owned(),
            m.tenant_field.to_owned(),
            m.event_id.to_owned(),
            m.timestamp.to_owned(),
            sources,
        )?;
        if let Some(cluster) = m.swarm {
            source = source.with_swarm(cluster.to_owned())?;
        }
        source.lease = m.lease.map(str::to_owned);
        if let Some(selection) = m.row_selection {
            source = if selection.any_of.is_empty() {
                source.with_row_selection(selection.reference, selection.equals)?
            } else {
                source.with_row_selections(selection.reference, selection.any_of)?
            };
        }
        if let Some(clock) = saved.clock {
            source = source.with_timestamp_fallback(clock.fallback().clone())?;
            source.restored_clock = Some(clock);
        }
        Ok((source, window))
    }
}
