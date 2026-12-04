use super::*;
use crate::{scheduler::ScheduledInterval, source::SourceManifest};
use rsigma_convert::backends::clickhouse::{SharedCorrelationError, TumblingMemberPlan};

pub(crate) struct CorrelationPlan {
    pub(crate) member: TumblingMemberPlan,
    wrapper: Option<(usize, usize)>,
}
impl CorrelationPlan {
    pub(crate) fn new(member: TumblingMemberPlan) -> Self {
        Self {
            member,
            wrapper: None,
        }
    }
    pub(crate) fn capture(
        &mut self,
        prefix: usize,
        body: usize,
    ) -> Result<(), crate::source::SourceError> {
        self.wrapper = Some((
            prefix,
            prefix
                .checked_add(body)
                .ok_or(crate::source::SourceError::Limit)?,
        ));
        Ok(())
    }
    fn fragments<'a>(&self, sql: &'a str) -> Option<(&'a str, &'a str)> {
        let (prefix, suffix) = self.wrapper?;
        Some((sql.get(..prefix)?, sql.get(suffix..)?))
    }
}

/// Default catalogue planning result, frozen before authority is requested.
/// Unsupported profiles retain their ordinary individual draft.
pub enum PreparedScan {
    Individual(PreparedSelect),
    Shared(PreparedRuleBatch),
}

/// Prepare a bounded catalogue and automatically share compatible correlations.
/// Callers authorize each resulting physical request, then use the existing
/// individual or batch admission/output protocol. No optimizer flag is needed.
pub fn prepare_catalog(
    members: &[(&deployment::Deployment, ScheduledInterval)],
    source: &SourceManifest,
) -> Result<Vec<PreparedScan>, BatchError> {
    if members.len() > 1024 {
        return Err(BatchError::Limit);
    }
    let mut drafts: Vec<PreparedSelect> = Vec::new();
    drafts
        .try_reserve_exact(members.len())
        .map_err(BatchError::Allocation)?;
    let mut sql_bytes = 0usize;
    let mut plan_bytes = 0usize;
    for (deployment, interval) in members {
        let mut draft = deployment.prepare(source, *interval)?;
        sql_bytes = sql_bytes
            .checked_add(draft.sql.len())
            .ok_or(BatchError::Limit)?;
        if sql_bytes > 16 * MAX_SQL {
            return Err(BatchError::Limit);
        }
        let next = plan_bytes.checked_add(planning_bytes(&draft));
        if next
            .and_then(|n| n.checked_add(sql_bytes))
            .is_none_or(|n| n > 16 * MAX_SQL)
        {
            for previous in &mut drafts {
                previous.correlation_plan = None;
            }
            draft.correlation_plan = None;
            plan_bytes = 0;
        } else {
            plan_bytes = next.ok_or(BatchError::Limit)?;
        }
        drafts.push(draft);
    }
    plan_scans(drafts)
}
fn planning_bytes(draft: &PreparedSelect) -> usize {
    draft
        .correlation_plan
        .as_ref()
        .map_or(0, |p| p.member.retained_bytes())
}
fn eligible(draft: &PreparedSelect) -> bool {
    !draft.rule_id.is_empty()
        && draft.rule_id.len() <= 256
        && !draft.rule_id.chars().any(char::is_control)
        && draft.source.is_some()
        && draft.confirmation_of.is_none()
        && draft.original_event_column.is_none()
        && matches!(
            draft.profile,
            Some(HitProfile::Correlation {
                anchor: crate::alerts::HitAnchor::Bucket { .. },
                ..
            })
        )
        && draft
            .correlation_plan
            .as_ref()
            .is_some_and(|p| p.fragments(&draft.sql).is_some())
}
fn compatible(a: &PreparedSelect, b: &PreparedSelect) -> bool {
    let (Some(sa), Some(sb), Some(pa), Some(pb)) = (
        &a.source,
        &b.source,
        &a.correlation_plan,
        &b.correlation_plan,
    ) else {
        return false;
    };
    let same_deployment = match (&a.deployment, &b.deployment) {
        (None, None) => true,
        (Some(a), Some(b)) => a.tenant == b.tenant && a.stream == b.stream,
        _ => false,
    };
    eligible(b)
        && same_deployment
        && a.registry == b.registry
        && sa.shares_identity_proof(sb)
        && sa.id == sb.id
        && sa.manifest == sb.manifest
        && sa.window == sb.window
        && sa.tenant == sb.tenant
        && a.evaluation_time_micros == b.evaluation_time_micros
        && a.evaluation_time_nanos == b.evaluation_time_nanos
        && a.parameters == b.parameters
        && a.settings == b.settings
        && a.database == b.database
        && a.profile == b.profile
        && pa.fragments(&a.sql) == pb.fragments(&b.sql)
        && pa.member.compatible(&pb.member)
}
fn render(drafts: &[&PreparedSelect]) -> Result<Option<String>, BatchError> {
    let first = drafts.first().ok_or(BatchError::Limit)?;
    let plan = first
        .correlation_plan
        .as_ref()
        .ok_or(BatchError::Unsupported)?;
    let (prefix, suffix) = plan.fragments(&first.sql).ok_or(BatchError::Unsupported)?;
    let members = drafts
        .iter()
        .map(|d| {
            d.correlation_plan
                .as_ref()
                .map(|p| &p.member)
                .ok_or(BatchError::Unsupported)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let body = match TumblingMemberPlan::render(&members) {
        Ok(body) => body,
        Err(SharedCorrelationError::Limit) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut limit = MAX_SQL;
    for draft in drafts {
        limit = limit.min(crate::effective_query_limit(&draft.settings, MAX_SQL)?);
    }
    if prefix
        .len()
        .checked_add(body.len())
        .and_then(|n| n.checked_add(suffix.len()))
        .is_none_or(|n| n > limit)
    {
        return Ok(None);
    }
    let mut sql = String::new();
    append(&mut sql, prefix, limit)?;
    append(&mut sql, &body, limit)?;
    append(&mut sql, suffix, limit)?;
    Ok(Some(sql))
}

/// Automatically group up to 16 compatible fixed-window count/distinct members.
/// Bounds or unsupported shapes fall back before authorization, never during a
/// dispatched attempt. A failed shared attempt cannot partially complete members.
pub fn plan_scans(mut drafts: Vec<PreparedSelect>) -> Result<Vec<PreparedScan>, BatchError> {
    if drafts.len() > 1024 {
        return Err(BatchError::Limit);
    }
    let bytes = drafts
        .iter()
        .try_fold(0usize, |n, d| n.checked_add(d.sql.len()))
        .ok_or(BatchError::Limit)?;
    if bytes > 16 * MAX_SQL {
        return Err(BatchError::Limit);
    }
    let retained = drafts
        .iter()
        .try_fold(bytes, |n, d| n.checked_add(planning_bytes(d)));
    if retained.is_none_or(|n| n > 16 * MAX_SQL) {
        for draft in &mut drafts {
            draft.correlation_plan = None;
        }
    }
    drafts.sort_by(|a, b| a.rule_id.cmp(&b.rule_id));
    if drafts.windows(2).any(|p| p[0].rule_id == p[1].rule_id) {
        return Err(BatchError::DuplicateRule);
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(drafts.len())
        .map_err(BatchError::Allocation)?;
    while !drafts.is_empty() {
        let first = drafts.remove(0);
        if !eligible(&first) {
            output.push(PreparedScan::Individual(first));
            continue;
        }
        let mut selected = Vec::new();
        let mut refs = vec![&first];
        let mut sql = None;
        for (index, draft) in drafts.iter().enumerate() {
            if refs.len() == 16 {
                break;
            }
            if refs.iter().all(|prior| compatible(prior, draft)) {
                refs.push(draft);
                if let Some(rendered) = render(&refs)? {
                    selected.push(index);
                    sql = Some(rendered);
                } else {
                    refs.pop();
                }
            }
        }
        let Some(sql) = sql else {
            output.push(PreparedScan::Individual(first));
            continue;
        };
        let mut members = vec![first];
        let mut pending = Vec::new();
        for (index, draft) in drafts.into_iter().enumerate() {
            if selected.contains(&index) {
                members.push(draft);
            } else {
                pending.push(draft);
            }
        }
        drafts = pending;
        output.push(PreparedScan::Shared(PreparedDetectionBatch::assemble(
            members, sql,
        )?));
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Debug, thiserror::Error)]
    enum Error {
        #[error(transparent)]
        Parse(#[from] rsigma_parser::SigmaParserError),
        #[error(transparent)]
        Source(#[from] crate::source::SourceError),
        #[error(transparent)]
        Batch(#[from] BatchError),
        #[error("missing fixture draft")]
        Fixture,
    }
    #[test]
    fn optional_plans_do_not_refuse_an_in_budget_catalogue() -> Result<(), Error> {
        use crate::source::{ScanWindow, SourceSpec, SourceVersion};
        let rules = rsigma_parser::parse_sigma_yaml(
            "title: source\nname: source\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [source], timespan: 1s, window: tumbling, condition: {gte: 1}}",
        )?;
        let source = SourceManifest::new(
            "events".into(),
            "a".into(),
            "tenant".into(),
            "id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "fixture".into(),
                "sealed".into(),
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(1),
                },
                vec![
                    ("id".into(), "String".into()),
                    ("ts".into(), "DateTime64(6,'UTC')".into()),
                    ("tenant".into(), "String".into()),
                    ("E".into(), "String".into()),
                ],
            )?],
        )?;
        let mut drafts = Vec::new();
        for index in 0..32u128 {
            let mut draft = crate::source::prepare_scan(
                &rules,
                &source,
                ScanWindow::new(0, 1_000_000, 1_000_000)?,
            )?
            .into_iter()
            .find(|d| d.rule_id.starts_with("22222222"))
            .ok_or(Error::Fixture)?;
            assert!(draft.correlation_plan.is_some());
            draft.rule_id = uuid::Uuid::from_u128(index + 1).to_string();
            draft.sql.push_str(
                &" ".repeat(
                    (MAX_SQL / 2)
                        .checked_sub(draft.sql.len())
                        .ok_or(Error::Fixture)?,
                ),
            );
            drafts.push(draft);
        }
        let planned = plan_scans(drafts)?;
        assert_eq!(planned.len(), 32);
        assert!(
            planned
                .iter()
                .all(|p| matches!(p,PreparedScan::Individual(d) if d.correlation_plan.is_none()))
        );
        Ok(())
    }
}
