//! Deterministic interval planning. The host supplies clocks, durable progress,
//! frozen sources and authorization; planning itself performs no I/O.
use crate::{
    PreparationLimits,
    source::{ScanWindow, SourceError},
};
use rsigma_parser::{SigmaCollection, WindowMode};
use std::{fmt, iter::FusedIterator};

#[derive(thiserror::Error)]
pub enum ScheduleError {
    #[error("invalid scheduling policy")]
    InvalidPolicy,
    #[error("schedule cursor does not lie on the deployment grid")]
    Unaligned,
    #[error("schedule arithmetic exceeds supported time bounds")]
    Bounds,
    #[error("schedule integer conversion failed")]
    Integer(#[from] std::num::TryFromIntError),
    #[error("schedule exceeds document limits")]
    Limit,
    #[error("scheduled tumbling intervals must contain complete epoch-aligned buckets")]
    PartialBucket,
    #[error("exact session scheduling requires an explicit history origin")]
    Session,
    #[error("backfill cannot traverse uncommitted forward progress")]
    UncommittedReplay,
    #[error("scheduled source interval is invalid")]
    Source(#[from] SourceError),
    #[error("scheduled execution requires a matching frozen source interval")]
    SourceMismatch,
    #[error("invalid scheduled deployment identity")]
    Identity,
    #[error("scheduled alert scope is invalid")]
    Alert(#[from] crate::alerts::AlertError),
    #[error("scheduled run identity encoding failed")]
    Encoding(#[from] fmt::Error),
}
impl fmt::Debug for ScheduleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A fixed deployment grid. Changing these inputs requires a new deployment
/// revision/stream. Publication waits until `observed_at - allowed_lateness`.
#[derive(Clone, Copy)]
pub struct Schedule {
    origin: i64,
    cadence: i64,
    lateness: i64,
    history: i64,
    session_history: Option<i64>,
    page_limit: u16,
}
impl Schedule {
    /// All times are signed UTC Unix microseconds. `page_limit` is 1..=1024.
    /// Correlation history is derived from the deployment's rules, not a guessed
    /// multiple of cadence. Sliding rules are evaluated at each interval end.
    pub fn new(
        origin: i64,
        cadence: i64,
        allowed_lateness: i64,
        page_limit: u16,
        collection: &SigmaCollection,
    ) -> Result<Self, ScheduleError> {
        Self::build(
            origin,
            cadence,
            allowed_lateness,
            page_limit,
            collection,
            None,
            crate::CorrelationOutput::WindowAggregates,
        )
    }
    /// Retain a fixed scan origin. Execution must establish an observed quiet
    /// gap after this origin before accepting any session anchor.
    pub fn with_session_history(
        origin: i64,
        cadence: i64,
        allowed_lateness: i64,
        page_limit: u16,
        collection: &SigmaCollection,
        history_origin: i64,
    ) -> Result<Self, ScheduleError> {
        Self::build(
            origin,
            cadence,
            allowed_lateness,
            page_limit,
            collection,
            Some(history_origin),
            crate::CorrelationOutput::WindowAggregates,
        )
    }
    /// Event replay emits individual dispatches, so intervals may split a
    /// tumbling bucket. All scans retain the same complete history origin.
    pub fn with_event_history(
        origin: i64,
        cadence: i64,
        allowed_lateness: i64,
        page_limit: u16,
        collection: &SigmaCollection,
        history_origin: i64,
    ) -> Result<Self, ScheduleError> {
        Self::build(
            origin,
            cadence,
            allowed_lateness,
            page_limit,
            collection,
            Some(history_origin),
            crate::CorrelationOutput::Events,
        )
    }
    fn build(
        origin: i64,
        cadence: i64,
        allowed_lateness: i64,
        page_limit: u16,
        collection: &SigmaCollection,
        session_history: Option<i64>,
        output: crate::CorrelationOutput,
    ) -> Result<Self, ScheduleError> {
        if session_history.is_some_and(|h| h > origin) {
            return Err(ScheduleError::InvalidPolicy);
        }
        if cadence <= 0 || allowed_lateness < 0 || !(1..=1024).contains(&page_limit) {
            return Err(ScheduleError::InvalidPolicy);
        }
        if collection
            .rules
            .len()
            .saturating_add(collection.correlations.len())
            > PreparationLimits::default().max_rules
        {
            return Err(ScheduleError::Limit);
        }
        let mut history = 0;
        for rule in &collection.correlations {
            let duration = i64::try_from(
                rule.timespan
                    .seconds
                    .checked_mul(1_000_000)
                    .ok_or(ScheduleError::Bounds)?,
            )?;
            if duration <= 0 {
                return Err(ScheduleError::InvalidPolicy);
            }
            match rule.window {
                WindowMode::Session if session_history.is_none() => {
                    return Err(ScheduleError::Session);
                }
                WindowMode::Tumbling
                    if output == crate::CorrelationOutput::WindowAggregates
                        && (origin.rem_euclid(duration) != 0
                            || cadence.rem_euclid(duration) != 0) =>
                {
                    return Err(ScheduleError::PartialBucket);
                }
                _ => {}
            }
            history = history.max(duration);
        }
        if let Some(start) = session_history {
            let latest = origin.checked_sub(history).ok_or(ScheduleError::Bounds)?;
            if start > latest {
                return Err(ScheduleError::InvalidPolicy);
            }
        }
        Ok(Self {
            origin,
            cadence,
            lateness: allowed_lateness,
            history,
            session_history,
            page_limit,
        })
    }
    fn aligned(&self, value: i64) -> Result<(), ScheduleError> {
        if value < self.origin
            || (i128::from(value) - i128::from(self.origin)) % i128::from(self.cadence) != 0
        {
            return Err(ScheduleError::Unaligned);
        }
        Ok(())
    }
    /// Plan at most one bounded page, starting only at the committed cursor.
    /// On restart use the journal's cursor, never a previously iterated position.
    /// Clock rollback yields no work and never rewinds that cursor.
    pub fn due(&self, committed: i64, observed_at: i64) -> Result<PlanPage, ScheduleError> {
        self.aligned(committed)?;
        let watermark = observed_at
            .checked_sub(self.lateness)
            .ok_or(ScheduleError::Bounds)?;
        let end = if watermark <= committed {
            committed
        } else {
            // Two i64 endpoints differ by at most 2^64-1. The positive
            // quotient product is <= delta, and the sum lies between origin
            // and watermark; all intermediate arithmetic therefore fits i128.
            let delta = i128::from(watermark) - i128::from(self.origin);
            let ticks = delta / i128::from(self.cadence);
            i64::try_from(i128::from(self.origin) + ticks * i128::from(self.cadence))?
        };
        Ok(self.page(committed, end, false))
    }
    /// Explicit replay beyond allowed lateness, one original evaluation endpoint
    /// at a time. New snapshots are new work; retry keeps the original manifest.
    /// Replay cannot advance the forward checkpoint.
    pub fn backfill(&self, from: i64, to: i64, committed: i64) -> Result<PlanPage, ScheduleError> {
        self.aligned(from)?;
        self.aligned(to)?;
        self.aligned(committed)?;
        if from >= to {
            return Err(ScheduleError::InvalidPolicy);
        }
        if to > committed {
            return Err(ScheduleError::UncommittedReplay);
        }
        Ok(self.page(from, to, true))
    }
    /// Determine due work on the deployment cadence with a signed nanosecond clock.
    pub fn due_nanos(&self, committed: i64, observed_at: i64) -> Result<PlanPage, ScheduleError> {
        let mut page = self.nanosecond_schedule()?.due(committed, observed_at)?;
        page.nanos = true;
        Ok(page)
    }
    /// Replay nanosecond observations on this deployment's original cadence.
    pub fn backfill_nanos(
        &self,
        from: i64,
        to: i64,
        committed: i64,
    ) -> Result<PlanPage, ScheduleError> {
        let mut page = self.nanosecond_schedule()?.backfill(from, to, committed)?;
        page.nanos = true;
        Ok(page)
    }
    fn nanosecond_schedule(&self) -> Result<Self, ScheduleError> {
        let scale = |t: i64| t.checked_mul(1000).ok_or(ScheduleError::Bounds);
        Ok(Self {
            origin: scale(self.origin)?,
            cadence: scale(self.cadence)?,
            lateness: scale(self.lateness)?,
            history: scale(self.history)?,
            session_history: self.session_history.map(scale).transpose()?,
            page_limit: self.page_limit,
        })
    }
    fn page(&self, from: i64, to: i64, backfill: bool) -> PlanPage {
        PlanPage {
            nanos: false,
            next_from: from,
            to,
            cadence: self.cadence,
            history: self.history,
            session_history: self.session_history,
            remaining: self.page_limit,
            backfill,
            failed: false,
        }
    }
}

/// Constant-size planning state, independent of the length of the backlog.
pub struct PlanPage {
    nanos: bool,
    next_from: i64,
    to: i64,
    cadence: i64,
    history: i64,
    session_history: Option<i64>,
    remaining: u16,
    backfill: bool,
    failed: bool,
}
impl PlanPage {
    /// Intervals not emitted by this page. This is a planning continuation,
    /// never proof of successful execution or a value to persist as progress.
    pub fn unplanned_range(&self) -> Option<(i64, i64)> {
        (self.next_from < self.to).then_some((self.next_from, self.to))
    }
}
impl Iterator for PlanPage {
    type Item = Result<ScheduledInterval, ScheduleError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.remaining == 0 || self.next_from >= self.to {
            return None;
        }
        let result = (|| {
            let end = self
                .next_from
                .checked_add(self.cadence)
                .ok_or(ScheduleError::Bounds)?;
            let mut window = match self.session_history {
                Some(origin) => {
                    ScanWindow::with_session_history(self.next_from, end, self.history, origin)?
                }
                None => ScanWindow::new(self.next_from, end, self.history)?,
            };
            if self.nanos {
                window = window.into_nanos();
            }
            self.next_from = end;
            self.remaining = self.remaining.checked_sub(1).ok_or(ScheduleError::Bounds)?;
            Ok(ScheduledInterval {
                window,
                backfill: self.backfill,
            })
        })();
        if result.is_err() {
            self.failed = true;
        }
        Some(result)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(usize::from(self.remaining)))
    }
}
impl FusedIterator for PlanPage {}

#[derive(Clone, Copy)]
pub struct ScheduledInterval {
    window: ScanWindow,
    backfill: bool,
}
impl ScheduledInterval {
    pub fn window(&self) -> ScanWindow {
        self.window
    }
    pub fn is_backfill(&self) -> bool {
        self.backfill
    }
}
