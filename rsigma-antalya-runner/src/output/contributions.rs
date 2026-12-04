//! Borrowed complete correlation inputs and bounded canonical evidence encoding.
use super::*;
use arrow_array::{
    Array, BinaryArray, Int64Array, LargeBinaryArray, LargeStringArray, ListArray, RecordBatch,
    StringArray, StructArray,
};
use serde::ser::SerializeSeq;
use std::io::{self, Write};

const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Text<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
}
impl<'a> Text<'a> {
    fn new(array: &'a dyn Array) -> Result<Self, OutputError> {
        let value = array.as_any();
        if let Some(a) = value.downcast_ref() {
            Ok(Self::Utf8(a))
        } else if let Some(a) = value.downcast_ref() {
            Ok(Self::LargeUtf8(a))
        } else if let Some(a) = value.downcast_ref() {
            Ok(Self::Binary(a))
        } else if let Some(a) = value.downcast_ref() {
            Ok(Self::LargeBinary(a))
        } else {
            Err(OutputError::Evidence)
        }
    }
    fn read(self, row: usize, limit: usize) -> Result<&'a str, OutputError> {
        let array: &dyn Array = match self {
            Self::Utf8(a) => a,
            Self::LargeUtf8(a) => a,
            Self::Binary(a) => a,
            Self::LargeBinary(a) => a,
        };
        if row >= array.len() || array.is_null(row) {
            return Err(OutputError::Evidence);
        }
        let bytes = match self {
            Self::Utf8(a) => a.value(row).as_bytes(),
            Self::LargeUtf8(a) => a.value(row).as_bytes(),
            Self::Binary(a) => a.value(row),
            Self::LargeBinary(a) => a.value(row),
        };
        if bytes.is_empty() || bytes.len() > limit {
            return Err(OutputError::Limit);
        }
        std::str::from_utf8(bytes).map_err(|source| crate::alerts::AlertError::Utf8(source).into())
    }
}

#[derive(Clone, Copy)]
pub(super) struct Contributions<'a> {
    detection: Text<'a>,
    event_id: Text<'a>,
    timestamp: &'a Int64Array,
    start: usize,
    end: usize,
}
#[derive(Serialize)]
struct Contribution<'a> {
    detection: &'a str,
    event_id: &'a str,
    timestamp: i64,
}
impl<'a> Contributions<'a> {
    pub(super) fn validate_schema(schema: &arrow_schema::Schema) -> Result<(), OutputError> {
        use arrow_schema::DataType;
        let mut matching = schema
            .fields()
            .iter()
            .filter(|f| f.name() == "__rsigma_contributions");
        let field = matching.next().ok_or(OutputError::Evidence)?;
        if matching.next().is_some() {
            return Err(OutputError::Evidence);
        }
        let DataType::List(item) = field.data_type() else {
            return Err(OutputError::Evidence);
        };
        let DataType::Struct(fields) = item.data_type() else {
            return Err(OutputError::Evidence);
        };
        if fields.len() != 3 {
            return Err(OutputError::Evidence);
        }
        for (index, (field, name)) in fields
            .iter()
            .zip(["detection", "event_id", "timestamp"])
            .enumerate()
        {
            let correct_type = if index == 2 {
                field.data_type() == &DataType::Int64
            } else {
                matches!(
                    field.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
                )
            };
            if field.name() != name || !correct_type {
                return Err(OutputError::Evidence);
            }
        }
        Ok(())
    }

    pub(super) fn read(batch: &'a RecordBatch, row: usize) -> Result<Self, OutputError> {
        let schema = batch.schema();
        let mut fields = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == "__rsigma_contributions");
        let (index, _) = fields.next().ok_or(OutputError::Evidence)?;
        if fields.next().is_some() {
            return Err(OutputError::Evidence);
        }
        let list = batch
            .columns()
            .get(index)
            .and_then(|a| a.as_any().downcast_ref::<ListArray>())
            .ok_or(OutputError::Evidence)?;
        if row >= list.len() || list.is_null(row) {
            return Err(OutputError::Evidence);
        }
        let offsets = list.value_offsets();
        let start = usize::try_from(*offsets.get(row).ok_or(OutputError::Evidence)?)
            .map_err(|_| OutputError::Evidence)?;
        let end = usize::try_from(*offsets.get(row + 1).ok_or(OutputError::Evidence)?)
            .map_err(|_| OutputError::Evidence)?;
        let len = end.checked_sub(start).ok_or(OutputError::Evidence)?;
        if len == 0
            || len > rsigma_convert::backends::clickhouse::MAX_CORRELATION_CONTRIBUTIONS as usize
        {
            return Err(OutputError::Limit);
        }
        let values = list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or(OutputError::Evidence)?;
        if end > values.len()
            || values.fields().len() != 3
            || !values
                .fields()
                .iter()
                .zip(["detection", "event_id", "timestamp"])
                .all(|(f, name)| f.name() == name)
        {
            return Err(OutputError::Evidence);
        }
        let column = |index: usize| {
            values
                .columns()
                .get(index)
                .map(|a| a.as_ref())
                .ok_or(OutputError::Evidence)
        };
        let set = Self {
            detection: Text::new(column(0)?)?,
            event_id: Text::new(column(1)?)?,
            timestamp: column(2)?
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or(OutputError::Evidence)?,
            start,
            end,
        };
        let mut previous: Option<(&str, &str)> = None;
        for index in start..end {
            if values.is_null(index) {
                return Err(OutputError::Evidence);
            }
            let entry = set.entry(index)?;
            let key = (entry.detection, entry.event_id);
            if previous.is_some_and(|prior| prior >= key) {
                return Err(OutputError::Evidence);
            }
            previous = Some(key);
        }
        Ok(set)
    }
    fn entry(self, row: usize) -> Result<Contribution<'a>, OutputError> {
        if row >= self.timestamp.len() || self.timestamp.is_null(row) {
            return Err(OutputError::Evidence);
        }
        Ok(Contribution {
            detection: self
                .detection
                .read(row, crate::alerts::MAX_DETECTION_NAME_BYTES)?,
            event_id: self.event_id.read(row, crate::alerts::MAX_EVENT_ID_BYTES)?,
            timestamp: self.timestamp.value(row),
        })
    }
    pub(super) fn len(self) -> usize {
        self.end - self.start
    }
}
impl Serialize for Contributions<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.len()))?;
        for row in self.start..self.end {
            sequence.serialize_element(&self.entry(row).map_err(serde::ser::Error::custom)?)?;
        }
        sequence.end()
    }
}

/// Complete normalized inputs to this correlation occurrence. Entries borrow
/// the accounted verified Arrow result. They include all participating detection
/// matches, not a minimal temporal chain or only values counted by an aggregate.
/// LO must publish these exact bytes and retain their original source references.
#[derive(Serialize)]
pub struct ContributionManifest<'a> {
    version: u8,
    scope: EvidenceScope<'a>,
    events: Contributions<'a>,
}
/// Content metadata only; it proves neither storage nor publication acceptance.
pub struct ContributionDigest {
    digest: [u8; 32],
    bytes: u64,
    events: u64,
}
impl ContributionDigest {
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn events(&self) -> u64 {
        self.events
    }
}
impl<'a> ContributionManifest<'a> {
    #[cfg(test)]
    pub(super) fn new(scope: EvidenceScope<'a>, events: Contributions<'a>) -> Self {
        Self::with_unit(scope, events, false)
    }
    pub(super) fn with_unit(
        scope: EvidenceScope<'a>,
        events: Contributions<'a>,
        nanos: bool,
    ) -> Self {
        Self {
            version: if nanos { 2 } else { 1 },
            scope,
            events,
        }
    }
    /// Canonical field/entry order, at most 64 MiB, streamed without another
    /// history buffer. On error, discard any partially staged bytes. This does
    /// not flush, publish, accept or release evidence.
    pub fn write(&self, output: &mut impl Write) -> Result<ContributionDigest, OutputError> {
        let mut writer = Bounded {
            output,
            hash: Sha256::new(),
            used: 0,
            limited: false,
        };
        // Coalesce serde's small writes before hashing and staging. Draining
        // into_inner does not flush the caller. Disarm a failed buffer so Drop
        // cannot retry writes after the first error.
        let mut buffered = io::BufWriter::with_capacity(8192, &mut writer);
        let result = match serde_json::to_writer(&mut buffered, self) {
            Ok(()) => buffered.into_inner().map(|_| ()).map_err(|error| {
                let (cause, buffered) = error.into_parts();
                let _ = buffered.into_parts();
                OutputError::Write(cause)
            }),
            Err(error) => {
                let _ = buffered.into_parts();
                Err(if error.is_io() {
                    OutputError::Write(error.into())
                } else {
                    OutputError::Encoding(error)
                })
            }
        };
        if writer.limited {
            return Err(OutputError::Limit);
        }
        result?;
        Ok(ContributionDigest {
            digest: writer.hash.finalize().into(),
            bytes: writer.used as u64,
            events: self.events.len() as u64,
        })
    }
    pub fn digest(&self) -> Result<ContributionDigest, OutputError> {
        self.write(&mut io::sink())
    }
}
struct Bounded<'a, W> {
    output: &'a mut W,
    hash: Sha256,
    used: usize,
    limited: bool,
}
impl<W: Write> Write for Bounded<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_BYTES.saturating_sub(self.used) {
            self.limited = true;
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let count = self.output.write(bytes)?;
        let written = bytes.get(..count).ok_or(io::ErrorKind::InvalidData)?;
        self.used += count;
        self.hash.update(written);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}
