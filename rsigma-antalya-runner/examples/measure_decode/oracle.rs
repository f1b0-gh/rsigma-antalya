//! Independent value checks for the fixed synthetic qualification queries.
use super::Error;
use arrow_array::{
    Array, DictionaryArray, ListArray, RecordBatch, StringArray, UInt64Array, types::*,
};
use arrow_schema::DataType;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    Scalar,
    Nested,
    Dictionary,
}
impl Shape {
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value {
            "scalar" => Ok(Self::Scalar),
            "nested" => Ok(Self::Nested),
            "dictionary" => Ok(Self::Dictionary),
            _ => Err(Error::Arguments),
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Scalar => "scalar",
            Self::Nested => "nested",
            Self::Dictionary => "dictionary",
        }
    }
    pub fn sql(self) -> &'static str {
        match self {
            Self::Scalar => {
                "SELECT number, repeat('x', 128) AS payload FROM numbers({rows:UInt64})"
            }
            Self::Nested => {
                "SELECT number, [repeat('x', 128), repeat('y', 16)] AS payload FROM numbers({rows:UInt64})"
            }
            Self::Dictionary => {
                "SELECT number, toLowCardinality(if(number % 2 = 0, repeat('x', 128), repeat('y', 128))) AS payload FROM numbers({rows:UInt64})"
            }
        }
    }
    pub fn logical_row_bytes(self) -> u64 {
        match self {
            Self::Nested => 152,
            Self::Scalar | Self::Dictionary => 136,
        }
    }
}
fn repeated(value: &str, byte: u8, len: usize) -> Result<(), Error> {
    if value.len() != len || !value.bytes().all(|v| v == byte) {
        return Err(Error::Content);
    }
    Ok(())
}
pub fn validate(batch: &RecordBatch, shape: Shape, start: u64) -> Result<u64, Error> {
    let [numbers, payloads] = batch.columns() else {
        return Err(Error::Content);
    };
    let numbers = numbers
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or(Error::Content)?;
    if numbers.len() != payloads.len() {
        return Err(Error::Content);
    }
    for (row, number) in numbers.iter().enumerate() {
        let expected = start
            .checked_add(u64::try_from(row).map_err(|_| Error::Content)?)
            .ok_or(Error::Content)?;
        if number != Some(expected) || payloads.is_null(row) {
            return Err(Error::Content);
        }
        match shape {
            Shape::Scalar => {
                let values = payloads
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or(Error::Content)?;
                repeated(values.value(row), b'x', 128)?;
            }
            Shape::Nested => {
                let lists = payloads
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or(Error::Content)?;
                let child = lists.value(row);
                let values = child
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or(Error::Content)?;
                let mut iter = values.iter();
                repeated(iter.next().flatten().ok_or(Error::Content)?, b'x', 128)?;
                repeated(iter.next().flatten().ok_or(Error::Content)?, b'y', 16)?;
                if iter.next().is_some() {
                    return Err(Error::Content);
                }
            }
            Shape::Dictionary => {
                repeated(
                    dictionary_text(payloads.as_ref(), row)?,
                    if expected % 2 == 0 { b'x' } else { b'y' },
                    128,
                )?;
            }
        }
    }
    u64::try_from(batch.num_rows()).map_err(|_| Error::Content)
}
fn dictionary_text(array: &dyn Array, row: usize) -> Result<&str, Error> {
    // All indexes below are checked before Arrow's indexing accessors.
    if row >= array.len() || array.is_null(row) {
        return Err(Error::Content);
    }
    macro_rules! value {
        ($kind:ty) => {{
            let dictionary = array
                .as_any()
                .downcast_ref::<DictionaryArray<$kind>>()
                .ok_or(Error::Content)?;
            let index = dictionary.key(row).ok_or(Error::Content)?;
            let values = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or(Error::Content)?;
            if index >= values.len() || values.is_null(index) {
                return Err(Error::Content);
            }
            Ok(values.value(index))
        }};
    }
    let DataType::Dictionary(key, _) = array.data_type() else {
        return Err(Error::Content);
    };
    match key.as_ref() {
        DataType::Int8 => value!(Int8Type),
        DataType::Int16 => value!(Int16Type),
        DataType::Int32 => value!(Int32Type),
        DataType::Int64 => value!(Int64Type),
        DataType::UInt8 => value!(UInt8Type),
        DataType::UInt16 => value!(UInt16Type),
        DataType::UInt32 => value!(UInt32Type),
        DataType::UInt64 => value!(UInt64Type),
        _ => Err(Error::Content),
    }
}
