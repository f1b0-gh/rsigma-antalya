//! Deterministic partitions of the sorted fixture inventory.
use std::{num::NonZeroUsize, str::FromStr};

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct Shard {
    index: usize,
    count: NonZeroUsize,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("shard must be INDEX/COUNT with zero-based INDEX")]
    Format,
    #[error("invalid shard integer")]
    Integer(#[from] std::num::ParseIntError),
    #[error("shard count must be positive")]
    ZeroCount,
    #[error("shard index {index} must be below count {count}")]
    Index { index: usize, count: usize },
}

impl FromStr for Shard {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self, Error> {
        let (index, count) = text.split_once('/').ok_or(Error::Format)?;
        let index = index.parse()?;
        let count = NonZeroUsize::new(count.parse()?).ok_or(Error::ZeroCount)?;
        if index >= count.get() {
            return Err(Error::Index {
                index,
                count: count.get(),
            });
        }
        Ok(Self { index, count })
    }
}

impl Shard {
    pub fn contains(self, ordinal: usize) -> bool {
        ordinal % self.count.get() == self.index
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn partitions_cover_every_fixture_exactly_once() -> crate::Result<()> {
        let cases = crate::load_cases()?;
        for count in [1, 2, 3, 4, 7] {
            let shards = (0..count)
                .map(|index| format!("{index}/{count}").parse::<Shard>())
                .collect::<Result<Vec<_>, _>>()?;
            for ordinal in 0..cases.len() {
                assert_eq!(shards.iter().filter(|s| s.contains(ordinal)).count(), 1);
            }
        }
        Ok(())
    }
    #[test]
    fn invalid_partition_cannot_omit_the_inventory() {
        for text in [
            "",
            "0",
            "0/0",
            "1/1",
            "-1/4",
            "0/4/2",
            "0/999999999999999999999999999",
        ] {
            assert!(text.parse::<Shard>().is_err(), "{text}");
        }
    }
}
