use super::{HotCopyError, MAX_PLAN_BYTES};
use std::io;

struct Bounded {
    bytes: Vec<u8>,
    refusal: Option<HotCopyError>,
}
impl io::Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|len| len > MAX_PLAN_BYTES)
        {
            self.refusal = Some(HotCopyError::Limit);
            return Err(io::Error::other("hot-copy encoding limit"));
        }
        if let Err(error) = self.bytes.try_reserve(bytes.len()) {
            self.refusal = Some(HotCopyError::Allocation(error));
            return Err(io::Error::other("hot-copy buffer reservation failed"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(super) fn encode(value: &impl serde::Serialize) -> Result<Vec<u8>, HotCopyError> {
    let mut output = Bounded {
        bytes: Vec::new(),
        refusal: None,
    };
    let result = serde_json::to_writer(&mut output, value);
    if let Some(error) = output.refusal {
        return Err(error);
    }
    result?;
    Ok(output.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn byte_limit_includes_escaping_and_quotes() -> Result<(), HotCopyError> {
        assert_eq!(
            encode(&"x".repeat(MAX_PLAN_BYTES - 2))?.len(),
            MAX_PLAN_BYTES
        );
        assert!(matches!(
            encode(&"x".repeat(MAX_PLAN_BYTES - 1)),
            Err(HotCopyError::Limit)
        ));
        assert!(matches!(
            encode(&"\"".repeat(MAX_PLAN_BYTES / 2)),
            Err(HotCopyError::Limit)
        ));
        Ok(())
    }
}
