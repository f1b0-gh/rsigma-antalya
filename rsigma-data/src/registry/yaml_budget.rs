//! Account for the work of materializing YAML values, including alias copies.

use super::RegistryError;
use serde::{Deserializer, de};
use std::fmt;

/// Charge every value and scalar byte across the effective collection before
/// RSigma constructs its AST. This measures expanded input, not process RSS.
pub(super) const MAX_EXPANDED_YAML: usize = 4 * 1024 * 1024;
const MAX_DEPTH: usize = 128;
const NODE_COST: usize = 64;

pub(super) fn charge(remaining: &mut usize, size: usize) -> Result<(), RegistryError> {
    *remaining = remaining.checked_sub(size).ok_or(RegistryError::Limit)?;
    Ok(())
}

pub(super) fn measure(
    document: yaml_serde::Deserializer<'_>,
    remaining: &mut usize,
    syntax_error: impl FnOnce(yaml_serde::Error) -> RegistryError,
) -> Result<usize, RegistryError> {
    let initial = *remaining;
    let mut meter = Meter {
        remaining: initial,
        exceeded: false,
    };
    let result = de::DeserializeSeed::deserialize(
        Node {
            meter: &mut meter,
            depth: 0,
        },
        document,
    );
    if meter.exceeded {
        return Err(RegistryError::Limit);
    }
    result.map_err(syntax_error)?;
    *remaining = meter.remaining;
    Ok(initial - *remaining)
}

struct Meter {
    remaining: usize,
    exceeded: bool,
}
impl Meter {
    fn exceeds<E: de::Error>(&mut self) -> E {
        self.exceeded = true;
        E::custom("expanded registry YAML exceeds the preparation budget")
    }

    fn spend<E: de::Error>(&mut self, amount: usize) -> Result<(), E> {
        self.remaining = self
            .remaining
            .checked_sub(amount)
            .ok_or_else(|| self.exceeds())?;
        Ok(())
    }
}

struct Node<'a> {
    meter: &'a mut Meter,
    depth: usize,
}
impl Node<'_> {
    fn child(&mut self) -> Node<'_> {
        Node {
            meter: self.meter,
            depth: self.depth + 1,
        }
    }
}

impl<'de> de::DeserializeSeed<'de> for Node<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        if self.depth > MAX_DEPTH {
            return Err(self.meter.exceeds());
        }
        self.meter.spend(NODE_COST)?;
        deserializer.deserialize_any(self)
    }
}

impl<'de> de::Visitor<'de> for Node<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("YAML within the registry preparation budget")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<(), E> {
        self.meter.spend(text.len())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: Deserializer<'de>>(mut self, value: D) -> Result<(), D::Error> {
        de::DeserializeSeed::deserialize(self.child(), value)
    }

    fn visit_seq<A: de::SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(self.child())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: de::MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        while map.next_key_seed(self.child())?.is_some() {
            map.next_value_seed(self.child())?;
        }
        Ok(())
    }

    fn visit_enum<A: de::EnumAccess<'de>>(mut self, tagged: A) -> Result<(), A::Error> {
        use de::VariantAccess;
        let (_, value) = tagged.variant_seed(self.child())?;
        value.newtype_variant_seed(self.child())
    }
}
