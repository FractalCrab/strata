use serde::{Deserialize, Serialize};

/// A stable 64-bit key for an entity (a user, an account, a ticker).
///
/// Built from the entity's string id with FNV-1a, which is stable across
/// processes and machines. `std`'s `DefaultHasher` is not, so it must never
/// be used for anything written to disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityKey(pub u64);

impl EntityKey {
    /// Hash a string id into a key.
    pub fn from_id(id: &str) -> Self {
        const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const PRIME: u64 = 0x0000_0100_0000_01b3;
        let mut h = OFFSET;
        for b in id.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(PRIME);
        }
        EntityKey(h)
    }

    /// The storage bucket this entity lives in, out of `buckets`.
    ///
    /// An entity always maps to the same bucket, so buckets can be joined
    /// independently and in parallel.
    pub fn bucket(self, buckets: u16) -> u16 {
        assert!(buckets > 0, "bucket count must be positive");
        // Mix the bits first so sequential ids still spread evenly.
        let mixed = self.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        ((mixed >> 32) % u64::from(buckets)) as u16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashing_is_stable() {
        // Known FNV-1a 64 value: guards against an accidental change of hash,
        // which would silently re-bucket all stored data.
        assert_eq!(EntityKey::from_id("a").0, 0xaf63_dc4c_8601_ec8c);
        assert_eq!(EntityKey::from_id("user_42"), EntityKey::from_id("user_42"));
    }

    #[test]
    fn buckets_are_in_range() {
        for i in 0..1000 {
            assert!(EntityKey(i).bucket(64) < 64);
        }
    }
}
