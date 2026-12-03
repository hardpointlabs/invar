//! Generating and parsing ObjectIds
//! (`mongo/papertrail/research/bson-type-system.md`, §4.7).
//!
//! An ObjectId is 12 bytes:
//!
//! ```text
//! bytes[0..4]   Unix timestamp in seconds, big endian
//! bytes[4..9]   5 random bytes, chosen once per process
//! bytes[9..12]  counter, big endian, starting at a random value and
//!               incremented for every id this process generates
//! ```
//!
//! The textual form is 24 hex digits, written in lower case.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::LazyLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub use bson::oid::ObjectId;

/// The counter is three bytes wide and wraps.
const COUNTER_MASK: u32 = 0x00FF_FFFF;

struct Generator {
    process_unique: [u8; 5],
    counter: AtomicU32,
}

static GENERATOR: LazyLock<Generator> = LazyLock::new(|| {
    let mut seed = [0u8; 8];
    rand::rand_core::Rng::fill_bytes(&mut rand::rng(), &mut seed);
    let mut process_unique = [0u8; 5];
    process_unique.copy_from_slice(&seed[..5]);
    let counter = u32::from_be_bytes([0, seed[5], seed[6], seed[7]]);
    Generator {
        process_unique,
        counter: AtomicU32::new(counter),
    }
});

/// A new ObjectId for the current time.
pub fn generate() -> ObjectId {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // The field is 32 bits wide; it wraps in 2106, as the format defines.
    generate_at(secs as u32)
}

/// A new ObjectId with the given timestamp (seconds since the Unix epoch).
pub fn generate_at(timestamp: u32) -> ObjectId {
    let g = &*GENERATOR;
    let count = g.counter.fetch_add(1, Ordering::Relaxed) & COUNTER_MASK;
    ObjectId::from_bytes(assemble(timestamp, g.process_unique, count))
}

fn assemble(timestamp: u32, process_unique: [u8; 5], counter: u32) -> [u8; 12] {
    let mut b = [0u8; 12];
    b[..4].copy_from_slice(&timestamp.to_be_bytes());
    b[4..9].copy_from_slice(&process_unique);
    b[9..].copy_from_slice(&counter.to_be_bytes()[1..]);
    b
}

/// The timestamp an ObjectId was generated at, in seconds since the Unix
/// epoch.
pub fn timestamp(id: &ObjectId) -> u32 {
    let b = id.bytes();
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// Why a string is not an ObjectId.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("an ObjectId is 24 hex digits, got {0} characters")]
    Length(usize),
    #[error("an ObjectId is 24 hex digits, found {0:?}")]
    NotHex(char),
}

/// Parses the 24-hex-digit form. Either case is accepted.
pub fn parse_hex(s: &str) -> Result<ObjectId, ParseError> {
    let chars = s.chars().count();
    if chars != 24 || s.len() != 24 {
        return Err(ParseError::Length(chars));
    }
    let digit = |c: u8| -> Result<u8, ParseError> {
        match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            b'A'..=b'F' => Ok(c - b'A' + 10),
            _ => Err(ParseError::NotHex(c as char)),
        }
    };
    let mut out = [0u8; 12];
    // The length check above leaves no remainder.
    let (pairs, _) = s.as_bytes().as_chunks::<2>();
    for (i, [hi, lo]) in pairs.iter().enumerate() {
        out[i] = (digit(*hi)? << 4) | digit(*lo)?;
    }
    Ok(ObjectId::from_bytes(out))
}

/// The 24-hex-digit, lower-case form.
pub fn to_hex(id: &ObjectId) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(24);
    for b in id.bytes() {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 0x0F) as usize] as char);
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn layout_is_timestamp_process_counter() {
        let b = assemble(0x0102_0304, [5, 6, 7, 8, 9], 0x000A_0B0C);
        assert_eq!(b, [1, 2, 3, 4, 5, 6, 7, 8, 9, 0x0A, 0x0B, 0x0C]);
    }

    #[test]
    fn generated_ids_carry_the_timestamp() {
        let id = generate_at(1_700_000_000);
        assert_eq!(timestamp(&id), 1_700_000_000);
        let now = generate();
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as u32;
        assert!(secs - timestamp(&now) <= 1);
    }

    #[test]
    fn ids_share_the_process_bytes_and_count_up() {
        let a = generate_at(7).bytes();
        let b = generate_at(7).bytes();
        assert_eq!(a[4..9], b[4..9]);
        let count = |b: [u8; 12]| u32::from_be_bytes([0, b[9], b[10], b[11]]);
        // Other tests generate ids concurrently, so b is after a, not
        // necessarily right after it.
        assert_ne!(count(a), count(b));
    }

    #[test]
    fn counter_keeps_its_low_three_bytes() {
        let b = assemble(0, [0; 5], 0x01AB_CDEF);
        assert_eq!(&b[9..], &[0xAB, 0xCD, 0xEF]);
        assert_eq!((0x00FF_FFFF + 1) & COUNTER_MASK, 0);
    }

    #[test]
    fn ids_are_unique_across_threads() {
        let handles: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..1000).map(|_| generate_at(1)).collect::<Vec<_>>()))
            .collect();
        let mut seen = HashSet::new();
        for h in handles {
            for id in h.join().unwrap() {
                assert!(seen.insert(id.bytes()));
            }
        }
    }

    #[test]
    fn hex_round_trip() {
        let id = ObjectId::from_bytes([
            0x5f, 0x0a, 0x1b, 0x2c, 0x3d, 0x4e, 0x5f, 0x60, 0x71, 0x82, 0x93, 0xa4,
        ]);
        assert_eq!(to_hex(&id), "5f0a1b2c3d4e5f60718293a4");
        assert_eq!(parse_hex("5f0a1b2c3d4e5f60718293a4").unwrap(), id);
        assert_eq!(parse_hex("5F0A1B2C3D4E5F60718293A4").unwrap(), id);
        let fresh = generate();
        assert_eq!(parse_hex(&to_hex(&fresh)).unwrap(), fresh);
    }

    #[test]
    fn rejects_bad_hex() {
        assert_eq!(parse_hex(""), Err(ParseError::Length(0)));
        assert_eq!(
            parse_hex("5f0a1b2c3d4e5f60718293a"),
            Err(ParseError::Length(23))
        );
        assert_eq!(
            parse_hex("5f0a1b2c3d4e5f60718293a4b"),
            Err(ParseError::Length(25))
        );
        assert_eq!(
            parse_hex("5f0a1b2c3d4e5f60718293ag"),
            Err(ParseError::NotHex('g'))
        );
        // 24 bytes, but not 24 characters.
        assert_eq!(
            parse_hex("5f0a1b2c3d4e5f60718293é"),
            Err(ParseError::Length(23))
        );
    }
}
