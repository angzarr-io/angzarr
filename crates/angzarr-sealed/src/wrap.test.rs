//! Data keys: sealing under one, wrapping it under a key-encryption key, and
//! shredding. Why: crypto-shredding is only real if destroying the key (or
//! its wrapped record) makes what it sealed unrecoverable, and a wrapped key
//! must not move to another subject.

use super::*;
use crate::testkit::{key_id, DATA, SECRET};
use crate::Plaintext;
use crate::{Aead, Algorithm, Kdf, Kem};

const SUBJECT: &[u8] = b"projects/p/sessions/s";

fn kek() -> KeyEncryptionKey {
    KeyEncryptionKey::from_bytes([3; 32])
}

#[test]
fn a_wrapped_data_key_unwraps_to_a_key_that_opens_what_the_original_sealed() {
    let data = DataKey::generate().expect("generate");
    let sealed = data.seal(&key_id(), DATA, SECRET).expect("seal");
    let wrapped = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    let again = unwrap(&kek(), &wrapped, SUBJECT).expect("unwrap");
    assert_eq!(again.open(&sealed, DATA), Ok(Plaintext::from(SECRET)));
}

#[test]
fn a_wrapped_key_names_its_key_and_carries_a_nonce_and_a_tag_and_not_the_key() {
    let data = DataKey::from_bytes([5; 32]);
    let wrapped = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    assert_eq!(wrapped.key_id, key_id().as_str());
    assert_eq!(wrapped.nonce.len(), 12);
    assert_eq!(wrapped.ciphertext.len(), 32 + 16);
    assert!(!wrapped.ciphertext.windows(32).any(|w| w == [5u8; 32]));
}

#[test]
fn two_wraps_of_one_key_differ() {
    let data = DataKey::from_bytes([5; 32]);
    let a = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    let b = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    assert_ne!(a.nonce, b.nonce);
    assert_ne!(a.ciphertext, b.ciphertext);
}

#[test]
fn each_changed_field_of_a_wrapped_key_fails_to_unwrap() {
    let data = DataKey::from_bytes([5; 32]);
    let good = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");

    let mut w = good.clone();
    let mut c = w.ciphertext.to_vec();
    c[0] ^= 1;
    w.ciphertext = c.into();
    assert_eq!(unwrap(&kek(), &w, SUBJECT).unwrap_err(), WrapError::Failed);

    let mut w = good.clone();
    let mut n = w.nonce.to_vec();
    n[0] ^= 1;
    w.nonce = n.into();
    assert_eq!(unwrap(&kek(), &w, SUBJECT).unwrap_err(), WrapError::Failed);

    let mut w = good.clone();
    w.key_id = "kek/other".to_string();
    assert_eq!(unwrap(&kek(), &w, SUBJECT).unwrap_err(), WrapError::Failed);

    assert_eq!(
        unwrap(&kek(), &good, b"projects/p/sessions/other").unwrap_err(),
        WrapError::Failed
    );
}

#[test]
fn another_key_encryption_key_does_not_unwrap() {
    let data = DataKey::from_bytes([5; 32]);
    let wrapped = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    let other = KeyEncryptionKey::from_bytes([4; 32]);
    assert_eq!(
        unwrap(&other, &wrapped, SUBJECT).unwrap_err(),
        WrapError::Failed
    );
}

#[test]
fn a_wrong_size_nonce_is_malformed_not_a_panic() {
    let data = DataKey::from_bytes([5; 32]);
    let mut wrapped = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    wrapped.nonce = vec![0; 11].into();
    assert_eq!(
        unwrap(&kek(), &wrapped, SUBJECT).unwrap_err(),
        WrapError::Malformed {
            field: "nonce",
            why: "not 12 bytes"
        }
    );
}

#[test]
fn a_data_key_sealed_value_fails_each_tamper() {
    let data = DataKey::from_bytes([5; 32]);
    let good = data.seal(&key_id(), DATA, SECRET).expect("seal");
    assert!(good.encapsulated_key.is_empty());
    assert_eq!(good.nonce.len(), 12);

    let mut s = good.clone();
    let mut c = s.ciphertext.to_vec();
    c[0] ^= 1;
    s.ciphertext = c.into();
    assert_eq!(data.open(&s, DATA), Err(OpenError::Failed));

    let mut s = good.clone();
    let mut n = s.nonce.to_vec();
    n[0] ^= 1;
    s.nonce = n.into();
    assert_eq!(data.open(&s, DATA), Err(OpenError::Failed));

    let mut s = good.clone();
    s.key_id = "other".to_string();
    assert_eq!(data.open(&s, DATA), Err(OpenError::Failed));

    assert_eq!(data.open(&good, b"another field"), Err(OpenError::Failed));
    assert_eq!(
        DataKey::from_bytes([6; 32]).open(&good, DATA),
        Err(OpenError::Failed)
    );
}

#[test]
fn a_destroyed_data_key_seals_and_opens_nothing() {
    let mut data = DataKey::from_bytes([5; 32]);
    let sealed = data.seal(&key_id(), DATA, SECRET).expect("seal");
    data.destroy();
    assert!(data.is_destroyed());
    assert_eq!(data.open(&sealed, DATA), Err(OpenError::KeyDestroyed));
    assert_eq!(
        data.seal(&key_id(), DATA, SECRET).unwrap_err(),
        SealError::KeyDestroyed
    );
}

/// The shred: nothing but the wrapped record and the key-encryption key
/// recovers a data key; with the record gone (or the key-encryption key
/// replaced), the sealed value is unrecoverable by any key tried.
#[test]
fn shredding_the_wrapped_record_leaves_the_sealed_value_unrecoverable() {
    let data = DataKey::generate().expect("generate");
    let sealed = data.seal(&key_id(), DATA, SECRET).expect("seal");
    let wrapped = wrap(&kek(), &key_id(), SUBJECT, &data).expect("wrap");
    drop(data);
    drop(wrapped);
    let guess = DataKey::from_bytes([0; 32]);
    assert_eq!(guess.open(&sealed, DATA), Err(OpenError::Failed));
}

#[test]
fn the_keys_debug_renders_no_byte() {
    let data = DataKey::from_bytes([0xab; 32]);
    let kek = KeyEncryptionKey::from_bytes([0xcd; 32]);
    for shown in [format!("{data:?}"), format!("{kek:?}")] {
        assert!(
            !shown.contains("171") && !shown.contains("205"),
            "no decimal bytes: {shown}"
        );
        assert!(
            !shown.contains("abab") && !shown.contains("cdcd"),
            "{shown}"
        );
    }
}

/// Why: a fresh key must not read as destroyed, or a caller that checks
/// before use would refuse every key.
#[test]
fn a_fresh_data_key_is_not_destroyed_and_a_destroyed_one_says_so_in_debug() {
    let mut data = DataKey::from_bytes([5; 32]);
    assert!(!data.is_destroyed());
    assert!(format!("{data:?}").contains("destroyed: false"));
    data.destroy();
    assert!(format!("{data:?}").contains("destroyed: true"));
}

/// Why: a data-key seal names exactly its suite (no kem, no kdf,
/// ChaCha20-Poly1305), and a value naming another suite is refused.
#[test]
fn a_data_key_seal_names_its_algorithm_and_refuses_another() {
    let data = DataKey::from_bytes([5; 32]);
    let mut sealed = data.seal(&key_id(), DATA, SECRET).expect("seal");
    assert_eq!(
        sealed.algorithm,
        Some(Algorithm {
            kem: Kem::Unspecified.into(),
            kdf: Kdf::Unspecified.into(),
            aead: Aead::Chacha20Poly1305.into()
        })
    );
    sealed.algorithm = Some(crate::suite());
    assert_eq!(
        data.open(&sealed, DATA),
        Err(OpenError::UnsupportedAlgorithm)
    );
}

#[test]
fn the_key_encryption_keys_debug_names_the_type() {
    assert!(format!("{:?}", kek()).contains("KeyEncryptionKey"));
}

/// Why: a data-key value has no encapsulated key, so a non-empty one is a
/// second encoding of the same value: refused, not ignored.
#[test]
fn a_data_key_value_with_an_encapsulated_key_is_malformed() {
    let data = DataKey::from_bytes([5; 32]);
    let mut sealed = data.seal(&key_id(), DATA, SECRET).expect("seal");
    sealed.encapsulated_key = vec![1; 32].into();
    assert_eq!(
        data.open(&sealed, DATA),
        Err(OpenError::Malformed {
            field: "encapsulated_key",
            why: "not empty"
        })
    );
}

/// Why: a data key's algorithm is bound into every value it seals (its
/// encoding on the wire, its numbers in the aad), so its encoding must never
/// change: a value sealed under a data key before any edit to how the
/// algorithm is spelled still decodes, re-encodes to the same bytes, names
/// the same algorithm, and opens.
#[test]
fn a_data_key_value_sealed_before_encodes_and_opens_the_same() {
    use crate::testkit::unhex;
    use prost::Message;
    const ALGORITHM: &str = "1801";
    const SEALED: &str = concat!(
        "0a106c61756e636865722f323032362d313112021801220c8dad1289a59c80",
        "37119a7a1c2a30c5d20426d29fa592fcdd1212b6566e737fb4d9d23d74c0cff7",
        "0221facb2f9b1a3f0691168caad8350fa784b7ef7abd74",
    );
    assert_eq!(data_key_algorithm().encode_to_vec(), unhex(ALGORITHM));
    let data = DataKey::from_bytes([5; 32]);
    let fresh = data.seal(&key_id(), DATA, SECRET).expect("seal");
    assert_eq!(
        fresh.algorithm.expect("an algorithm").encode_to_vec(),
        unhex(ALGORITHM)
    );
    let sealed = Sealed::decode(&unhex(SEALED)[..]).expect("a Sealed");
    assert_eq!(sealed.encode_to_vec(), unhex(SEALED));
    assert_eq!(sealed.algorithm, Some(data_key_algorithm()));
    assert_eq!(data.open(&sealed, DATA), Ok(Plaintext::from(SECRET)));
}
