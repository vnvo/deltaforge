//! DeltaForge patch: MariaDB's `client_ed25519` authentication.
//!
//! The response is an Ed25519 signature of the server's scramble, with the
//! password in place of the 32-byte seed (RFC 8032 5.1.6, any password
//! length): the SHA-512 of the password gives the secret scalar (first half,
//! clamped) and the nonce prefix (second half).

use curve25519_dalek::scalar::clamp_integer;
use curve25519_dalek::{EdwardsPoint, Scalar};
use sha2::{Digest, Sha512};

/// The 64-byte `client_ed25519` response (R || S) to `scramble`.
pub fn ed25519_response(password: &[u8], scramble: &[u8]) -> [u8; 64] {
    let h = Sha512::digest(password);
    let mut secret = [0u8; 32];
    secret.copy_from_slice(&h[..32]);
    let s = Scalar::from_bytes_mod_order(clamp_integer(secret));
    let a = EdwardsPoint::mul_base(&s).compress();
    let r = Scalar::from_bytes_mod_order_wide(
        &Sha512::new()
            .chain_update(&h[32..])
            .chain_update(scramble)
            .finalize()
            .into(),
    );
    let big_r = EdwardsPoint::mul_base(&r).compress();
    let k = Scalar::from_bytes_mod_order_wide(
        &Sha512::new()
            .chain_update(big_r.as_bytes())
            .chain_update(a.as_bytes())
            .chain_update(scramble)
            .finalize()
            .into(),
    );
    let big_s = r + k * s;
    let mut out = [0u8; 64];
    out[..32].copy_from_slice(big_r.as_bytes());
    out[32..].copy_from_slice(big_s.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::ed25519_response;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    #[test]
    fn the_response_is_64_bytes_and_deterministic() {
        let a = ed25519_response(b"secret", &[7u8; 32]);
        assert_eq!(a.len(), 64);
        assert_eq!(a, ed25519_response(b"secret", &[7u8; 32]));
    }

    #[test]
    fn another_scramble_gives_another_response() {
        assert_ne!(
            ed25519_response(b"secret", &[1u8; 32]),
            ed25519_response(b"secret", &[2u8; 32])
        );
    }

    #[test]
    fn the_response_matches_the_reference_vector() {
        // mysql_common 0.35 `create_response_for_ed25519(b"secret", &[1; 32])`.
        assert_eq!(
            hex(&ed25519_response(b"secret", &[1u8; 32])),
            "808dde04d591ac48d9ae73057961e06397f664b8cfe61feed7dc57b9c60031b7\
             8f2035d51063ed34737e475f4989bde625c8ea4565405c08de91066cf55cfb0a"
        );
    }
}
