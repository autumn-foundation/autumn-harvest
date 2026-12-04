//! The HTTP client builder for this crate.
//!
//! Reqwest 0.13 builds rustls with no crypto provider, by the
//! `rustls-no-provider` feature. Reqwest reads the process default provider.
//! This crate installs `autumn_harvest::pq_tls`, which offers a hybrid
//! post-quantum key exchange first (issue #2865).
//!
//! Reqwest panics when it builds a client and no provider is installed. So every
//! client in this crate starts from [`client_builder`].

/// Return a [`reqwest::ClientBuilder`] with a process crypto provider in place.
///
/// This installs the post-quantum provider when the process has no provider.
/// A provider that an embedder installed first stays in place, and a warning
/// says so when it offers no post-quantum group first.
pub fn client_builder() -> reqwest::ClientBuilder {
    autumn_harvest::pq_tls::install_default();
    reqwest::Client::builder()
}

#[cfg(test)]
mod tests {
    /// A missing provider panics in reqwest, so this test proves the install.
    #[test]
    fn the_builder_builds_a_client() {
        assert!(super::client_builder().build().is_ok());
    }
}
