//! Send pools are lazily bound to one continuously driven HTTP actor runtime.
use anyhow::{Result, ensure};
use std::sync::OnceLock;

pub struct OwnedClient {
    state: OnceLock<(tokio::runtime::Id, reqwest::Client)>,
    build: fn() -> Result<reqwest::Client>,
}
impl Default for OwnedClient {
    fn default() -> Self {
        Self::with_factory(crate::venues::http)
    }
}
impl OwnedClient {
    /// Construction still occurs on the owning runtime. Fixtures use a local
    /// no-proxy builder so workstation proxy settings cannot alter the wire test.
    pub fn with_factory(build: fn() -> Result<reqwest::Client>) -> Self {
        Self {
            state: OnceLock::new(),
            build,
        }
    }
    pub fn client(&self) -> Result<&reqwest::Client> {
        let id = tokio::runtime::Handle::try_current()?.id();
        if self.state.get().is_none() {
            let client = (self.build)()?;
            let _ = self.state.set((id, client));
        }
        let (owner, client) = self.state.get().expect("initialized send pool");
        ensure!(*owner == id, "send pool accessed from a foreign runtime");
        Ok(client)
    }
}
