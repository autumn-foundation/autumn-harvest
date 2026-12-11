//! The plugin contract and the [`Plugin`] implementation.

use autumn_web::app::AppBuilder;
use autumn_web::plugin::Plugin;
use autumn_web::plugin_contract::PluginContract;

#[cfg(feature = "sqlite")]
use crate::config::HarvestRuntimeConfig;

use super::HarvestPlugin;

/// The route group of each Harvest route, for `[roles.<name>] mount`.
pub const HARVEST_ROUTE_GROUP: &str = "harvest";

/// The `autumn-web` series this crate supports.
///
/// It must equal the `autumn-web` requirement in this crate's `Cargo.toml`.
/// A unit test enforces that, so a dependency bump cannot leave it stale.
pub const AUTUMN_WEB_REQUIREMENT: &str = "0.11";

/// The compatibility contract that [`HarvestPlugin`] declares to Autumn.
///
/// Harvest does not release in lockstep with Autumn, so the contract names an
/// explicit `autumn-web` range, not `lockstep_contract`.
#[must_use]
pub fn harvest_plugin_contract() -> PluginContract {
    PluginContract::new(env!("CARGO_PKG_NAME"))
        .plugin_version(env!("CARGO_PKG_VERSION"))
        .autumn_web(AUTUMN_WEB_REQUIREMENT)
}

impl Plugin for HarvestPlugin {
    /// Declares the `autumn-web` range that Harvest supports.
    ///
    /// `AppBuilder::plugin` panics at registration when the host framework is
    /// outside this range. `autumn plugin-check` fails a plugin with no range.
    fn contract(&self) -> Option<PluginContract> {
        Some(harvest_plugin_contract())
    }

    /// Puts each Harvest route in the group [`HARVEST_ROUTE_GROUP`].
    ///
    /// `autumn-web` 0.10 uses this name in `[roles.<name>] mount = [...]`.
    /// The default is the Rust type path, which an operator cannot guess and
    /// which a module rename changes. A role that mounts groups must name
    /// `harvest`, or it serves no Harvest route, the readiness probe
    /// included.
    fn route_group(&self) -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed(HARVEST_ROUTE_GROUP)
    }

    fn build(self, app: AppBuilder) -> AppBuilder {
        #[cfg(feature = "sqlite")]
        {
            let mode = HarvestRuntimeConfig::load()
                .unwrap_or_else(|error| panic!("cannot load the Harvest configuration: {error}"))
                .mode;
            match crate::sqlite::backend_for(mode) {
                crate::sqlite::Backend::Sqlite => self.build_sqlite(app),
                crate::sqlite::Backend::Postgres => self.build_postgres_on_sqlite(app, mode),
            }
        }
        #[cfg(not(feature = "sqlite"))]
        {
            self.build_postgres(app)
        }
    }
}
