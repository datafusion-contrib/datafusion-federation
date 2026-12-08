use datafusion::common::config::{ConfigExtension, ConfigOptions};
use datafusion::common::extensions_options;

extensions_options! {
    /// Session options of DataFusion Federation, under the `federation` prefix.
    ///
    /// Register them with `SessionConfig::with_option_extension` to set them by key or with SQL
    /// `SET`. `default_session_state` registers the defaults.
    pub struct FederationOptions {
        /// Push the dynamic filters of joins and TopK into the SQL sent to remotes whose
        /// executor supports it. DataFusion still evaluates them locally. Off by default.
        pub dynamic_filter_pushdown: bool, default = false
    }
}

impl ConfigExtension for FederationOptions {
    const PREFIX: &'static str = "federation";
}

impl FederationOptions {
    /// The options registered in `config`, or the defaults if none are.
    pub fn from_config(config: &ConfigOptions) -> Self {
        config.extensions.get::<Self>().cloned().unwrap_or_default()
    }
}
