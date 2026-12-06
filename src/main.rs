mod activity;
mod api;
mod app;
mod bounded_lines;
mod config;
mod config_parsers;
mod configuration;
mod denylist;
mod docker;
mod firewall;
mod http;
mod logging;
mod quota;
mod server_lifecycle;
mod server_registry;
mod service;
mod sftp;
mod shutdown;
#[cfg(test)]
mod test_support;
mod volume_fs;
mod workflow;

use anyhow::Result;

use crate::app::DaemonApp;
use crate::config::DaemonConfig;

#[tokio::main]
async fn main() -> Result<()> {
    run(std::env::args().skip(1)).await
}

async fn run(args: impl IntoIterator<Item = String>) -> Result<()> {
    let options = CliOptions::parse(args)?;

    if options.help {
        print_help();
        return Ok(());
    }

    // Newer rustls releases deprecate the ring provider (no post-quantum key exchange). It stays
    // until the aws-lc-rs provider builds for every release target, riscv64 included.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    provider
        .install_default()
        .map_err(|_| anyhow::anyhow!("failed to install rustls crypto provider"))?;

    let mut config = DaemonConfig::load()?;
    logging::init(&config.logging, options.log_level_override())?;
    match raise_open_file_limit() {
        Ok((before, after)) if after > before => {
            tracing::info!(before, after, "raised the open file limit");
        }
        Ok(_) => {}
        Err(error) => tracing::warn!(%error, "could not raise the open file limit"),
    }
    if let Err(error) = config::secure_local_config_permissions() {
        tracing::warn!(error = %error, "failed to check daemon config permissions");
    }

    if options.configure {
        config.clear_enrollment()?;
    }

    let config = configuration::ensure_configured(config).await?;

    let app = DaemonApp::new(config);

    app.run().await
}

#[derive(Debug, Default, PartialEq, Eq)]
struct CliOptions {
    configure: bool,
    debug: bool,
    help: bool,
}

impl CliOptions {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut options = Self::default();

        for arg in args {
            match arg.as_str() {
                "--configure" => {
                    options.configure = true;
                }
                "--debug" | "-d" => {
                    options.debug = true;
                }
                "--help" | "-h" => {
                    options.help = true;
                }
                _ => {
                    anyhow::bail!("unknown argument: {arg}");
                }
            }
        }

        Ok(options)
    }

    fn log_level_override(&self) -> Option<&'static str> {
        if self.debug { Some("debug") } else { None }
    }
}

fn print_help() {
    println!("skyportd {}", env!("CARGO_PKG_VERSION"));
    println!();
    println!("Usage: skyportd [OPTIONS]");
    println!();
    println!("Options:");
    println!("      --configure  Re-run the configuration prompt");
    println!("  -d, --debug      Enable verbose debug logging");
    println!("  -h, --help       Show this help message");
}

/// Raises the soft open-file limit to the hard limit, as Go does for Wings.
///
/// Every running server holds a `docker logs --follow` process and its pipes,
/// so the usual soft limit of 1024 runs out at a few hundred servers. Returns
/// the soft limit before and after.
fn raise_open_file_limit() -> std::io::Result<(libc::rlim_t, libc::rlim_t)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit only writes into the struct it is given.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let before = limit.rlim_cur;
    // macOS refuses a soft limit above OPEN_MAX even when the hard one is unlimited.
    let target = if cfg!(target_os = "macos") {
        limit.rlim_max.min(10_240)
    } else {
        limit.rlim_max
    };
    if target <= limit.rlim_cur {
        return Ok((before, before));
    }
    limit.rlim_cur = target;
    // SAFETY: setrlimit only reads the struct it is given.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((before, target))
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_open_file_limit_is_raised_to_the_hard_limit() {
        let (before, after) = super::raise_open_file_limit().unwrap();
        assert!(after >= before);
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(
            unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
            0
        );
        assert_eq!(limit.rlim_cur, after);
        // A second call has nothing left to raise.
        assert_eq!(super::raise_open_file_limit().unwrap(), (after, after));
    }

    use super::*;

    mod process_tests;

    #[test]
    fn parse_configure_flag() {
        let options = CliOptions::parse(["--configure".to_string()]).unwrap();

        assert_eq!(
            options,
            CliOptions {
                configure: true,
                debug: false,
                help: false,
            }
        );
    }

    #[test]
    fn parse_debug_flag() {
        let options = CliOptions::parse(["--debug".to_string()]).unwrap();

        assert_eq!(
            options,
            CliOptions {
                configure: false,
                debug: true,
                help: false,
            }
        );
        assert_eq!(options.log_level_override(), Some("debug"));
    }

    #[test]
    fn parse_help_flag() {
        let options = CliOptions::parse(["--help".to_string()]).unwrap();

        assert_eq!(
            options,
            CliOptions {
                configure: false,
                debug: false,
                help: true,
            }
        );
    }

    #[test]
    fn reject_unknown_flags() {
        let error = CliOptions::parse(["--verbose".to_string()]).unwrap_err();

        assert!(error.to_string().contains("unknown argument"));
    }
}
