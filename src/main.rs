//! pipeflow CLI - Configuration-driven data pipeline runner

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use pipeflow::prelude::*;

/// A lightweight, configuration-driven data pipeline framework
#[derive(Parser)]
#[command(name = "pipeflow")]
#[command(version, about, long_about = None)]
struct Cli {
    /// Enable verbose output
    #[arg(short, long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run from configuration file
    Run {
        /// Path to configuration file (YAML)
        #[arg(value_name = "CONFIG", required = true)]
        config: PathBuf,
    },
    /// Configuration management commands
    Config {
        #[command(subcommand)]
        command: ConfigCommands,
    },
}

#[derive(Subcommand)]
enum ConfigCommands {
    /// Validate configuration file
    Validate {
        /// Path to configuration file (YAML)
        #[arg(value_name = "CONFIG", required = true)]
        config: PathBuf,
    },
    /// Show effective configuration (with defaults applied)
    Show {
        /// Path to configuration file (YAML)
        #[arg(value_name = "CONFIG", required = true)]
        config: PathBuf,
        /// Output format
        #[arg(short, long, default_value = "yaml")]
        format: OutputFormat,
    },
}

/// Output format for config command
#[derive(Clone, Copy, Default, clap::ValueEnum)]
enum OutputFormat {
    #[default]
    Yaml,
    Json,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    // Initialize tracing
    if cli.verbose {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .init();
    }

    let result = match cli.command {
        Commands::Run { config } => cmd_run(config).await,
        Commands::Config { command } => match command {
            ConfigCommands::Validate { config } => cmd_validate(config),
            ConfigCommands::Show { config, format } => cmd_show(config, format),
        },
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Run from configuration
async fn cmd_run(path: PathBuf) -> Result<()> {
    tracing::info!(config = ?path, "Loading configuration");

    let config = Config::from_file(&path)?;
    let mut engine = Engine::from_config(config)?;
    engine.build().await?;
    engine.run().await?;

    Ok(())
}

/// Validate configuration
fn cmd_validate(path: PathBuf) -> Result<()> {
    tracing::info!(config = ?path, "Validating configuration");

    let config = Config::from_file(&path)?;

    println!("✓ Configuration is valid");
    println!("  Sources:    {} defined", config.pipeline.sources.len());
    println!("  Transforms: {} defined", config.pipeline.transforms.len());
    println!("  Sinks:      {} defined", config.pipeline.sinks.len());

    Ok(())
}

/// Show effective configuration
fn cmd_show(path: PathBuf, format: OutputFormat) -> Result<()> {
    tracing::info!(config = ?path, "Loading configuration");

    let config = Config::from_file(&path)?;

    let output = match format {
        OutputFormat::Yaml => serde_yaml::to_string(&config)?,
        OutputFormat::Json => serde_json::to_string_pretty(&config)?,
    };

    println!("{}", output);
    Ok(())
}
