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
    /// Run a pipeline from configuration file
    Run {
        /// Path to the pipeline configuration file (YAML)
        #[arg(value_name = "CONFIG")]
        config: PathBuf,
    },
    /// Validate a pipeline configuration file
    Validate {
        /// Path to the pipeline configuration file (YAML)
        #[arg(value_name = "CONFIG")]
        config: PathBuf,
    },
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
        Commands::Validate { config } => cmd_validate(config),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Run a pipeline from configuration
async fn cmd_run(config_path: PathBuf) -> Result<()> {
    tracing::info!(path = %config_path.display(), "Loading pipeline configuration");

    let mut pipeline = Pipeline::from_file(&config_path)?;
    pipeline.build()?;
    pipeline.run().await?;

    Ok(())
}

/// Validate a pipeline configuration
fn cmd_validate(config_path: PathBuf) -> Result<()> {
    tracing::info!(path = %config_path.display(), "Validating pipeline configuration");

    let config = PipelineConfig::from_file(&config_path)?;

    println!("✓ Configuration is valid");
    println!("  Pipeline: {}", config.name);
    println!("  Sources:  {} defined", config.sources.len());
    println!("  Transforms: {} defined", config.transforms.len());
    println!("  Sinks:    {} defined", config.sinks.len());

    Ok(())
}
