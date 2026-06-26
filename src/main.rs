mod sas;
mod parquet;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use colored::Colorize;
use std::path::PathBuf;

/// sas2parquet — convert SAS7BDAT files to Parquet
///
/// Reads the SAS7BDAT binary format directly (no SAS license required)
/// and writes columnar Parquet files ready for AWS Glue / Athena.
///
/// S3 paths (s3://bucket/key) are supported when AWS credentials are
/// available in the environment (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
/// or an IAM role).
#[derive(Parser)]
#[command(name = "sas2parquet", version = "0.1.0")]
#[command(about = "Convert SAS7BDAT files to Parquet (supports local and S3 paths)")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Convert a SAS7BDAT file to Parquet
    Convert {
        /// Input path: local file or s3://bucket/key
        input: String,

        /// Output path: local file or s3://bucket/key (.parquet)
        output: String,

        /// Row group size (rows per Parquet row group, default: 100_000)
        #[arg(long, default_value_t = 100_000)]
        row_group_size: usize,

        /// Print progress every N rows (0 = silent)
        #[arg(long, default_value_t = 10_000)]
        progress: usize,
    },

    /// Print column names, types and metadata without converting
    Inspect {
        /// Input path: local file or s3://bucket/key
        input: String,
    },

    /// Print a sample of rows as a table
    Sample {
        /// Input path: local file or s3://bucket/key
        input: String,

        /// Number of rows to display
        #[arg(short, long, default_value_t = 10)]
        rows: usize,
    },
}

fn resolve_input(path: &str) -> Result<Vec<u8>> {
    if let Some(s3_path) = path.strip_prefix("s3://") {
        read_s3(s3_path)
    } else {
        Ok(std::fs::read(path)?)
    }
}

/// Minimal S3 GET via presigned-URL style raw HTTP.
/// For production use, swap this for aws-sdk-s3 + tokio.
fn read_s3(s3_path: &str) -> Result<Vec<u8>> {
    // s3_path = "bucket/key/to/file.sas7bdat"
    let (bucket, key) = s3_path
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("Invalid S3 path: expected bucket/key, got '{}'", s3_path))?;

    // Build a minimal unsigned GET request against the S3 REST API.
    // In practice this works with public buckets or when running inside an EC2/Glue
    // job that inherits an IAM role via the instance metadata service.
    // For signed requests, integrate aws-sdk-s3 (see README).
    let url = format!("https://{}.s3.amazonaws.com/{}", bucket, key);

    // We use std::process::Command to shell out to curl so we don't need
    // a heavy HTTP crate.  Replace with reqwest/hyper for a pure-Rust impl.
    let output = std::process::Command::new("curl")
        .args(["--silent", "--fail", "--output", "-", &url])
        .output()?;

    if !output.status.success() {
        bail!(
            "S3 GET failed for {}\nHint: set AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY or use an IAM role.\nFor private buckets use: aws s3 cp {} /tmp/input.sas7bdat && sas2parquet convert /tmp/input.sas7bdat ...",
            url, s3_path
        );
    }

    Ok(output.stdout)
}

fn write_output(path: &str, data: &[u8]) -> Result<()> {
    if let Some(s3_path) = path.strip_prefix("s3://") {
        write_s3(s3_path, data)
    } else {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(std::fs::write(path, data)?)
    }
}

fn write_s3(s3_path: &str, data: &[u8]) -> Result<()> {
    let (bucket, key) = s3_path
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("Invalid S3 path: '{}'", s3_path))?;

    let url = format!("https://{}.s3.amazonaws.com/{}", bucket, key);
    let tmp = "/tmp/sas2parquet_upload.parquet";
    std::fs::write(tmp, data)?;

    let output = std::process::Command::new("curl")
        .args(["--silent", "--fail", "-X", "PUT", "--data-binary", &format!("@{}", tmp), &url])
        .output()?;

    if !output.status.success() {
        bail!("S3 PUT failed for {}", url);
    }
    Ok(())
}

fn cmd_inspect(input: &str) -> Result<()> {
    let bytes = resolve_input(input)?;
    let dataset = sas::parse(&bytes)?;

    println!("{}", "── SAS7BDAT Metadata ─────────────────────────".blue().bold());
    println!("  File        : {}", input.cyan());
    println!("  Dataset name: {}", dataset.meta.dataset_name.yellow());
    println!("  SAS version : {}", dataset.meta.sas_release.dimmed());
    println!("  Created     : {}", dataset.meta.date_created.dimmed());
    println!("  Rows        : {}", dataset.rows.len().to_string().yellow().bold());
    println!("  Columns     : {}", dataset.columns.len().to_string().yellow().bold());
    println!();
    println!(
        "  {:<30} {:<12} {:<8}",
        "Column".bold(),
        "Type".bold(),
        "Length".bold()
    );
    println!("  {}", "─".repeat(54));
    for col in &dataset.columns {
        println!(
            "  {:<30} {:<12} {:<8}",
            col.name.cyan(),
            col.col_type.label().green(),
            col.length.to_string().dimmed()
        );
    }

    Ok(())
}

fn cmd_sample(input: &str, n: usize) -> Result<()> {
    let bytes = resolve_input(input)?;
    let dataset = sas::parse(&bytes)?;

    let headers: Vec<&str> = dataset.columns.iter().map(|c| c.name.as_str()).collect();
    println!("{}", "── Columns ───────────────────────────────────".blue().bold());
    println!("  {}", headers.join("  │  ").cyan());
    println!("{}", "── Sample rows ───────────────────────────────".blue().bold());

    for (i, row) in dataset.rows.iter().take(n).enumerate() {
        let vals: Vec<String> = row.iter().map(|v| v.display()).collect();
        println!("  {}  {}", format!("#{}", i + 1).yellow(), vals.join("  │  "));
    }

    eprintln!(
        "\n  {} Showing {}/{} rows",
        "→".green(),
        dataset.rows.len().min(n),
        dataset.rows.len()
    );
    Ok(())
}

fn cmd_convert(input: &str, output: &str, row_group_size: usize, progress: usize) -> Result<()> {
    let bytes = resolve_input(input)?;

    eprint!("{} Parsing SAS7BDAT...", "→".blue());
    let dataset = sas::parse(&bytes)?;
    eprintln!(" {} ({} rows, {} cols)", "done".green(), dataset.rows.len(), dataset.columns.len());

    eprint!("{} Writing Parquet...", "→".blue());
    let parquet_bytes = parquet::write(&dataset, row_group_size, progress)?;
    eprintln!(" {}", "done".green());

    write_output(output, &parquet_bytes)?;

    let kb = parquet_bytes.len() / 1024;
    println!(
        "{} Converted {} → {} ({} KB)",
        "✓".green().bold(),
        input.cyan(),
        output.cyan(),
        kb.to_string().yellow()
    );
    Ok(())
}

fn main() {
    let cli = Cli::parse();

    let result = match &cli.command {
        Commands::Inspect { input } => cmd_inspect(input),
        Commands::Sample { input, rows } => cmd_sample(input, *rows),
        Commands::Convert { input, output, row_group_size, progress } => {
            cmd_convert(input, output, *row_group_size, *progress)
        }
    };

    if let Err(e) = result {
        eprintln!("{} {}", "error:".red().bold(), e);
        std::process::exit(1);
    }
}
