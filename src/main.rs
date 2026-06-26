mod sas;
mod parquet;
mod parquet_reader;
mod glue;
mod schema_infer;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use colored::Colorize;

/// sas-pipeline — full AWS ingestion pipeline
///
/// Converts SAS7BDAT files to Parquet and registers them in the AWS Glue Catalog.
/// Supports local and s3:// paths throughout.
///
/// Typical workflow:
///   1. sas-pipeline convert  s3://raw/data.sas7bdat  s3://curated/data.parquet
///   2. sas-pipeline register s3://curated/data.parquet --database mydb --table mytable
///
///   Or in one shot:
///   sas-pipeline run s3://raw/data.sas7bdat s3://curated/ --database mydb
#[derive(Parser)]
#[command(name = "sas-pipeline", version = "0.1.0")]
#[command(about = "SAS7BDAT → Parquet → Glue Catalog ingestion pipeline (supports s3://)")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    // ── Conversion ────────────────────────────────────────────────────────────

    /// Convert a SAS7BDAT file to Parquet
    Convert {
        /// Input:  local path or s3://bucket/key.sas7bdat
        input: String,
        /// Output: local path or s3://bucket/key.parquet
        output: String,
        /// Rows per Parquet row group
        #[arg(long, default_value_t = 100_000)]
        row_group_size: usize,
        /// Print progress every N rows (0 = silent)
        #[arg(long, default_value_t = 10_000)]
        progress: usize,
    },

    /// Inspect a SAS7BDAT file — show columns and metadata without converting
    Inspect {
        /// Input: local path or s3://bucket/key.sas7bdat
        input: String,
    },

    /// Print a sample of rows from a SAS7BDAT file
    Sample {
        /// Input: local path or s3://bucket/key.sas7bdat
        input: String,
        #[arg(short, long, default_value_t = 10)]
        rows: usize,
    },

    // ── Glue ─────────────────────────────────────────────────────────────────

    /// Infer Glue schema from a Parquet or CSV file
    Schema {
        /// Input: local path or s3://bucket/key
        input: String,
        /// Auto-detected from extension; override with this flag
        #[arg(long)]
        format: Option<InputFormat>,
        /// Output style
        #[arg(long, default_value = "table")]
        output: SchemaOutput,
        /// Rows to sample for type inference (CSV only)
        #[arg(long, default_value_t = 500)]
        sample_rows: usize,
        /// Table name in generated DDL (defaults to filename stem)
        #[arg(long)]
        table: Option<String>,
        /// S3 location to embed in DDL
        #[arg(long)]
        location: Option<String>,
    },

    /// Print raw Parquet footer metadata (row groups, encodings, compression)
    ParquetMeta {
        /// Input: local path or s3://bucket/key.parquet
        input: String,
    },

    /// Register a Parquet file as a Glue Catalog table
    Register {
        /// Parquet file: local path or s3://bucket/key.parquet
        input: String,
        /// Glue database name
        #[arg(long)]
        database: String,
        /// Table name (defaults to filename stem)
        #[arg(long)]
        table: Option<String>,
        /// S3 location for the table (defaults to parent prefix of input)
        #[arg(long)]
        location: Option<String>,
        /// Output Terraform HCL instead of DDL
        #[arg(long)]
        terraform: bool,
        /// Terraform resource name (used with --terraform)
        #[arg(long, default_value = "glue_table")]
        resource: String,
    },

    // ── Full pipeline ─────────────────────────────────────────────────────────

    /// Run the full pipeline: SAS7BDAT → Parquet → Glue Catalog (one command)
    Run {
        /// SAS7BDAT input: local path or s3://bucket/key.sas7bdat
        input: String,
        /// S3 output prefix for the Parquet file (e.g. s3://curated/dataset/)
        output_prefix: String,
        /// Glue database to register the table in
        #[arg(long)]
        database: String,
        /// Table name (defaults to input filename stem)
        #[arg(long)]
        table: Option<String>,
        /// Rows per Parquet row group
        #[arg(long, default_value_t = 100_000)]
        row_group_size: usize,
    },
}

#[derive(ValueEnum, Clone, Debug)]
enum InputFormat { Parquet, Csv }

#[derive(ValueEnum, Clone, Debug)]
enum SchemaOutput { Table, Json, Ddl }

// ── S3 I/O ────────────────────────────────────────────────────────────────────

fn resolve_input(path: &str) -> Result<Vec<u8>> {
    if let Some(s3) = path.strip_prefix("s3://") {
        s3_get(s3)
    } else {
        Ok(std::fs::read(path)?)
    }
}

fn write_output(path: &str, data: &[u8]) -> Result<()> {
    if let Some(s3) = path.strip_prefix("s3://") {
        s3_put(s3, data)
    } else {
        if let Some(p) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(p)?;
        }
        Ok(std::fs::write(path, data)?)
    }
}

fn s3_get(s3_path: &str) -> Result<Vec<u8>> {
    let (bucket, key) = s3_path.split_once('/').ok_or_else(|| {
        anyhow::anyhow!("Invalid S3 path — expected bucket/key, got '{}'", s3_path)
    })?;
    let url = format!("https://{}.s3.amazonaws.com/{}", bucket, key);
    let out = std::process::Command::new("curl")
        .args(["--silent", "--fail", "--output", "-", &url])
        .output()?;
    if !out.status.success() {
        anyhow::bail!(
            "S3 GET failed: {}\nTip: ensure AWS credentials are set, or copy the file locally first:\n  aws s3 cp s3://{} /tmp/input.sas7bdat",
            url, s3_path
        );
    }
    Ok(out.stdout)
}

fn s3_put(s3_path: &str, data: &[u8]) -> Result<()> {
    let (bucket, key) = s3_path.split_once('/').ok_or_else(|| {
        anyhow::anyhow!("Invalid S3 path: '{}'", s3_path)
    })?;
    let url = format!("https://{}.s3.amazonaws.com/{}", bucket, key);
    let tmp = "/tmp/sas_pipeline_upload.parquet";
    std::fs::write(tmp, data)?;
    let out = std::process::Command::new("curl")
        .args(["--silent", "--fail", "-X", "PUT", "--data-binary", &format!("@{}", tmp), &url])
        .output()?;
    if !out.status.success() {
        anyhow::bail!("S3 PUT failed: {}", url);
    }
    Ok(())
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn stem(path: &str) -> String {
    let base = path.split('/').last().unwrap_or(path);
    base.split('.').next().unwrap_or(base).to_string()
}

fn parent_prefix(path: &str) -> String {
    match path.rfind('/') {
        Some(i) => path[..=i].to_string(),
        None    => "./".to_string(),
    }
}

fn detect_format(path: &str, hint: &Option<InputFormat>) -> InputFormat {
    if let Some(f) = hint { return f.clone(); }
    let lower = path.to_lowercase();
    if lower.ends_with(".parquet") || lower.ends_with(".parq") {
        InputFormat::Parquet
    } else {
        InputFormat::Csv
    }
}

// ── Command handlers ──────────────────────────────────────────────────────────

fn cmd_convert(input: &str, output: &str, row_group_size: usize, progress: usize) -> Result<()> {
    let bytes = resolve_input(input)?;

    eprint!("{} Parsing SAS7BDAT...", "→".blue());
    let dataset = sas::parse(&bytes)?;
    eprintln!(" {} ({} rows, {} cols)", "done".green(), dataset.rows.len(), dataset.columns.len());

    eprint!("{} Writing Parquet...", "→".blue());
    let parquet_bytes = parquet::write(&dataset, row_group_size, progress)?;
    eprintln!(" {}", "done".green());

    write_output(output, &parquet_bytes)?;

    println!(
        "{} {} → {} ({} KB)",
        "✓".green().bold(), input.cyan(), output.cyan(),
        (parquet_bytes.len() / 1024).to_string().yellow()
    );
    Ok(())
}

fn cmd_inspect(input: &str) -> Result<()> {
    let bytes   = resolve_input(input)?;
    let dataset = sas::parse(&bytes)?;

    println!("{}", "── SAS7BDAT Metadata ─────────────────────────────".blue().bold());
    println!("  File        : {}", input.cyan());
    println!("  Dataset name: {}", dataset.meta.dataset_name.yellow());
    println!("  SAS version : {}", dataset.meta.sas_release.dimmed());
    println!("  Created     : {}", dataset.meta.date_created.dimmed());
    println!("  Rows        : {}", dataset.rows.len().to_string().yellow().bold());
    println!("  Columns     : {}", dataset.columns.len().to_string().yellow().bold());
    println!();
    println!("  {:<30} {:<12} {:<8}", "Column".bold(), "Type".bold(), "Length".bold());
    println!("  {}", "─".repeat(54));
    for col in &dataset.columns {
        println!(
            "  {:<30} {:<12} {:<8}",
            col.name.cyan(), col.col_type.label().green(), col.length.to_string().dimmed()
        );
    }
    Ok(())
}

fn cmd_sample(input: &str, n: usize) -> Result<()> {
    let bytes   = resolve_input(input)?;
    let dataset = sas::parse(&bytes)?;

    let headers: Vec<&str> = dataset.columns.iter().map(|c| c.name.as_str()).collect();
    println!("{}", "── Columns ───────────────────────────────────────".blue().bold());
    println!("  {}", headers.join("  │  ").cyan());
    println!("{}", "── Sample rows ───────────────────────────────────".blue().bold());
    for (i, row) in dataset.rows.iter().take(n).enumerate() {
        let vals: Vec<String> = row.iter().map(|v| v.display()).collect();
        println!("  {}  {}", format!("#{}", i + 1).yellow(), vals.join("  │  "));
    }
    eprintln!("\n  {} Showing {}/{} rows", "→".green(), dataset.rows.len().min(n), dataset.rows.len());
    Ok(())
}

fn cmd_schema(
    input: &str,
    format: &Option<InputFormat>,
    output: &SchemaOutput,
    sample_rows: usize,
    table_name: Option<&str>,
    location: Option<&str>,
) -> Result<()> {
    let bytes   = resolve_input(input)?;
    let fmt     = detect_format(input, format);
    let tname   = table_name.unwrap_or(&stem(input)).to_string();
    let loc     = location.unwrap_or(input);

    let columns = match fmt {
        InputFormat::Parquet => parquet_reader::infer_schema(&bytes)?,
        InputFormat::Csv     => schema_infer::from_csv(&bytes, sample_rows)?,
    };

    let gfmt = match fmt {
        InputFormat::Parquet => glue::TableFormat::Parquet,
        InputFormat::Csv     => glue::TableFormat::Csv,
    };

    match output {
        SchemaOutput::Table => print_schema_table(&tname, &columns, loc),
        SchemaOutput::Json  => println!("{}", serde_json::to_string_pretty(&columns)?),
        SchemaOutput::Ddl   => glue::print_ddl(&tname, &columns, loc, &gfmt),
    }
    Ok(())
}

fn cmd_parquet_meta(input: &str) -> Result<()> {
    let bytes = resolve_input(input)?;
    parquet_reader::print_meta(&bytes)
}

fn cmd_register(
    input: &str,
    database: &str,
    table: Option<&str>,
    location: Option<&str>,
    terraform: bool,
    resource: &str,
) -> Result<()> {
    let bytes   = resolve_input(input)?;
    let tname   = table.unwrap_or(&stem(input)).to_string();
    let loc     = location.map(|s| s.to_string())
                          .unwrap_or_else(|| parent_prefix(input));

    let columns = parquet_reader::infer_schema(&bytes)?;

    if terraform {
        glue::print_terraform(resource, database, &tname, &columns, &loc, &glue::TableFormat::Parquet);
    } else {
        glue::print_ddl(&tname, &columns, &loc, &glue::TableFormat::Parquet);
    }

    eprintln!(
        "\n{} Schema for '{}' in database '{}' — {} columns",
        "✓".green().bold(), tname.cyan(), database.yellow(), columns.len()
    );
    eprintln!("  Paste the DDL above into the Glue Console, or run it via Athena.");
    Ok(())
}

fn cmd_run(
    input: &str,
    output_prefix: &str,
    database: &str,
    table: Option<&str>,
    row_group_size: usize,
) -> Result<()> {
    let tname  = table.unwrap_or(&stem(input)).to_string();
    let output = format!("{}{}.parquet",
        if output_prefix.ends_with('/') { output_prefix.to_string() } else { format!("{}/", output_prefix) },
        tname
    );

    println!("{}", "── sas-pipeline run ──────────────────────────────".blue().bold());
    println!("  Input    : {}", input.cyan());
    println!("  Output   : {}", output.cyan());
    println!("  Database : {}", database.yellow());
    println!("  Table    : {}", tname.yellow());
    println!();

    // Step 1: parse SAS
    eprint!("  {} [1/3] Parsing SAS7BDAT...", "→".blue());
    let bytes   = resolve_input(input)?;
    let dataset = sas::parse(&bytes)?;
    eprintln!(" {} ({} rows, {} cols)", "done".green(), dataset.rows.len(), dataset.columns.len());

    // Step 2: write Parquet
    eprint!("  {} [2/3] Writing Parquet...", "→".blue());
    let parquet_bytes = parquet::write(&dataset, row_group_size, 0)?;
    write_output(&output, &parquet_bytes)?;
    eprintln!(" {} ({} KB)", "done".green(), parquet_bytes.len() / 1024);

    // Step 3: generate Glue DDL from the Parquet we just wrote
    eprint!("  {} [3/3] Generating Glue schema...", "→".blue());
    let columns = parquet_reader::infer_schema(&parquet_bytes)?;
    eprintln!(" {} ({} columns)", "done".green(), columns.len());

    println!();
    println!("{}", "── Glue DDL ──────────────────────────────────────".blue().bold());
    glue::print_ddl(&tname, &columns, &output, &glue::TableFormat::Parquet);

    println!();
    println!(
        "{} Pipeline complete — run the DDL above in Athena to register '{}' in '{}'",
        "✓".green().bold(), tname.cyan(), database.yellow()
    );
    Ok(())
}

// ── Schema printer ────────────────────────────────────────────────────────────

fn print_schema_table(table: &str, columns: &[glue::Column], location: &str) {
    println!("{}", format!("── Schema: {} ────────────────────────────────────", table).blue().bold());
    println!("  Location : {}", location.cyan());
    println!("  Columns  : {}", columns.len().to_string().yellow());
    println!();
    println!("  {:<30} {:<20} {}", "Column".bold(), "Glue Type".bold(), "Nullable".bold());
    println!("  {}", "─".repeat(60));
    for col in columns {
        println!(
            "  {:<30} {:<20} {}",
            col.name.cyan(),
            col.glue_type.green(),
            if col.nullable { "yes".dimmed().to_string() } else { "no".yellow().to_string() }
        );
    }
}

// ── Entry point ───────────────────────────────────────────────────────────────

fn main() {
    let cli = Cli::parse();

    let result = match &cli.command {
        Commands::Convert { input, output, row_group_size, progress } =>
            cmd_convert(input, output, *row_group_size, *progress),
        Commands::Inspect { input } =>
            cmd_inspect(input),
        Commands::Sample { input, rows } =>
            cmd_sample(input, *rows),
        Commands::Schema { input, format, output, sample_rows, table, location } =>
            cmd_schema(input, format, output, *sample_rows, table.as_deref(), location.as_deref()),
        Commands::ParquetMeta { input } =>
            cmd_parquet_meta(input),
        Commands::Register { input, database, table, location, terraform, resource } =>
            cmd_register(input, database, table.as_deref(), location.as_deref(), *terraform, resource),
        Commands::Run { input, output_prefix, database, table, row_group_size } =>
            cmd_run(input, output_prefix, database, table.as_deref(), *row_group_size),
    };

    if let Err(e) = result {
        eprintln!("{} {}", "error:".red().bold(), e);
        std::process::exit(1);
    }
}
