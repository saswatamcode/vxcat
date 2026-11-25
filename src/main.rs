use std::time::Duration;

use clap::Parser;
use vxcat::ScanOptions;

#[derive(Debug, Parser)]
#[command(
    name = "vxcat",
    about = "Index Vortex files in an object store as an Iceberg table with a shared Parquet and Vortex catalog"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Scan once, commit any new or replaced Vortex files, and exit.
    Scan(RunArgs),
    /// Keep scanning until interrupted.
    Watch(RunArgs),
}

#[derive(Debug, clap::Args)]
struct RunArgs {
    /// Prefix that contains .vortex data files (file://, s3://, gs://, or az://).
    #[arg(long)]
    source: String,
    /// Iceberg table root. Defaults to --source. Metadata is written under metadata/ and catalog/.
    #[arg(long)]
    table: Option<String>,
    /// Read columns whose Vortex footer has no min/max/null count and compute them.
    #[arg(long, default_value_t = false)]
    compute_missing_stats: bool,
    /// Remove catalog entries when the object disappeared from --source.
    #[arg(long, default_value_t = false)]
    prune_missing: bool,
    /// Seconds between scans in `watch`.
    #[arg(long, default_value_t = 30)]
    interval_secs: u64,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cli = Cli::parse();
    let (watch, args) = match cli.command {
        Command::Scan(args) => (false, args),
        Command::Watch(args) => (true, args),
    };
    if let Err(err) = run(watch, args).await {
        eprintln!("vxcat: {err}");
        std::process::exit(1);
    }
}

async fn run(watch: bool, args: RunArgs) -> vxcat::Result<()> {
    let mut options =
        ScanOptions::new(args.source).compute_missing_stats(args.compute_missing_stats);
    if let Some(table) = args.table {
        options = options.table(table);
    }
    options = options.prune_missing(args.prune_missing);
    loop {
        let report = vxcat::scan(options.clone()).await?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        if !watch {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(args.interval_secs.max(1))) => {}
        }
    }
}
