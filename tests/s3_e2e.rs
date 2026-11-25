//! SeaweedFS S3, a vxcat scan, then DuckDB and DataFusion reading the catalog.
//!
//! The Iceberg metadata is written into the bucket, and DuckDB's Iceberg scan
//! is attempted. Stock Iceberg readers still reject `file_format = VORTEX`, so
//! the path both engines can run today is the column catalog: one Parquet read
//! chooses the Vortex objects, and only those objects are opened.
//!
//! ```text
//! VXCAT_WEED=/path/to/weed VXCAT_DUCKDB=/path/to/duckdb \
//!   cargo test --test s3_e2e -- --ignored --test-threads=1
//! ```

use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StringViewArray;
use arrow_schema::DataType;
use datafusion::datasource::listing::ListingOptions;
use datafusion::datasource::listing::ListingTable;
use datafusion::datasource::listing::ListingTableConfig;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::prelude::SessionContext;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use serde_json::Value;
use url::Url;
use vortex::VortexSessionDefault;
use vortex::array::IntoArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinViewArray;
use vortex::buffer::ByteBufferMut;
use vortex::file::WriteOptionsSessionExt;
use vortex::session::VortexSession;
use vortex_datafusion::VortexFormat;
use vxcat::ScanOptions;

const ACCESS_KEY: &str = "vxcat";
const SECRET_KEY: &str = "vxcatsecret";
const BUCKET: &str = "vxcat";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts SeaweedFS and shells out to the DuckDB CLI"]
async fn seaweed_s3_catalog_round_trip() {
    let weed_bin = tool("VXCAT_WEED", &["weed", "/tmp/bin/weed"]);
    let duckdb_bin = tool("VXCAT_DUCKDB", &["duckdb", "/tmp/bin/duckdb"]);
    let dir = scratch_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let weed = Weed::start(&weed_bin, &dir);
    create_bucket(weed.s3_port);

    let _env = AwsEnv::install(weed.s3_port);
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::from_env()
            .with_bucket_name(BUCKET)
            .with_virtual_hosted_style_request(false)
            .build()
            .expect("s3 store"),
    );
    put_vortex(&store, "events/region=us/low.vortex", &[1, 2], &["a", "b"]).await;
    put_vortex(
        &store,
        "events/region=eu/high.vortex",
        &[100, 200],
        &["c", "d"],
    )
    .await;

    let source = format!("s3://{BUCKET}/events");
    let report = vxcat::scan(ScanOptions::new(&source)).await.expect("scan");
    assert!(report.committed, "skipped: {:?}", report.skipped);
    assert_eq!(report.added, 2, "{report:?}");
    let again = vxcat::scan(ScanOptions::new(&source))
        .await
        .expect("rescan");
    assert!(!again.committed, "unchanged listing should not commit");

    let current = read_json(&store, "events/catalog/current.json").await;
    assert_eq!(current["file_format"], "VORTEX");
    assert_eq!(current["data_files"], 2);
    let metadata_rel = current["iceberg_metadata"].as_str().unwrap();
    let metadata = read_json(&store, &format!("events/{metadata_rel}")).await;
    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["properties"]["vxcat.writer"], "vxcat");
    assert_eq!(metadata["properties"]["write.format.default"], "vortex");
    let hint = store
        .get(&ObjectPath::from("events/metadata/version-hint.text"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(hint.as_ref(), b"1\n");

    let catalog_uri = current["catalog_parquet_uri"].as_str().unwrap().to_string();
    let low = format!("{source}/region=us/low.vortex");
    let high = format!("{source}/region=eu/high.vortex");

    let ctx = SessionContext::new();
    ctx.register_object_store(
        &Url::parse(&format!("s3://{BUCKET}/")).unwrap(),
        Arc::clone(&store),
    );
    ctx.register_parquet(
        "columns",
        &catalog_uri,
        datafusion::prelude::ParquetReadOptions::default(),
    )
    .await
    .expect("register catalog parquet");
    let pruned = sql_strings(
        &ctx,
        "SELECT file_path FROM columns WHERE column_name = 'id' AND upper_i64 < 50",
    )
    .await;
    assert_eq!(pruned, vec![low.clone()]);
    let partition = sql_strings(
        &ctx,
        "SELECT partition_json FROM columns WHERE column_name = 'id' AND upper_i64 < 50",
    )
    .await;
    assert_eq!(partition.len(), 1);
    assert!(partition[0].contains("us"), "{}", partition[0]);

    let state = ctx.state();
    let listing = ListingTableUrl::parse(&low).unwrap();
    let config = ListingTableConfig::new(listing)
        .with_listing_options(ListingOptions::new(Arc::new(VortexFormat::new(
            VortexSession::default(),
        ))))
        .infer_schema(&state)
        .await
        .expect("infer the pruned vortex file");
    let table = ListingTable::try_new(config).unwrap();
    ctx.register_table("hits", Arc::new(table)).unwrap();
    let ids = sql_i64(&ctx, "SELECT id FROM hits ORDER BY id").await;
    assert_eq!(ids, vec![1, 2]);

    let duck = Duck::new(duckdb_bin, weed.s3_port);
    let duck_pruned = duck.csv(&format!(
        "SELECT file_path FROM read_parquet('{catalog_uri}') \
         WHERE column_name = 'id' AND upper_i64 < 50"
    ));
    assert!(
        duck_pruned.lines().any(|line| line.contains("low.vortex")),
        "{duck_pruned}"
    );
    assert!(
        !duck_pruned.lines().any(|line| line.contains("high.vortex")),
        "{duck_pruned}"
    );
    let low_sum = duck.vortex_sum(&low);
    let high_sum = duck.vortex_sum(&high);
    assert_eq!((low_sum, high_sum), (3, 300));

    let metadata_uri = current["iceberg_metadata_uri"].as_str().unwrap();
    match duck.iceberg_sum(metadata_uri) {
        Ok(total) => assert_eq!(total, 303, "iceberg_scan read both Vortex files"),
        Err(err) => assert!(
            err.contains("File format 'VORTEX' not supported"),
            "iceberg_scan failed before it could reject VORTEX: {err}"
        ),
    }
}

fn tool(env: &str, candidates: &[&str]) -> PathBuf {
    if let Some(value) = std::env::var_os(env) {
        return PathBuf::from(value);
    }
    for candidate in candidates {
        if Path::new(candidate).exists() {
            return PathBuf::from(candidate);
        }
        if let Ok(found) = Command::new("sh")
            .args(["-c", &format!("command -v {candidate}")])
            .output()
        {
            let path = String::from_utf8_lossy(&found.stdout).trim().to_string();
            if found.status.success() && !path.is_empty() {
                return PathBuf::from(path);
            }
        }
    }
    panic!("missing {env}; looked for {}", candidates.join(", "));
}

struct Weed {
    child: std::process::Child,
    s3_port: u16,
    dir: PathBuf,
}

impl Weed {
    fn start(bin: &Path, dir: &Path) -> Self {
        let master = free_port();
        let filer = free_port();
        let s3_port = free_port();
        let volume = free_port();
        let admin = free_port();
        let webdav = free_port();
        let log_path = dir.join("weed.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let child = Command::new(bin)
            .args([
                "mini",
                "-dir",
                &dir.display().to_string(),
                "-ip",
                "127.0.0.1",
                "-ip.bind",
                "127.0.0.1",
                "-master.port",
                &master.to_string(),
                "-filer.port",
                &filer.to_string(),
                "-s3.port",
                &s3_port.to_string(),
                "-volume.port",
                &volume.to_string(),
                "-admin.port",
                &admin.to_string(),
                "-webdav.port",
                &webdav.to_string(),
                "-s3.port.iceberg",
                "0",
            ])
            .env("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .env("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap_or_else(|err| panic!("spawn {}: {err}", bin.display()));
        let weed = Self {
            child,
            s3_port,
            dir: dir.to_path_buf(),
        };
        if !wait_for_s3(s3_port) {
            panic!(
                "SeaweedFS S3 did not listen on {s3_port}:\n{}",
                std::fs::read_to_string(&log_path).unwrap_or_default()
            );
        }
        weed
    }
}

impl Drop for Weed {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn wait_for_s3(port: u16) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) {
            use std::io::Read;
            use std::io::Write;
            let _ = stream.write_all(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n");
            let mut buf = [0u8; 16];
            if stream.read(&mut buf).ok().is_some_and(|n| n > 0) {
                return true;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    false
}

fn create_bucket(port: u16) {
    let status = Command::new("curl")
        .args([
            "-sf",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            &format!("{ACCESS_KEY}:{SECRET_KEY}"),
            "-X",
            "PUT",
            &format!("http://127.0.0.1:{port}/{BUCKET}"),
        ])
        .status()
        .expect("curl");
    assert!(status.success(), "create bucket failed");
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct AwsEnv {
    saved: Vec<(String, Option<std::ffi::OsString>)>,
}

impl AwsEnv {
    fn install(port: u16) -> Self {
        let keys = [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "AWS_ENDPOINT",
            "AWS_ENDPOINT_URL_S3",
            "AWS_ALLOW_HTTP",
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
            "AWS_PROFILE",
        ];
        let saved = keys
            .iter()
            .map(|key| (key.to_string(), std::env::var_os(key)))
            .collect();
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", ACCESS_KEY);
            std::env::set_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY);
            std::env::remove_var("AWS_SESSION_TOKEN");
            std::env::set_var("AWS_REGION", "us-east-1");
            std::env::set_var("AWS_DEFAULT_REGION", "us-east-1");
            std::env::set_var("AWS_ENDPOINT", format!("http://127.0.0.1:{port}"));
            std::env::remove_var("AWS_ENDPOINT_URL_S3");
            std::env::set_var("AWS_ALLOW_HTTP", "true");
            std::env::set_var("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false");
            std::env::remove_var("AWS_PROFILE");
        }
        Self { saved }
    }
}

impl Drop for AwsEnv {
    fn drop(&mut self) {
        unsafe {
            for (key, value) in &self.saved {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

async fn put_vortex(store: &Arc<dyn ObjectStore>, key: &str, ids: &[i64], names: &[&str]) {
    let session = VortexSession::default();
    let array = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_iter(ids.iter().copied()).into_array(),
        ),
        (
            "name",
            VarBinViewArray::from_iter_str(names.iter().copied()).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    store
        .put(
            &ObjectPath::from(key),
            bytes::Bytes::from(bytes.freeze().as_ref().to_vec()).into(),
        )
        .await
        .unwrap_or_else(|err| panic!("put {key}: {err}"));
}

async fn read_json(store: &Arc<dyn ObjectStore>, key: &str) -> Value {
    let bytes = store
        .get(&ObjectPath::from(key))
        .await
        .unwrap_or_else(|err| panic!("get {key}: {err}"))
        .bytes()
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn sql_strings(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
    let mut out = Vec::new();
    for batch in batches {
        push_strings(&batch, &mut out);
    }
    out.sort();
    out
}

async fn sql_i64(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.expect(sql).collect().await.expect(sql);
    let mut out = Vec::new();
    for batch in batches {
        let col = batch.column(0);
        let values = col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("{} from {sql}", col.data_type()));
        for row in 0..values.len() {
            out.push(values.value(row));
        }
    }
    out
}

fn push_strings(batch: &RecordBatch, out: &mut Vec<String>) {
    let col = batch.column(0);
    match col.data_type() {
        DataType::Utf8 => {
            let values = col.as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..values.len() {
                out.push(values.value(row).to_string());
            }
        }
        DataType::Utf8View => {
            let values = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            for row in 0..values.len() {
                out.push(values.value(row).to_string());
            }
        }
        other => panic!("expected a string column, got {other}"),
    }
}

struct Duck {
    bin: PathBuf,
    port: u16,
}

impl Duck {
    fn new(bin: PathBuf, port: u16) -> Self {
        Self { bin, port }
    }

    fn csv(&self, query: &str) -> String {
        match self.run(query) {
            Ok(text) => text,
            Err(err) => panic!("{query}\n{err}"),
        }
    }

    fn vortex_sum(&self, uri: &str) -> i64 {
        let text = self.csv(&format!("SELECT sum(id)::BIGINT FROM read_vortex('{uri}')"));
        last_number(&text)
    }

    fn iceberg_sum(&self, table: &str) -> Result<i64, String> {
        let text = self.run(&format!(
            "SELECT sum(id)::BIGINT FROM iceberg_scan('{table}')"
        ))?;
        Ok(last_number(&text))
    }

    fn run(&self, query: &str) -> Result<String, String> {
        let script = format!(
            "INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg; INSTALL vortex; LOAD vortex;\n\
             SET s3_endpoint='127.0.0.1:{}';\n\
             SET s3_access_key_id='{ACCESS_KEY}';\n\
             SET s3_secret_access_key='{SECRET_KEY}';\n\
             SET s3_use_ssl=false;\n\
             SET s3_url_style='path';\n\
             SET s3_region='us-east-1';\n\
             {query};",
            self.port
        );
        let output = Command::new(&self.bin)
            .args(["-no-agent", "-csv", "-c", &script])
            .output()
            .expect("duckdb");
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        if output.status.success() {
            Ok(stdout)
        } else {
            Err(format!("{stderr}{stdout}"))
        }
    }
}

fn last_number(csv: &str) -> i64 {
    csv.lines()
        .rev()
        .find(|line| !line.is_empty())
        .unwrap_or_else(|| panic!("empty csv: {csv}"))
        .parse()
        .unwrap_or_else(|_| panic!("not an integer: {csv}"))
}

fn scratch_dir() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("vxcat-s3-{nanos}"))
}
