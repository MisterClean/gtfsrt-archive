use super::*;
use arrow_array::StringArray;
use object_store::memory::InMemory;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::io::{Cursor, Write};
use zip::{ZipWriter, write::SimpleFileOptions};

fn store() -> UploadDestination {
    UploadDestination {
        store: Box::new(InMemory::new()),
        fingerprint: "fixture".into(),
    }
}

async fn archive_zip(
    source: &UploadDestination,
    agency: &str,
    url: &str,
    date: &str,
    trip_id: &str,
    incomplete: bool,
) -> Result<()> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    for (table, data) in [
        (
            "agency",
            "agency_id,agency_name,agency_timezone\n9,Fixture,America/Chicago\n".to_owned(),
        ),
        (
            "routes",
            "route_id,route_short_name,route_type\n01,Test,3\n".to_owned(),
        ),
        (
            "stops",
            "stop_id,stop_name,stop_lat,stop_lon\n0005,Garage,40,-88\n".to_owned(),
        ),
        (
            "calendar_dates",
            "service_id,date,exception_type\n02,20261115,1\n".to_owned(),
        ),
        (
            "trips",
            format!("route_id,service_id,trip_id\n01,02,{trip_id}\n"),
        ),
        (
            "stop_times",
            format!(
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n{trip_id},25:01:02,,0005,1\n"
            ),
        ),
    ] {
        if incomplete && table == "routes" {
            continue;
        }
        zip.start_file(format!("{table}.txt"), SimpleFileOptions::default())?;
        zip.write_all(data.as_bytes())?;
    }
    let zip = zip.finish()?.into_inner();
    let digest = sha256(&zip);
    let prefix = format!("static/{agency}/versions/{digest}");
    let zip_key = format!("{prefix}/feed.zip");
    let metadata = serde_json::json!({
        "schema_version": 1,
        "agency_id": agency,
        "source_url": url,
        "retrieved_at": date,
        "sha256": digest,
        "bytes": zip.len(),
        "zip_key": zip_key,
        "schedule": {
            "calendar_start_date": "2026-11-01",
            "calendar_end_date": "2026-12-05",
            "feed_info": [{"feed_start_date": "20261114", "feed_end_date": "20261130"}],
        }
    });
    source
        .store
        .put(&ObjectPath::parse(&zip_key)?, zip.into())
        .await?;
    source
        .store
        .put(
            &ObjectPath::parse(format!("{prefix}/metadata.json"))?,
            serde_json::to_vec(&metadata)?.into(),
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn joins_can_discover_multiple_verified_versions_and_keep_gtfs_text() -> Result<()> {
    let home = tempfile::tempdir()?;
    let source = store();
    let destination = store();
    let url = "https://example.test/feed.zip";
    archive_zip(&source, "agency", url, "2026-11-14T00:00:00Z", "007", false).await?;
    archive_zip(&source, "agency", url, "2026-11-15T00:00:00Z", "009", false).await?;

    let publish = publish_compatible_schedules(home.path(), &source, &destination).await?;
    assert_eq!(publish.published_versions, 2);
    assert_eq!(publish.catalog_sources, 1);
    let key = ObjectPath::from(CATALOG_KEY);
    let catalog: Vec<ScheduleCatalog> = read_json(destination.store.as_ref(), &key).await?.unwrap();
    let entry = &catalog[0];
    assert_eq!(entry.schedule_url, url);
    assert_eq!(entry.base64url, base64url(url));
    assert_eq!(entry.versions.len(), 2);
    let first = &entry.versions[0];
    assert_eq!(
        first.date_retrieved.date_naive(),
        NaiveDate::from_ymd_opt(2026, 11, 14).unwrap()
    );
    assert_eq!(first.feed_start_date.as_deref(), Some("20261114"));
    assert_eq!(first.feed_end_date.as_deref(), Some("20261130"));
    let stop_times = ObjectPath::parse(format!(
        "compat/v1/schedules/base64url={}/_feed_digest={}/stop_times.parquet",
        entry.base64url, first.digest
    ))?;
    let file = destination.store.get(&stop_times).await?.bytes().await?;
    let batch = ParquetRecordBatchReaderBuilder::try_new(file)?
        .build()?
        .next()
        .unwrap()?;
    let value = |column: &str| {
        batch
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    };
    assert_eq!(value("trip_id"), "007");
    assert_eq!(value("arrival_time"), "25:01:02");
    assert_eq!(value("departure_time"), "");

    let unchanged = destination.store.get(&key).await?.bytes().await?;
    let repeat = publish_compatible_schedules(home.path(), &source, &destination).await?;
    assert_eq!(
        (
            repeat.reused_versions,
            repeat.published_versions,
            repeat.failed_versions
        ),
        (2, 0, 0)
    );
    assert_eq!(unchanged, destination.store.get(&key).await?.bytes().await?);
    Ok(())
}

#[tokio::test]
async fn one_malformed_version_does_not_advertise_partial_tables_or_hide_previous_versions()
-> Result<()> {
    let home = tempfile::tempdir()?;
    let source = store();
    let destination = store();
    archive_zip(
        &source,
        "valid",
        "https://example.test/valid.zip",
        "2026-11-14T00:00:00Z",
        "007",
        false,
    )
    .await?;
    publish_compatible_schedules(home.path(), &source, &destination).await?;
    archive_zip(
        &source,
        "incomplete",
        "https://example.test/missing.zip",
        "2026-11-15T00:00:00Z",
        "009",
        true,
    )
    .await?;
    let summary = publish_compatible_schedules(home.path(), &source, &destination).await?;
    assert_eq!(
        (
            summary.catalog_versions,
            summary.reused_versions,
            summary.failed_versions
        ),
        (1, 1, 1)
    );
    let missing_prefix = ObjectPath::parse(format!(
        "compat/v1/schedules/base64url={}",
        base64url("https://example.test/missing.zip")
    ))?;
    assert!(
        destination
            .store
            .list(Some(&missing_prefix))
            .next()
            .await
            .is_none()
    );
    Ok(())
}

#[test]
fn schedule_csv_bounds_fields_and_columns_and_reads_quoted_newlines() {
    let mut csv = ScheduleCsv::new("trip_id,description\n42,\"line 1\nline 2\"\n".as_bytes());
    assert_eq!(csv.record().unwrap().unwrap(), ["trip_id", "description"]);
    assert_eq!(csv.record().unwrap().unwrap(), ["42", "line 1\nline 2"]);
    assert!(csv.record().unwrap().is_none());

    let long = "x".repeat(CSV_FIELD_BYTES + 1);
    assert!(ScheduleCsv::new(long.as_bytes()).record().is_err());
    let wide = "x,".repeat(CSV_COLUMNS);
    assert!(ScheduleCsv::new(wide.as_bytes()).record().is_err());
}
