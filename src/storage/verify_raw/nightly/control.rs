use std::io::Read;

use super::*;
use crate::reporting;

pub(crate) fn derived(key: &str) -> bool {
    [
        "parquet/",
        "manifests/parquet/",
        "compat/",
        "manifests/compat/",
        "validation/static-linkage/",
        "manifests/static-linkage/",
        DAILY_REPORT_PREFIX,
    ]
    .iter()
    .any(|prefix| key.starts_with(prefix))
}

/// Persist the publishing fence before admitting any maintenance work. A
/// missing environment variable after restart may never undo the handoff.
pub fn collector_is_fenced(data: &Path, requested: Option<NaiveDate>) -> Result<bool> {
    let journal = Journal::open(data)?;
    if let Some(recorded) = journal.get_state(FENCE)? {
        let date = recorded.parse::<NaiveDate>()?;
        ensure!(
            requested.is_none_or(|d| d == date),
            "publishing fence cannot be moved"
        );
        return Ok(true);
    }
    let Some(first) = requested else {
        return Ok(false);
    };
    let _lock = storage::lock_uploader(data)?;
    ensure!(
        first == archive::schedule::compaction_date_cutoff(Utc::now())?,
        "handoff must start at the first unprocessed date"
    );
    let previous = first.pred_opt().context("invalid handoff date")?;
    ensure!(
        journal
            .get_state(&format!("report.daily.v1.{previous}"))?
            .is_some(),
        "previous report missing"
    );
    ensure!(
        !storage::pending_uploads(data)?
            .iter()
            .any(|(k, _)| derived(k)),
        "derived uploads must be drained"
    );
    let pending: bool = journal.connection().query_row(
        "SELECT EXISTS(SELECT 1 FROM state j LEFT JOIN state p
        ON p.key='compat_published:' || substr(j.key,length('compat_export:')+1)
        WHERE j.key GLOB 'compat_export:*' AND
        (p.key IS NULL OR instr(json_extract(j.value,'$.manifest_key'),json_extract(p.value,'$.generation'))=0))",
        [],|r| r.get(0))?;
    ensure!(!pending, "compatible publication still pending");
    journal.set_state(FENCE, &first.to_string())?;
    tracing::info!(%first,"collector realtime publishing fenced");
    Ok(true)
}

pub(super) fn receipts(journal: &Journal, pattern: &str) -> Result<Vec<UploadReceipt>> {
    let mut stmt = journal
        .connection()
        .prepare("SELECT key,value FROM state WHERE key GLOB ?1 ORDER BY key")?;
    let mut rows = stmt.query([pattern])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let value: UploadReceipt = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
        ensure!(
            row.get_ref(0)?.as_str()?.strip_prefix("uploaded:") == Some(&value.key)
                && value.bytes > 0
                && value.sha256.len() == 64,
            "invalid input receipt"
        );
        entries.push(value);
    }
    Ok(entries)
}

pub(super) fn seal(
    data: &Path,
    journal: &Journal,
    config: &Config,
    date: NaiveDate,
    owner: &str,
) -> Result<Day> {
    let (start, end) = reporting::bounds(date)?;
    ensure!(
        !journal.offline_recovery_pending(start, end)?
            && journal.evicted_partitions(date)?.is_empty(),
        "day has unresolved recovery or evicted inputs"
    );
    let pending:bool=journal.connection().query_row(
        "SELECT EXISTS(SELECT 1 FROM pending_attempts WHERE json_extract(record,'$.scheduled_at')>=?1 AND json_extract(record,'$.scheduled_at')<?2)",
        [start,end],|r|r.get(0))?;
    ensure!(!pending, "pending HTTP attempts on {date}");
    let plans = archive::plan_partitions(journal, date, ArchiveLayout::ReplayOnly)?;
    let mut day = Day {
        schema: 2,
        date,
        destination: journal
            .get_state(storage::DESTINATION_STATE)?
            .context("unbound collector")?,
        config: signature(config)?,
        owner: owner.into(),
        plans,
        manifests: Vec::new(),
        versions: receipts(journal, "uploaded:static/*/versions/*")?,
        uploads: reporting::upload_day(data, start, end)?,
    };
    let last = day.last()?;
    let first = day.first()?;
    ensure!(
        last <= journal
            .get_state("raw_uploaded_sequence")?
            .context("no uploaded raw coverage")?
            .parse::<i64>()?,
        "raw day not yet uploaded"
    );
    let mut cursor = 0_i64;
    for receipt in receipts(journal, "uploaded:manifests/raw/*")? {
        let range = ManifestRange::parse(receipt.key.clone())?;
        ensure!(
            range.digest == receipt.sha256 && cursor.checked_add(1) == Some(range.first),
            "raw receipt gap after {cursor}"
        );
        cursor = range.last;
        if cursor >= first {
            day.manifests.push(receipt);
        }
        if cursor >= last {
            break;
        }
    }
    ensure!(cursor >= last, "incomplete raw chain for {date}");
    Ok(day)
}

/// Prepare at most one outstanding day per pass. New attempts always have
/// higher sequence numbers, even for a scheduled day that has already closed.
pub fn prepare_nightly_inputs(
    data: &Path,
    config: &Config,
    first: NaiveDate,
    cutoff: NaiveDate,
) -> Result<bool> {
    let journal = Journal::open(data)?;
    let fence = journal
        .get_state(FENCE)?
        .map(|s| s.parse::<NaiveDate>())
        .transpose()?;
    let mut date = first;
    while date < cutoff {
        let (start, end) = reporting::bounds(date)?;
        let last: Option<i64> = journal.connection().query_row(
            "SELECT MAX(sequence) FROM captures INDEXED BY captures_scheduled WHERE scheduled_at>=?1 AND scheduled_at<?2",
            [start, end],
            |r| r.get(0),
        )?;
        let state = format!("nightly.input.{date}");
        let existing = journal.get_state(&state)?;
        if let Some(last) = last
            && existing
                .as_deref()
                .and_then(|s| s.split_once('|'))
                .and_then(|(v, _)| v.parse::<i64>().ok())
                .is_none_or(|v| v < last)
        {
            let owner = if fence.is_some_and(|f| date >= f) {
                "nightly"
            } else {
                "collector"
            };
            if owner == "collector"
                && journal
                    .get_state(&format!("report.daily.v1.{date}"))?
                    .is_none()
            {
                return Ok(false);
            }
            let day = seal(data, &journal, config, date, owner)?;
            reporting::check_slots(&journal, config, date)?;
            ensure!(day.last()? == last, "input changed while sealing {date}");
            let bytes = zstd::stream::encode_all(serde_json::to_vec(&day)?.as_slice(), 3)?;
            let key = day.key(&sha256(&bytes))?;
            raw::durable_write(&data.join("outbox").join(&key), &bytes)?;
            journal.set_state(&state, &format!("{last}|{key}"))?;
            tracing::info!(%date,%owner,last,"sealed nightly raw input");
            return Ok(true);
        }
        date = date.succ_opt().context("input date overflow")?;
    }
    Ok(false)
}

pub(super) async fn latest(
    input: &UploadDestination,
    date: NaiveDate,
) -> Result<Option<(String, Day)>> {
    let prefix = ObjectPath::from(format!("{INPUTS}/date={date}"));
    let mut keys: Vec<_> = input
        .store
        .list(Some(&prefix))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await?;
    keys.sort_unstable();
    let Some(key) = keys.pop() else {
        return Ok(None);
    };
    let bytes = read(input.store.as_ref(), &key, MAX_MANIFEST_BYTES).await?;
    let mut decoder = zstd::stream::read::Decoder::new(bytes.as_ref())?;
    decoder.window_log_max(25)?;
    let mut plain = Vec::new();
    decoder
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut plain)?;
    ensure!(
        plain.len() as u64 <= MAX_MANIFEST_BYTES,
        "oversized day input"
    );
    let day: Day = serde_json::from_slice(&plain)?;
    ensure!(
        day.schema == 2
            && day.date == date
            && day.destination == input.fingerprint
            && day.key(&sha256(&bytes))? == key,
        "day identity mismatch"
    );
    let version = format!("{prefix}/{:020}-", day.last()?);
    ensure!(
        !keys.iter().any(|s| s.starts_with(&version)),
        "conflicting day revisions"
    );
    Ok(Some((key, day)))
}

pub(super) async fn check_current(
    input: &UploadDestination,
    key: &str,
    date: NaiveDate,
) -> Result<()> {
    ensure!(
        latest(input, date)
            .await?
            .is_some_and(|(current, _)| current == key),
        "nightly revision superseded"
    );
    Ok(())
}
