const SOURCE = 'https://transitalmanac.app/archives/gtfsrt-archive/';
const ROOT = 'compat/v1/';
const DAY = 86_400_000;
const MAX_JSON = 8 * 1024 * 1024;
const MAX_OBJECT = 512 * 1024 * 1024;
const SHA = /^[a-f0-9]{64}$/;
const ID = /^[a-z0-9][a-z0-9-]{0,127}$/;
const PARTITION = /^[A-Za-z0-9_-]{1,2048}$/;
const TABLES = {vehicle_positions: 'vehicle_positions', trip_updates: 'trip_updates', alerts: 'service_alerts'};
const REQUIRED = ['agency', 'routes', 'stops', 'trips', 'stop_times'];
const OPTIONAL = ['shapes', 'calendar', 'calendar_dates'];
// Reduced trip updates replace the per-poll trip_updates table for a feed-day.
// A trip update feed publishes all four or none of them.
const REDUCED = ['trip_update_polls', 'trip_update_states', 'trip_update_stop_outcomes', 'trip_update_snapshots'];
const ADDITIONAL = ['trip_modifications', 'shapes', ...REDUCED];
const METADATA_CACHE = 'public, max-age=60, s-maxage=300, no-transform';
const DATA_CACHE = 'public, max-age=600, s-maxage=3600, no-transform';

const encodeUrl = value => btoa(value).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
const count = value => Number.isSafeInteger(value) && value >= 0;
const timestamp = value => {
  const time = typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value) ? Date.parse(value) : NaN;
  if (!Number.isFinite(time) || new Date(time).toISOString().slice(0, 10) !== value) throw new Error('Invalid archive UTC date');
  return time;
};
const objectSize = value => count(value) && value > 0 && value <= MAX_OBJECT;
const keepFields = (input, fields) => Object.fromEntries(fields.map(field => [field, input[field]]));

export function publicationPolicy(rows) {
  const agencies = new Map();
  const feeds = new Map();
  const schedules = new Map();
  for (const agency of rows) {
    if (!ID.test(agency.id) || agencies.has(agency.id) || (!agency.feeds.length && !agency.schedule_url)) {
      throw new Error('Invalid publication agency');
    }
    agencies.set(agency.id, agency);
    if (agency.schedule_url) schedules.set(encodeUrl(agency.schedule_url), agency.schedule_url);
    for (const feed of agency.feeds) {
      const key = encodeUrl(feed.url);
      if (!Object.hasOwn(TABLES, feed.kind) || !PARTITION.test(key) || feeds.has(key)) throw new Error('Invalid publication feed');
      const additional = feed.additional_tables ?? [];
      if (!Array.isArray(additional) || !additional.every(table =>
        feed.kind === 'trip_updates' && ADDITIONAL.includes(table))) {
        throw new Error('Unsupported additional public table');
      }
      if (additional.some(table => REDUCED.includes(table)) && !REDUCED.every(table => additional.includes(table))) {
        throw new Error('Reduced trip update tables are published together');
      }
      feeds.set(key, {agency: agency.id, table: TABLES[feed.kind], additional, url: feed.url});
    }
  }
  if (!agencies.size) throw new Error('Empty publication policy');
  return {agencies, feeds, schedules};
}

function inventoryRows(rows, policy) {
  if (!Array.isArray(rows)) throw new Error('Invalid origin inventory');
  const seen = new Set();
  const selected = [];
  for (const row of rows) {
    const feed = policy.feeds.get(row.base64url);
    if (!feed) continue;
    if (seen.has(row.base64url) || feed.agency !== row.agency_id || feed.table !== row.feed_type || feed.url !== row.url ||
        timestamp(row.date_min) > timestamp(row.date_max) || !count(row.total_bytes) || !count(row.total_records)) {
      throw new Error('Origin inventory disagrees with the publication policy');
    }
    seen.add(row.base64url);
    const agency = policy.agencies.get(feed.agency);
    selected.push({
      ...keepFields(row, ['agency_id', 'agency_name', 'base64url', 'date_min', 'date_max', 'system_id', 'system_name', 'total_bytes', 'total_records']),
      url: feed.url, feed_type: feed.table, provider: agency.provider,
      ...(agency.terms ? {terms: agency.terms} : {}), schedule_url: agency.schedule_url,
    });
  }
  if (!selected.length && policy.feeds.size) throw new Error('Origin has no approved inventory');
  return selected;
}

function scheduleRows(rows, policy) {
  if (!Array.isArray(rows)) throw new Error('Invalid origin schedule catalog');
  return rows.flatMap(row => {
    const url = policy.schedules.get(row.base64url);
    if (!url) return [];
    if (url !== row.schedule_url || !Array.isArray(row.versions)) throw new Error('Invalid approved schedule source');
    const versions = row.versions.map(version => {
      if (!/^v1:[a-f0-9]{64}$/.test(version._feed_digest)) throw new Error('Invalid schedule digest');
      return keepFields(version, ['_feed_digest', 'date_retrieved', 'feed_start_date', 'feed_end_date']);
    });
    return [{schedule_url: url, base64url: row.base64url, versions}];
  });
}

// The array API can omit a failed creation without throwing. Duplicate IDs
// are safe when a workflow step retries requests it already submitted.
export async function enqueueWorkflows(workflow, instances) {
  const {created, errors} = await workflow.createBatch({instances});
  const failures = errors.filter(error => error.code !== 10405);
  if (created.length + errors.length !== instances.length || failures.length) {
    throw new Error('Cloudflare did not queue the workflow batch (codes: ' +
      failures.map(error => error.code).join(', ') + ')');
  }
}

function agencyDays(inventory) {
  const coverage = new Map();
  for (const row of inventory) {
    const from = timestamp(row.date_min);
    const to = timestamp(row.date_max);
    for (let time = from; time <= to; time += DAY) {
      const date = new Date(time).toISOString().slice(0, 10);
      const key = `${ROOT}commits/agency=${row.agency_id}/date=${date}/manifest.json`;
      const entry = coverage.get(key) ?? {key, agency: row.agency_id, date, feeds: new Set()};
      entry.feeds.add(row.base64url);
      coverage.set(key, entry);
    }
  }
  return [...coverage.values()];
}

export function publicCommit(manifest, day, policy) {
  if (manifest.schema_version !== 1 || manifest.agency !== day.agency || manifest.date !== day.date ||
      !SHA.test(manifest.generation) || !Array.isArray(manifest.files)) throw new Error(`Invalid commit ${day.key}`);
  const files = new Set();
  const safe = [];
  for (const file of manifest.files) {
    const key = typeof file.canonical_key === 'string' ? file.canonical_key.split('/').at(-2)?.slice('base64url='.length) : null;
    const feed = policy.feeds.get(key);
    if (!feed) continue;
    const partition = `${file.table}/date=${day.date}/base64url=${key}/data.parquet`;
    const canonical = `${ROOT}${partition}`;
    const object = `${ROOT}generations/${manifest.generation}/${partition}`;
    if (feed.agency !== day.agency || !day.feeds.has(key) || (file.table !== feed.table && !feed.additional.includes(file.table)) || file.date !== day.date ||
        file.canonical_key !== canonical || file.path !== object || !SHA.test(file.sha256) ||
        !objectSize(file.bytes) || !count(file.rows) || files.has(object)) {
      throw new Error(`Invalid approved member of ${day.key}`);
    }
    files.add(object);
    safe.push({feedKey: key, data: keepFields(file, ['table', 'date', 'path', 'canonical_key', 'bytes', 'sha256', 'rows'])});
  }
  return {manifest: {...keepFields(manifest, ['schema_version', 'agency', 'date', 'generation']), files: safe.map(file => file.data)}, files: safe};
}

export function scheduleReceipts(receipt, prefix, digest) {
  if (receipt?.schema_version !== 1 || receipt._feed_digest !== digest ||
      !Array.isArray(receipt.tables)) throw new Error('Invalid schedule receipt');
  const tables = new Map();
  for (const file of receipt.tables) {
    const name = typeof file?.key === 'string' && file.key.startsWith(prefix) ? file.key.slice(prefix.length) : '';
    const table = name.endsWith('.parquet') ? name.slice(0, -8) : '';
    if ((!REQUIRED.includes(table) && !OPTIONAL.includes(table)) || tables.has(table) ||
        typeof file.sha256 !== 'string' || !SHA.test(file.sha256) || !objectSize(file.bytes)) {
      throw new Error('Invalid schedule table receipt');
    }
    tables.set(table, {key: file.key, name, bytes: file.bytes, sha256: file.sha256});
  }
  if (!REQUIRED.every(table => tables.has(table)) ||
      (!tables.has('calendar') && !tables.has('calendar_dates'))) throw new Error('Incomplete schedule receipt');
  return [...tables.values()];
}

// Unknown keys are returned separately so they can be reviewed without deleting
// objects that were never produced by this workflow.
function stillApproved(key, policy) {
  if (key === ROOT + 'inventory.json' || key === ROOT + 'schedules.json') return true;
  if (!key.startsWith(ROOT)) return null;
  const path = key.slice(ROOT.length);
  let match = /^commits\/agency=([a-z0-9-]+)\/date=\d{4}-\d{2}-\d{2}\/manifest\.json$/.exec(path);
  if (match) return Boolean(policy.agencies.get(match[1])?.feeds.length);
  match = /^generations\/[a-f0-9]{64}\/([a-z_]+)\/date=\d{4}-\d{2}-\d{2}\/base64url=([\w-]+)\/data\.parquet$/.exec(path);
  if (match) {
    const feed = policy.feeds.get(match[2]);
    return !!feed && (feed.table === match[1] || feed.additional.includes(match[1]));
  }
  match = /^schedules\/base64url=([\w-]+)\/_feed_digest=v1:[a-f0-9]{64}\/([a-z_]+)\.parquet$/.exec(path);
  if (match) return policy.schedules.has(match[1]) && (REQUIRED.includes(match[2]) || OPTIONAL.includes(match[2]));
  return null;
}

async function origin(key, options = {}) {
  const url = new URL(key, SOURCE);
  if (!url.href.startsWith(SOURCE + ROOT) || /[%?#]/.test(key)) throw new Error('Invalid origin key');
  for (let attempt = 0; ; attempt += 1) {
    try {
      const response = await fetch(url, {redirect: 'manual', signal: AbortSignal.timeout(180_000), ...options});
      if (response.ok || response.status === 404) return response;
      await response.body?.cancel();
      if (response.status < 429 || (response.status !== 429 && response.status < 500)) {
        throw new Error(`Unexpected origin HTTP ${response.status}`, {cause: false});
      }
      throw new Error(`Origin HTTP ${response.status}`);
    } catch (error) {
      if (attempt >= 3 || error.cause === false) throw error;
      await new Promise(resolve => setTimeout(resolve, 500 * 2 ** attempt));
    }
  }
}

async function sourceJson(key, optional = false) {
  const response = await origin(key);
  if (response.status === 404) {
    await response.body?.cancel();
    if (optional) return null;
    throw new Error(`Origin is missing ${key}`);
  }
  if (Number(response.headers.get('content-length')) > MAX_JSON) {
    await response.body?.cancel();
    throw new Error(`Oversized metadata ${key}`);
  }
  const decoder = new TextDecoder();
  let content = '';
  let size = 0;
  for await (const chunk of response.body) {
    size += chunk.byteLength;
    if (size > MAX_JSON) throw new Error(`Oversized metadata ${key}`);
    content += decoder.decode(chunk, {stream: true});
  }
  return JSON.parse(content + decoder.decode());
}


export {ROOT, REQUIRED, OPTIONAL, REDUCED, METADATA_CACHE, DATA_CACHE, inventoryRows, scheduleRows, agencyDays, stillApproved, origin, sourceJson, objectSize};
