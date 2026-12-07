import assert from 'node:assert/strict';
import {test} from 'node:test';
import {ROOT, REDUCED, agencyDays, enqueueWorkflows, inventoryRows, origin, publicationPolicy, publicCommit, scheduleReceipts, scheduleRows, stillApproved} from './publication.mjs';

const date = '2026-11-25';
const url = 'https://transit.example/public.pb';
const scheduleUrl = 'https://transit.example/schedule.zip';
const feedKey = Buffer.from(url).toString('base64url');
const scheduleKey = Buffer.from(scheduleUrl).toString('base64url');
const policy = publicationPolicy([{
  id: 'test', provider: 'Transit Example', terms: 'https://transit.example/terms', schedule_url: scheduleUrl,
  feeds: [{kind: 'vehicle_positions', url}],
}]);
const row = {
  agency_id: 'test', base64url: feedKey, url, feed_type: 'vehicle_positions',
  date_min: date, date_max: date, total_bytes: 116, total_records: 20,
};
const [day] = agencyDays([row]);
const hash = 'a'.repeat(64);
const partition = 'vehicle_positions/date=' + date + '/base64url=' + feedKey + '/data.parquet';
const file = {
  table: 'vehicle_positions', canonical_key: ROOT + partition, path: ROOT + 'generations/' + hash + '/' + partition,
  date, bytes: 116, sha256: hash, rows: 20,
};
const commit = {schema_version: 1, agency: 'test', date, generation: hash};

test('projects approved catalog rows and drops other feeds and source fields', () => {
  const published = inventoryRows([{...row, internal: 'removed'}, {...row, base64url: 'other'}], policy);
  assert.equal(published.length, 1);
  assert.equal(published[0].internal, undefined);
  assert.equal(published[0].schedule_url, scheduleUrl);
  assert.throws(() => inventoryRows([{...row, url: 'https://transit.example/private'}], policy), /policy/);

  const versions = [{_feed_digest: 'v1:' + hash, date_retrieved: date, internal: 'removed'}];
  const catalogs = scheduleRows([
    {base64url: 'other', schedule_url: scheduleUrl, versions},
    {base64url: scheduleKey, schedule_url: scheduleUrl, versions},
  ], policy);
  assert.equal(catalogs.length, 1);
  assert.equal(catalogs[0].versions[0].internal, undefined);
});

test('does not invent a public terms link when publication is covered by a private agreement', () => {
  const withoutTerms = publicationPolicy([{
    id: 'test', provider: 'Transit Example', terms: null, schedule_url: null,
    feeds: [{kind: 'vehicle_positions', url}],
  }]);
  const [published] = inventoryRows([row], withoutTerms);
  assert.equal(published.provider, 'Transit Example');
  assert.equal(Object.hasOwn(published, 'terms'), false);
});

test('a commit only copies validated generated keys for approved feeds', () => {
  const safe = publicCommit({...commit, files: [file, {canonical_key: ROOT + 'other/foo'}]}, day, policy);
  assert.deepEqual(safe.manifest.files, [file]);
  assert(stillApproved(file.path, policy));
  assert(!stillApproved(file.path.replace(feedKey, 'unapproved'), policy));
  assert(!stillApproved(day.key.replace('agency=test', 'agency=other'), policy));
  for (const bad of [
    {...file, path: 'https://elsewhere.example/raw'},
    {...file, path: ROOT + '../raw'},
    {...file, sha256: 'unverified'},
    {...file, bytes: -1},
  ]) {
    assert.throws(() => publicCommit({...commit, files: [bad]}, day, policy), /Invalid approved member/);
  }
});

test('additional realtime tables require an explicit entry for the originating feed', () => {
  const trips = {id: 'test', feeds: [{kind: 'trip_updates', url, additional_tables: ['trip_modifications', 'shapes']}]};
  const expanded = publicationPolicy([trips]);
  for (const table of trips.feeds[0].additional_tables) {
    const extra = {...file, table, path: file.path.replace('vehicle_positions', table),
      canonical_key: file.canonical_key.replace('vehicle_positions', table)};
    assert.deepEqual(publicCommit({...commit, files: [extra]}, day, expanded).manifest.files, [extra]);
    assert(stillApproved(extra.path, expanded));
    assert(!stillApproved(extra.path, policy));
    assert.throws(() => publicCommit({...commit, files: [extra]}, day, policy));
  }
});

test('reduced trip update tables are published together and only for trip update feeds', () => {
  const reduced = {id: 'test', feeds: [{kind: 'trip_updates', url, additional_tables: ['trip_modifications', ...REDUCED]}]};
  const expanded = publicationPolicy([reduced]);
  for (const table of REDUCED) {
    const extra = {...file, table, path: file.path.replace('vehicle_positions', table),
      canonical_key: file.canonical_key.replace('vehicle_positions', table)};
    assert.deepEqual(publicCommit({...commit, files: [extra]}, day, expanded).manifest.files, [extra]);
    assert(stillApproved(extra.path, expanded));
    assert(!stillApproved(extra.path, policy));
  }
  assert.throws(() => publicationPolicy([{id: 'test', feeds: [{kind: 'trip_updates', url, additional_tables: REDUCED.slice(1)}]}]),
    /published together/);
  assert.throws(() => publicationPolicy([{id: 'test', feeds: [{kind: 'vehicle_positions', url, additional_tables: REDUCED}]}]),
    /Unsupported/);
});

test('origin rejects other hosts and keys outside the public namespace before making requests', async () => {
  for (const path of ['raw/file', 'https://elsewhere.example/compat/v1/inventory.json', ROOT + '../raw', ROOT + 'inventory.json?secret=1']) {
    await assert.rejects(origin(path), /Invalid origin key/);
  }
});

test('schedule receipts require the approved version and a complete set of bounded table hashes', () => {
  const digest = 'v1:' + hash;
  const prefix = ROOT + 'schedules/base64url=' + scheduleKey + '/_feed_digest=' + digest + '/';
  const tables = ['agency', 'routes', 'stops', 'trips', 'stop_times', 'calendar']
    .map(table => ({key: prefix + table + '.parquet', bytes: 116, sha256: hash, internal: 'removed'}));
  const receipt = {schema_version: 1, _feed_digest: digest, tables};
  assert.equal(scheduleReceipts(receipt, prefix, digest).length, tables.length);
  assert.equal(scheduleReceipts(receipt, prefix, digest)[0].internal, undefined);
  assert.throws(() => scheduleReceipts({...receipt, tables: tables.slice(1)}, prefix, digest), /Incomplete/);
  assert.throws(() => scheduleReceipts({...receipt, tables: [...tables, {...tables[0], key: ROOT + 'raw'}]}, prefix, digest), /Invalid/);
  assert.equal(stillApproved('unknown.bin', policy), null);
});

test('workflow retries accept existing copy IDs but surface dropped submissions', async () => {
  const instances = [{id: 'first'}, {id: 'second'}];
  const workflow = result => ({createBatch: async options => {
    assert.deepEqual(options, {instances});
    return result;
  }});
  await enqueueWorkflows(workflow({created: [{id: 'first'}], errors: [{id: 'second', code: 10405}]}), instances);
  await assert.rejects(
    enqueueWorkflows(workflow({created: [{id: 'first'}], errors: [{id: 'second', code: 10002}]}), instances),
    /10002/,
  );
  await assert.rejects(enqueueWorkflows(workflow({created: [{id: 'first'}], errors: []}), instances), /did not queue/);
});
