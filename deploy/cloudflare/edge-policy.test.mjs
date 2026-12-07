import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {edgeRules, generationFeedOffset} from './edge-policy.mjs';
import {REDUCED, inventoryRows, publicationPolicy, stillApproved} from './publication.mjs';

const config = JSON.parse(readFileSync(new URL('../../config/public-archive.json', import.meta.url), 'utf8'));

test('full policy fits the zone limits and protects each configured feed type separately', () => {
  const policy = publicationPolicy(config);
  const rules = edgeRules(config);
  assert.equal(rules.length, 5);
  assert(rules.every(rule => rule.action === 'block' && rule.expression.length <= 4096));
  for (const [key, feed] of policy.feeds) {
    const selected = rules.find(rule => rule.ref === `almanac_archive_${feed.table}`);
    assert(selected, `missing ${feed.table} rule`);
    assert(selected.expression.includes(`"${key}"`), `missing ${feed.agency} feed`);
    const path = `/compat/v1/generations/${'a'.repeat(64)}/${feed.table}/date=2026-11-25/base64url=${key}/data.parquet`;
    assert.equal(path.slice(generationFeedOffset(feed.table), -13), key);
    for (const other of rules.filter(rule => rule.ref.startsWith('almanac_archive_') &&
      ['almanac_archive_vehicle_positions', 'almanac_archive_trip_updates', 'almanac_archive_service_alerts'].includes(rule.ref) && rule !== selected)) {
      assert(!other.expression.includes(`"${key}"`), `${feed.agency} is admitted as another feed type`);
    }
  }
  const schedules = rules.find(rule => rule.ref === 'almanac_archive_schedules');
  const root = rules.find(rule => rule.ref === 'almanac_archive_root');
  const tripFeed = [...policy.feeds].find(([, feed]) => feed.agency === 'cta' && feed.table === 'trip_updates')[0];
  for (const table of ['trip_modifications', 'shapes']) {
    assert(root.expression.includes(`/${table}/date=*/base64url=${tripFeed}/data.parquet`));
    assert(!root.expression.includes(`/${table}/date=*/base64url=*/data.parquet`));
  }
  for (const key of policy.schedules.keys()) assert(schedules.expression.includes(`${key}/_feed_digest=v1:*`));
  assert(!rules.some(rule => rule.expression.includes('unapproved-feed-key')));
});

test('a schedule-only source publishes schedule tables without authorizing realtime objects', () => {
  const scheduleUrl = 'https://example.com/schedule.zip';
  const agency = {id: 'schedule-only', schedule_url: scheduleUrl, feeds: []};
  const policy = publicationPolicy([agency]);
  const rules = edgeRules([agency]);
  const encoded = Buffer.from(scheduleUrl).toString('base64url');
  assert(rules.find(rule => rule.ref === 'almanac_archive_schedules').expression.includes(encoded));
  assert(!rules.find(rule => rule.ref === 'almanac_archive_root').expression.includes('agency=schedule-only'));
  assert.deepEqual(inventoryRows([], policy), []);
  assert.equal(stillApproved('compat/v1/commits/agency=schedule-only/date=2026-10-05/manifest.json', policy), false);
});

test('reduced trip update tables share one root wildcard limited to their names and approved feeds', () => {
  const policy = publicationPolicy(config);
  const rules = edgeRules(config);
  const root = rules.find(rule => rule.ref === 'almanac_archive_root');
  const trips = rules.find(rule => rule.ref === 'almanac_archive_trip_updates');
  const reduced = [...policy.feeds].filter(([, feed]) => feed.additional.includes(REDUCED[0]));
  assert(reduced.length > 0, 'the checked-in policy publishes reduced trip updates');
  assert(root.expression.includes('/generations/*/trip_update_*/date=*/base64url=*/data.parquet'));
  for (const table of REDUCED) {
    assert(!root.expression.includes(`/${table}/`), `${table} is listed per feed in the root rule`);
    assert(trips.expression.includes(`/generations/*/${table}/date=*/base64url=*/data.parquet`));
  }
  for (const [key, feed] of policy.feeds) {
    const listed = trips.expression.includes(`ends_with(http.request.uri.path, "/base64url=${key}/data.parquet")`);
    assert.equal(listed, reduced.some(([candidate]) => candidate === key), `${feed.agency} ${feed.table}`);
  }

  const withoutReduced = config.map(agency => ({...agency, feeds: agency.feeds.map(feed =>
    ({...feed, additional_tables: (feed.additional_tables ?? []).filter(table => !REDUCED.includes(table))}))}));
  const plain = edgeRules(withoutReduced);
  assert(!plain.some(rule => rule.expression.includes('trip_update_')));
});
