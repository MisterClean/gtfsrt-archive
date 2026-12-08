import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {edgeRules, generationFeedOffset} from './edge-policy.mjs';
import {inventoryRows, publicationPolicy, stillApproved} from './publication.mjs';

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
  for (const key of policy.schedules.keys()) assert(schedules.expression.includes(`${key}/_feed_digest=v1:*`));
  assert(!rules.some(rule => rule.expression.includes('unapproved-feed-key')));
});

test('explicit extension tables are limited to their approved trip-update feed', () => {
  const url = 'https://example.com/trip-updates.pb';
  const agency = {
    id: 'example',
    schedule_url: 'https://example.com/schedule.zip',
    feeds: [{url, kind: 'trip_updates', additional_tables: ['trip_modifications', 'shapes']}],
  };
  const root = edgeRules([agency]).find(rule => rule.ref === 'almanac_archive_root');
  const tripFeed = Buffer.from(url).toString('base64url');
  for (const table of ['trip_modifications', 'shapes']) {
    assert(root.expression.includes(`/${table}/date=*/base64url=${tripFeed}/data.parquet`));
    assert(!root.expression.includes(`/${table}/date=*/base64url=*/data.parquet`));
  }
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
