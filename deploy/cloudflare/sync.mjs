import {WorkflowEntrypoint} from 'cloudflare:workers';
import approved from '../../config/public-archive.json';
import {
  ROOT, METADATA_CACHE, DATA_CACHE, publicationPolicy, inventoryRows,
  scheduleRows, scheduleReceipts, enqueueWorkflows, agencyDays, publicCommit, stillApproved, origin, sourceJson, objectSize,
} from './publication.mjs';

const policy = publicationPolicy(approved);
const feeds = [...policy.feeds.keys()];
const feedIndex = new Map(feeds.map((key, index) => [key, index]));
const copyOptions = {retries: {limit: 3, delay: '5 seconds', backoff: 'exponential'}, timeout: '10 minutes'};
const leaseKey = 'archive-sync';
const leaseDuration = 60 * 60 * 1000;

async function sha256Hex(bytes) {
  const hash = await crypto.subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, '0')).join('');
}

async function saveJson(bucket, key, value) {
  const bytes = new TextEncoder().encode(JSON.stringify(value));
  const hash = await sha256Hex(bytes);
  if ((await bucket.head(key))?.customMetadata?.sha256 === hash) return;
  await bucket.put(key, bytes, {
    sha256: hash,
    customMetadata: {sha256: hash},
    httpMetadata: {contentType: 'application/json', cacheControl: METADATA_CACHE},
  });
}

async function copyObject(bucket, key, {bytes, sha256, name}) {
  const previous = await bucket.head(key);
  const checksum = previous?.checksums.sha256;
  if (previous?.size === bytes && checksum && Array.from(new Uint8Array(checksum), byte => byte.toString(16).padStart(2, '0')).join('') === sha256) return;
  const response = await origin(key);
  const length = Number(response.headers.get('content-length'));
  if (!response.ok || !response.body || !objectSize(length) || length !== bytes) {
    await response.body?.cancel();
    throw new Error('Unexpected source status or size for ' + key);
  }
  const stream = new FixedLengthStream(length);
  const [stored] = await Promise.all([
    bucket.put(key, stream.readable, {
      sha256,
      customMetadata: {sha256},
      httpMetadata: {
        contentType: 'application/octet-stream',
        contentDisposition: 'attachment; filename="' + name + '"',
        cacheControl: DATA_CACHE,
      },
    }),
    response.body.pipeTo(stream.writable),
  ]);
  if (!stored || stored.size !== length) throw new Error('R2 did not verify ' + key);
}

async function copyDay(bucket, item, holdLease) {
  const day = {...item, feeds: new Set(item.feeds)};
  const source = await sourceJson(day.key, true);
  if (!source) return [];
  const {manifest, files} = publicCommit(source, day, policy);
  for (const {data} of files) {
    await copyObject(bucket, data.path, {
      bytes: data.bytes, sha256: data.sha256, name: day.agency + '-' + day.date + '-' + data.table + '.parquet',
    });
  }
  await holdLease();
  await saveJson(bucket, day.key, manifest);
  // The origin inventory counts only each feed's primary table.
  return files.filter(({feedKey, data}) => data.table === policy.feeds.get(feedKey).table)
    .map(({feedKey, data}) => ({feedKey, bytes: data.bytes, rows: data.rows}));
}

async function copySchedule(bucket, item) {
  if (!policy.schedules.has(item.schedule) || !/^v1:[a-f0-9]{64}$/.test(item.digest)) {
    throw new Error('Schedule falls outside the publication policy');
  }
  const prefix = ROOT + 'schedules/base64url=' + item.schedule + '/_feed_digest=' + item.digest + '/';
  const receipt = await sourceJson(prefix + 'metadata.json');
  for (const table of scheduleReceipts(receipt, prefix, item.digest)) {
    await copyObject(bucket, table.key, table);
  }
}

export class CopyBatch extends WorkflowEntrypoint {
  async run(event, step) {
    const {items, run, index, lease} = event.payload;
    if (!Array.isArray(items) || items.length < 1 || items.length > 3 || !/^[a-f0-9]{64}$/.test(run) ||
        typeof lease !== 'string' || !lease || !Number.isSafeInteger(index) || index < 0 || event.instanceId !== 'copy-' + run + '-' + index) {
      throw new Error('Invalid copy batch');
    }
    const marker = 'runs/' + run + '/' + index;
    const totals = new Map();
    const holdLease = async () => {
      const current = await this.env.STATE.head(leaseKey);
      if (current?.etag !== lease || Number(current?.customMetadata?.until) <= Date.now()) {
        throw new Error('Publication lease expired or changed');
      }
    };
    try {
      for (const [itemIndex, item] of items.entries()) {
        const results = await step.do('copy partition ' + itemIndex, copyOptions, async () => {
          await holdLease();
          if (item.kind === 'schedule') {
            await copySchedule(this.env.MIRROR, item);
            return [];
          }
          if (item.kind !== 'day' || !policy.agencies.has(item.agency) || !/^\d{4}-\d{2}-\d{2}$/.test(item.date) ||
              item.key !== ROOT + 'commits/agency=' + item.agency + '/date=' + item.date + '/manifest.json') {
            throw new Error('Day falls outside the publication policy');
          }
          return copyDay(this.env.MIRROR, item, holdLease);
        });
        for (const {feedKey, bytes, rows} of results) {
          const feed = feedIndex.get(feedKey);
          const total = totals.get(feed) ?? [feed, 0, 0];
          total[1] += bytes;
          total[2] += rows;
          totals.set(feed, total);
        }
      }
      await step.do('record verified copy', async () => {
        await this.env.STATE.put(marker, '', {customMetadata: {totals: JSON.stringify([...totals.values()])}});
      });
    } catch (error) {
      await step.do('record failed copy', async () => {
        await this.env.STATE.put(marker, '', {customMetadata: {error: String(error.message ?? error).slice(0, 400)}});
      });
      throw error;
    }
  }
}

async function acquireLease(bucket, owner) {
  const current = await bucket.head(leaseKey);
  if (current && Number(current.customMetadata.until) > Date.now()) {
    return current.customMetadata.owner === owner ? current.etag : null;
  }
  const written = await bucket.put(leaseKey, owner, {
    onlyIf: current ? {etagMatches: current.etag} : {etagDoesNotMatch: '*'},
    customMetadata: {owner, until: String(Date.now() + leaseDuration)},
  });
  return written?.etag ?? null;
}

function verifyTotals(inventory, summaries) {
  const totals = new Map(inventory.map(row => [row.base64url, {bytes: 0, rows: 0}]));
  for (const [feed, bytes, rows] of summaries) {
    const total = totals.get(feeds[feed]);
    if (!total || !Number.isSafeInteger(bytes) || bytes < 0 || !Number.isSafeInteger(rows) || rows < 0) {
      throw new Error('Invalid mirror copy receipt');
    }
    total.bytes += bytes;
    total.rows += rows;
  }
  for (const row of inventory) {
    const total = totals.get(row.base64url);
    if (total.bytes !== row.total_bytes || total.rows !== row.total_records) {
      throw new Error('Source inventory changed during sync or has missing commits for ' + row.agency_id + '/' + row.feed_type);
    }
  }
}

async function readReceipts(bucket, prefix, expected) {
  const received = new Set();
  const counts = [];
  let cursor;
  do {
    const page = await bucket.list({prefix, cursor, include: ['customMetadata']});
    for (const object of page.objects) {
      const index = Number(object.key.slice(prefix.length));
      if (!Number.isSafeInteger(index) || index < 0 || index >= expected || received.has(index) ||
          object.key !== prefix + index) throw new Error('Invalid copy receipt index');
      received.add(index);
      if (object.customMetadata.error) return {error: object.customMetadata.error};
      counts.push(...JSON.parse(object.customMetadata.totals));
    }
    cursor = page.truncated ? page.cursor : undefined;
  } while (cursor);
  return received.size === expected ? {counts} : {};
}

export class ArchiveSync extends WorkflowEntrypoint {
  async run(event, step) {
    const mirror = this.env.MIRROR;
    const state = this.env.STATE;
    const lease = await step.do('acquire publication lease', () => acquireLease(state, event.instanceId));
    if (!lease) return {skipped: 'publication already in progress'};
    const run = await sha256Hex(new TextEncoder().encode(event.instanceId));
    const receipts = 'runs/' + run + '/';
    try {
      const {inventory, schedules} = await step.do('read source catalogs', async () => {
        const [inventory, schedules] = await Promise.all([
          sourceJson(ROOT + 'inventory.json').then(rows => inventoryRows(rows, policy)),
          sourceJson(ROOT + 'schedules.json').then(rows => scheduleRows(rows, policy)),
        ]);
        return {inventory, schedules};
      });

      const batches = await step.do('queue bounded copies', copyOptions, async () => {
        const days = agencyDays(inventory).map(day => ({...day, kind: 'day', feeds: [...day.feeds]}));
        const requests = [];
        for (let offset = 0; offset < days.length; offset += 3) requests.push(days.slice(offset, offset + 3));
        for (const row of schedules) {
          for (const version of row.versions) {
            requests.push([{kind: 'schedule', schedule: row.base64url, digest: version._feed_digest}]);
          }
        }
        const instances = requests.map((items, index) => ({id: 'copy-' + run + '-' + index, params: {items, run, index, lease}}));
        for (let offset = 0; offset < instances.length; offset += 25) {
          await enqueueWorkflows(this.env.COPY, instances.slice(offset, offset + 25));
        }
        return instances.length;
      });

      let summaries;
      for (let poll = 0; !summaries && poll < 45; poll += 1) {
        await step.sleep('wait for copies ' + poll, '1 minute');
        const result = await step.do('inspect copy receipts ' + poll, () => readReceipts(state, receipts, batches));
        if (result.error) throw new Error('Archive copy failed: ' + result.error);
        summaries = result.counts;
      }
      if (!summaries) throw new Error('Timed out waiting for the mirror copies');
      await step.do('publish synchronized catalogs', async () => {
        if ((await state.head(leaseKey))?.etag !== lease) throw new Error('Publication lease changed');
        verifyTotals(inventory, summaries);
        await saveJson(mirror, ROOT + 'schedules.json', schedules);
        await saveJson(mirror, ROOT + 'inventory.json', inventory);
      });
      await step.do('remove completed copy receipts', async () => {
        for (let offset = 0; offset < batches; offset += 1000) {
          const count = Math.min(1000, batches - offset);
          await state.delete(Array.from({length: count}, (_, index) => receipts + (offset + index)));
        }
      });
      return {feeds: inventory.length, agencyDays: agencyDays(inventory).length, scheduleSources: schedules.length};
    } finally {
      await step.do('release publication lease', async () => {
        await state.put(leaseKey, '', {onlyIf: {etagMatches: lease}, customMetadata: {until: '0'}});
      });
    }
  }
}

export class RevokeArchive extends WorkflowEntrypoint {
  async run(_event, step) {
    const mirror = this.env.MIRROR;
    let cursor;
    let page = 0;
    let revoked = 0;
    let unknown = 0;
    do {
      const result = await step.do('inspect public objects ' + page++, async () => {
        const listed = await mirror.list({cursor});
        const denied = listed.objects.filter(({key}) => stillApproved(key, policy) === false).map(({key}) => key);
        const unexpected = listed.objects.filter(({key}) => stillApproved(key, policy) === null).length;
        if (denied.length) await mirror.delete(denied);
        return {cursor: listed.truncated ? listed.cursor : null, revoked: denied.length, unknown: unexpected};
      });
      cursor = result.cursor ?? undefined;
      revoked += result.revoked;
      unknown += result.unknown;
    } while (cursor);
    if (unknown) console.warn('Unexpected public archive keys require review', {count: unknown});
    return {revoked, unknown};
  }
}

export default {
  async scheduled(event, env) {
    const instance = {id: 'scheduled-' + event.scheduledTime, params: {}};
    await enqueueWorkflows(event.cron === '7 * * * *' ? env.REVOKE : env.SYNC, [instance]);
  },
  fetch() {
    return new Response(null, {status: 404});
  },
};
