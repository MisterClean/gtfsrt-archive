import {WorkflowEntrypoint} from 'cloudflare:workers';
import approved from '../../config/public-archive.json';
import {
  ROOT, REQUIRED, OPTIONAL, METADATA_CACHE, DATA_CACHE, publicationPolicy, inventoryRows,
  scheduleRows, agencyDays, publicCommit, stillApproved, origin, sourceJson, objectSize,
} from './publication.mjs';

const policy = publicationPolicy(approved);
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

async function copyObject(bucket, key, {bytes, sha256, name, optional = false}) {
  const previous = await bucket.head(key);
  if (previous && (!sha256 || (previous.size === bytes && previous.customMetadata?.sha256 === sha256))) return;
  const response = await origin(key);
  if (optional && response.status === 404) {
    await response.body?.cancel();
    return;
  }
  const length = Number(response.headers.get('content-length'));
  if (!response.ok || !response.body || !objectSize(length) || (bytes !== undefined && length !== bytes)) {
    await response.body?.cancel();
    throw new Error('Unexpected source status or size for ' + key);
  }
  const stream = new FixedLengthStream(length);
  const [stored] = await Promise.all([
    bucket.put(key, stream.readable, {
      sha256,
      customMetadata: sha256 ? {sha256} : undefined,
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

async function copyDay(bucket, item) {
  const day = {...item, feeds: new Set(item.feeds)};
  const source = await sourceJson(day.key, true);
  if (!source) return [];
  const {manifest, files} = publicCommit(source, day, policy);
  for (const {data} of files) {
    await copyObject(bucket, data.path, {
      bytes: data.bytes, sha256: data.sha256, name: day.agency + '-' + day.date + '-' + data.table + '.parquet',
    });
  }
  await saveJson(bucket, day.key, manifest);
  return files.map(({feedKey, data}) => ({feedKey, bytes: data.bytes, rows: data.rows}));
}

async function copySchedule(bucket, item) {
  if (!policy.schedules.has(item.schedule) || !/^v1:[a-f0-9]{64}$/.test(item.digest)) {
    throw new Error('Schedule falls outside the publication policy');
  }
  const prefix = ROOT + 'schedules/base64url=' + item.schedule + '/_feed_digest=' + item.digest + '/';
  for (const table of [...REQUIRED, ...OPTIONAL]) {
    const name = table + '.parquet';
    await copyObject(bucket, prefix + name, {name, optional: OPTIONAL.includes(table)});
  }
}

export class CopyBatch extends WorkflowEntrypoint {
  async run(event, step) {
    const batch = event.payload;
    if (!Array.isArray(batch) || batch.length < 1 || batch.length > 4) throw new Error('Invalid copy batch');
    const output = [];
    for (const [index, item] of batch.entries()) {
      const batchResult = await step.do('copy partition ' + index, copyOptions, async () => {
        if (item.kind === 'schedule') {
          await copySchedule(this.env.MIRROR, item);
          return [];
        }
        if (item.kind !== 'day' || !policy.agencies.has(item.agency) || !/^\d{4}-\d{2}-\d{2}$/.test(item.date) ||
            item.key !== ROOT + 'commits/agency=' + item.agency + '/date=' + item.date + '/manifest.json') {
          throw new Error('Day falls outside the publication policy');
        }
        return copyDay(this.env.MIRROR, item);
      });
      output.push(...batchResult);
    }
    return output;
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
  for (const {feedKey, bytes, rows} of summaries) {
    const total = totals.get(feedKey);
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

export class ArchiveSync extends WorkflowEntrypoint {
  async run(event, step) {
    const mirror = this.env.MIRROR;
    const state = this.env.STATE;
    const lease = await step.do('acquire publication lease', () => acquireLease(state, event.instanceId));
    if (!lease) return {skipped: 'publication already in progress'};
    try {
      const {inventory, schedules} = await step.do('read source catalogs', async () => {
        const [inventory, schedules] = await Promise.all([
          sourceJson(ROOT + 'inventory.json').then(rows => inventoryRows(rows, policy)),
          sourceJson(ROOT + 'schedules.json').then(rows => scheduleRows(rows, policy)),
        ]);
        return {inventory, schedules};
      });

      const batches = await step.do('queue bounded copies', async () => {
        const days = agencyDays(inventory).map(day => ({...day, kind: 'day', feeds: [...day.feeds]}));
        const versions = schedules.flatMap(row => row.versions.map(version => ({
          kind: 'schedule', schedule: row.base64url, digest: version._feed_digest,
        })));
        const requests = [];
        for (let offset = 0; offset < days.length; offset += 4) requests.push(days.slice(offset, offset + 4));
        for (let offset = 0; offset < versions.length; offset += 2) requests.push(versions.slice(offset, offset + 2));
        const prefix = await sha256Hex(new TextEncoder().encode(event.instanceId));
        const instances = requests.map((params, index) => ({id: 'copy-' + prefix + '-' + index, params}));
        for (let offset = 0; offset < instances.length; offset += 25) {
          await this.env.COPY.createBatch(instances.slice(offset, offset + 25));
        }
        return instances.map(({id}) => id);
      });

      const summaries = [];
      let pending = batches;
      for (let poll = 0; pending.length && poll < 45; poll += 1) {
        await step.sleep('wait for copies ' + poll, '1 minute');
        const next = [];
        // A status lookup can make two subrequests. A durable wait between groups
        // gives the next set a fresh Workers Free invocation budget.
        for (let offset = 0; offset < pending.length; offset += 12) {
          if (offset) await step.sleep('continue copy polling ' + poll + ' group ' + offset, '15 seconds');
          const ids = pending.slice(offset, offset + 12);
          const results = await step.do('inspect copies ' + poll + ' group ' + offset, async () => {
            const results = [];
            for (const id of ids) {
              const instance = await this.env.COPY.get(id);
              const status = await instance.status();
              if (['errored', 'terminated', 'canceled', 'cancelled'].includes(status.status)) {
                throw new Error('Copy workflow ' + id + ' failed: ' + (status.error?.message ?? status.status));
              }
              results.push({id, status: status.status, output: status.output ?? []});
            }
            return results;
          });
          for (const result of results) {
            if (result.status === 'complete') summaries.push(...result.output);
            else next.push(result.id);
          }
        }
        pending = next;
      }
      if (pending.length) throw new Error('Timed out waiting for the mirror copies');
      await step.do('publish synchronized catalogs', async () => {
        if ((await state.head(leaseKey))?.etag !== lease) throw new Error('Publication lease changed');
        verifyTotals(inventory, summaries);
        await saveJson(mirror, ROOT + 'schedules.json', schedules);
        await saveJson(mirror, ROOT + 'inventory.json', inventory);
      });
      await step.do('remove records revoked from the public mirror', async () => {
        let cursor;
        do {
          const page = await mirror.list({prefix: ROOT, cursor});
          const revoked = page.objects.map(object => object.key).filter(key => !stillApproved(key, policy));
          if (revoked.length) await mirror.delete(revoked);
          cursor = page.truncated ? page.cursor : undefined;
        } while (cursor);
      });
      return {feeds: inventory.length, agencyDays: agencyDays(inventory).length, scheduleSources: schedules.length};
    } finally {
      await step.do('release publication lease', async () => {
        await state.put(leaseKey, '', {onlyIf: {etagMatches: lease}, customMetadata: {until: '0'}});
      });
    }
  }
}

export default {
  async scheduled(event, env) {
    await env.SYNC.createBatch([{id: 'scheduled-' + event.scheduledTime, params: {}}]);
  },
  fetch() {
    return new Response(null, {status: 404});
  },
};
