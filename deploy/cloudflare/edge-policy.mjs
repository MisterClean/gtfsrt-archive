// Generate the public R2 hostname's WAF rules from the same policy as the mirror.
import {readFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {ROOT, REQUIRED, OPTIONAL, REDUCED, publicationPolicy} from './publication.mjs';

const path = 'http.request.uri.path';
const host = 'http.host eq "data.transitalmanac.app"';
const root = '/' + ROOT;
const prefix = section => `starts_with(${path}, "${root}${section}/")`;
const patterns = entries => entries.map(pattern => `${path} strict wildcard "${pattern}"`).join(' or ');
const rule = (ref, description, expression) => {
  expression = `${host} and (${expression})`;
  if (expression.length > 4096) throw new Error(`Cloudflare expression for ${ref} is ${expression.length} characters; the limit is 4096`);
  return {ref, description, expression, action: 'block'};
};

// Immutable generation names and UTC dates have fixed widths. Extracting the
// exact feed partition into a membership set avoids repeating the full path
// for every URL and keeps each Cloudflare rule below the expression limit.
export function generationFeedOffset(table) {
  return `${root}generations/${'a'.repeat(64)}/${table}/date=${'0'.repeat(10)}/base64url=`.length;
}

export function edgeRules(config) {
  const {agencies, feeds, schedules} = publicationPolicy(config);
  const roots = ['commits', 'generations', 'schedules'].map(prefix).join(' or ');
  const days = patterns([...agencies.values()].filter(agency => agency.feeds.length)
    .map(agency => `${root}commits/agency=${agency.id}/date=*/manifest.json`)) || 'false';
  const realtimeTables = ['vehicle_positions', 'trip_updates', 'service_alerts'];
  const shape = table => `${root}generations/*/${table}/date=*/base64url=*/data.parquet`;
  const additionalPaths = [...feeds].flatMap(([key, feed]) => feed.additional
    .filter(table => !REDUCED.includes(table))
    .map(table => `${root}generations/*/${table}/date=*/base64url=${key}/data.parquet`));
  // The zone allows five custom rules of 4,096 characters, so reduced trip
  // update tables share one wildcard in the root rule. The trip update rule
  // then limits that wildcard to the four table names and the approved feeds.
  const reducedFeeds = [...feeds].filter(([, feed]) => feed.additional.some(table => REDUCED.includes(table)));
  const reducedPaths = reducedFeeds.length ? [shape('trip_update_*')] : [];
  const schedulePrefix = `${root}schedules/base64url=`;
  const versions = [...schedules.keys()].map(key =>
    `substring(${path}, ${schedulePrefix.length}) strict wildcard "${key}/_feed_digest=v1:*"`).join(' or ');
  const tables = [...REQUIRED, ...OPTIONAL].map(table => `ends_with(${path}, "/${table}.parquet")`).join(' or ');
  const rules = [
    rule('almanac_archive_root', 'Block unapproved namespaces, methods, agencies and realtime paths',
      `not (http.request.method in {"GET" "HEAD" "OPTIONS"} and (${path} in {"${root}inventory.json" "${root}schedules.json"} or ${roots}))` +
      ` or (${prefix('commits')} and not (${days}))` +
      ` or (${prefix('generations')} and not (${patterns([...realtimeTables.map(shape), ...additionalPaths, ...reducedPaths])}))`),
  ];
  for (const table of realtimeTables) {
    const keys = [...feeds].filter(([, feed]) => feed.table === table).map(([key]) => `"${key}"`).join(' ');
    const allowed = keys ? `substring(${path}, ${generationFeedOffset(table)}, -13) in {${keys}}` : 'false';
    let expression = `(${patterns([shape(table)])}) and not (${allowed})`;
    if (table === 'trip_updates' && reducedFeeds.length) {
      const reducedFeedKeys = reducedFeeds
        .map(([key]) => `ends_with(${path}, "/base64url=${key}/data.parquet")`).join(' or ');
      expression = `(${expression}) or ((${patterns(reducedPaths)}) and not ((${patterns(REDUCED.map(shape))}) and (${reducedFeedKeys})))`;
    }
    rules.push(rule(`almanac_archive_${table}`, `Block unapproved ${table} feeds`, expression));
  }
  rules.push(rule('almanac_archive_schedules', 'Block unapproved archive schedules',
    `${prefix('schedules')} and not (${versions ? `starts_with(${path}, "${schedulePrefix}") and (${versions}) and (${tables})` : 'false'})`));
  return rules;
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  const config = JSON.parse(readFileSync(new URL('../../config/public-archive.json', import.meta.url), 'utf8'));
  console.log(JSON.stringify({rules: edgeRules(config)}, null, 2));
}
