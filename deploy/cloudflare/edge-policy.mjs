// Generate the public R2 hostname's WAF rules from the same policy as the mirror.
import {readFileSync} from 'node:fs';
import {ROOT, REQUIRED, OPTIONAL, publicationPolicy} from './publication.mjs';

const config = readFileSync(new URL('../../config/public-archive.json', import.meta.url), 'utf8');
const {agencies, feeds, schedules} = publicationPolicy(JSON.parse(config));
const path = 'http.request.uri.path';
const host = 'http.host eq "data.transitalmanac.app"';
const root = '/' + ROOT;
const prefix = section => `starts_with(${path}, "${root}${section}/")`;
const patterns = entries => entries.map(pattern => `${path} strict wildcard "${pattern}"`).join(' or ');
const rule = (ref, description, expression) => {
  expression = `${host} and (${expression})`;
  if (expression.length > 4096) throw new Error(`Cloudflare expression for ${ref} exceeds 4096 characters`);
  return {ref, description, expression, action: 'block'};
};

const roots = ['commits', 'generations', 'schedules'].map(prefix).join(' or ');
const days = patterns([...agencies.keys()].map(agency => `${root}commits/agency=${agency}/date=*/manifest.json`));
const realtime = patterns([...feeds].map(([feed, {table}]) => `${root}generations/*/${table}/date=*/base64url=${feed}/data.parquet`));
const versions = patterns([...schedules.keys()].map(key => `${root}schedules/base64url=${key}/_feed_digest=v1:*/*.parquet`));
const tables = [...REQUIRED, ...OPTIONAL].map(table => `ends_with(${path}, "/${table}.parquet")`).join(' or ');
const rules = [
  rule('almanac_archive_root', 'Allow only public archive namespaces and read methods',
    `not (http.request.method in {"GET" "HEAD" "OPTIONS"} and (${path} in {"${root}inventory.json" "${root}schedules.json"} or ${roots}))`),
  rule('almanac_archive_commits', 'Block unapproved archive agencies', `${prefix('commits')} and not (${days})`),
  rule('almanac_archive_realtime', 'Block unapproved archive realtime feeds', `${prefix('generations')} and not (${realtime})`),
  rule('almanac_archive_schedules', 'Block unapproved archive schedules',
    `${prefix('schedules')} and not (${versions ? `(${versions}) and (${tables})` : 'false'})`),
];

console.log(JSON.stringify({rules}, null, 2));
