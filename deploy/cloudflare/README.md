# Transit Almanac public R2 mirror

The scheduled Cloudflare Workflow reads the approved compatibility archive from
`https://transitalmanac.app/archives/gtfsrt-archive/compat/v1/` every three hours.
It applies [the publication policy](../../config/public-archive.json) again,
copies the referenced realtime and schedule Parquet with length and SHA-256
checks. The reader provides an approved receipt for each schedule version. A daily manifest follows its files. The schedule
and inventory catalogs follow all files and verified per-feed totals. Previously
stored generation files are reused, so a rerun only transfers new objects.

Use the R2 Standard bucket `transitalmanac-public-archive` for published objects
and `transitalmanac-archive-sync-state` for the private lease and copy receipts.
Apply [the state lifecycle rules](state-lifecycle.json) to expire abandoned
receipts after one day. Keep `r2.dev`
disabled on both buckets. Attach `data.transitalmanac.app` to the public mirror
once the first sync completes and apply [the CORS policy](r2-cors.json) there.
The sync does not receive Backblaze credentials. The Backblaze bucket and
the Railway reader stay private.

## Deploy and verify

Deploy the Railway reader first so the public same-origin route serves the
approved per-version schedule receipt at
`schedules/base64url=.../_feed_digest=v1:.../metadata.json`. The mirror checks
these records before copying or reusing Parquet.


From this directory, with the intended account selected in `cf`:

```sh
npm ci
npm test
npx cf deploy --dry-run
npx cf deploy
npx cf workflows instances create transitalmanac-r2-sync
```

Use `npx cf workflows instances get INSTANCE --workflow-name transitalmanac-r2-sync`
to inspect the run. Check the inventory at
`https://data.transitalmanac.app/compat/v1/inventory.json` and test a 206 range
read from a listed Parquet object with the production origin header before
changing the dashboard's delivery setting. The Worker itself has no public
route. Its Workflows use the account's `workers.dev` registration.

When changing the public policy, regenerate the five R2 hostname WAF rules
with `node edge-policy.mjs`, replace the archive rules in the zone's custom WAF
ruleset as one update, update the reader, and redeploy the sync. Preserve any
unrelated rules. When migrating from the earlier four-rule policy, remove its
`almanac_archive_commits` and `almanac_archive_realtime` rules as part of that
same update; they would otherwise continue blocking the expanded policy. The rules are
scoped to `data.transitalmanac.app` and only cover the public R2 namespace.
Approving [reduced trip updates](../../docs/reduced-trip-updates.md#publish-the-tables)
for a feed adds a check to the trip updates rule. The free plan's
4,096-character limit leaves room for about 11 such feeds. Apply the rules and
redeploy the sync before the first reduced day is exported, or the deployed
sync rejects that day's commit.
The independent `transitalmanac-r2-revoke` workflow removes generated objects
for revoked feeds, schedules, and agencies every hour. It reports unexpected
keys for review. For immediate revocation, run this workflow after updating the
policy, then purge the removed URLs in Cloudflare. Keep the revocation and
cache purge separate from the copy workflow so an origin error cannot delay them.
Use a URL-targeted cache purge for the removed public objects and catalogs.
