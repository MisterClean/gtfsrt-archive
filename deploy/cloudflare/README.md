# Transit Almanac public R2 mirror

The scheduled Cloudflare Workflow reads the approved compatibility archive from
`https://transitalmanac.app/archives/gtfsrt-archive/compat/v1/` every three hours.
It applies [the publication policy](../../config/public-archive.json) again,
copies the referenced realtime Parquet with length and SHA-256 checks, and copies
the published schedule tables. A daily manifest follows its files. The schedule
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

When changing the public policy, update the reader and redeploy the sync.
The sync removes generated objects for revoked feeds, schedules, and agencies
from the mirror. For prompt access revocation, purge Cloudflare's cached URLs
for those objects after removal.
