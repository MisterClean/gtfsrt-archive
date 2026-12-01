import {bindings, defineConfig, exports, triggers} from 'cf/config';

const worker = 'transitalmanac-r2-sync';

export default defineConfig({
  worker: {
    name: worker,
    entrypoint: './sync.mjs',
    compatibilityDate: '2026-12-01',
    workersDev: false,
    previewUrls: false,
    triggers: [triggers.scheduled({schedule: '37 2-23/3 * * *'})],
    env: {
      SYNC: bindings.workflow({name: worker, worker, exportName: 'ArchiveSync'}),
      MIRROR: bindings.r2({name: 'transitalmanac-public-archive'}),
      STATE: bindings.r2({name: 'transitalmanac-archive-sync-state'}),
      COPY: bindings.workflow({name: 'transitalmanac-r2-copy', worker, exportName: 'CopyBatch'}),
    },
    exports: {
      ArchiveSync: exports.workflow({
        name: worker,
        concurrency: {limit: 1},
      }),
      CopyBatch: exports.workflow({
        name: 'transitalmanac-r2-copy',
        concurrency: {limit: 6},
      }),
    },
  },
});
