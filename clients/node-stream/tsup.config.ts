import { defineConfig } from 'tsup';

export default defineConfig({
  entry: ['src/index.ts'],
  format: ['esm', 'cjs'],
  // Declarations come from `tsc --emitDeclarationOnly` (see the build script):
  // TypeScript 7 ships no compiler API, which tsup's dts bundler needs.
  dts: false,
  sourcemap: true,
  clean: true,
  target: 'node18',
  // ws is a real runtime dependency; keep it external so the consumer dedupes it.
  external: ['ws', '@camunda8/orchestration-cluster-api'],
});
