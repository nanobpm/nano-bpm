process.env.NANO_SITE_ROOT = import.meta.dirname;
import { defineConfig } from "astro/config";
import react from "@astrojs/react";

export default defineConfig({
  output: "static",
  site: "https://nanobpm.io",
  integrations: [react()],
  compressHTML: false,
  devToolbar: { enabled: false },
  vite: {
    resolve: {
      dedupe: [
        "react",
        "react-dom",
        "@nanobpm/bojtos-kit",
        "@nanobpm/engine-wasm",
      ],
    },
    optimizeDeps: { exclude: ["@nanobpm/engine-wasm", "@nanobpm/bojtos-kit"] },
  },
});
