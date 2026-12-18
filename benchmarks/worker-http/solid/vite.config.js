import solid from "@solidjs/vite-plugin";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [solid({ ssr: true })],
  ssr: { target: "webworker", noExternal: true },
  build: { ssr: "worker.jsx", minify: true },
});
