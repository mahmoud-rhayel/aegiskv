import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";

// "pages" mode builds the static GitHub Pages demo: simulation only, served
// from /aegiskv/. The default mode builds the Docker dashboard, which talks to
// the real cluster through the nginx mTLS proxy at /api.
export default defineConfig(({ mode }) => ({
  base: mode === "pages" ? "/aegiskv/" : "/",
  plugins: [react(), tailwindcss()],
  define: {
    __PAGES__: JSON.stringify(mode === "pages"),
  },
  build: {
    target: "es2022",
    sourcemap: false,
    chunkSizeWarningLimit: 600,
  },
  server: {
    proxy: {
      // Develop against a running `docker compose up` stack.
      "/api": { target: "http://127.0.0.1:3000", changeOrigin: true },
    },
  },
  test: {
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
}));
