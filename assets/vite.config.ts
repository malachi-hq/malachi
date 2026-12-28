import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

const node = `http://127.0.0.1:${process.env.MALACHI_DASHBOARD_PORT ?? "4041"}`;

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: {
    // The notices of every bundled package, linked from Settings.
    license: { fileName: "third-party-licenses.txt" },
    // The page's policy allows no data: URL for a font or a script, so nothing is inlined.
    assetsInlineLimit: 0,
    rolldownOptions: {
      // Hexadecimal, so the node always sees the hash in the name and lets browsers keep the file.
      output: { hashCharacters: "hex" },
    },
  },
  server: {
    // `npm run dev` against a running node.
    proxy: Object.fromEntries(["/api", "/login", "/logout", "/csrf"].map((path) => [path, node])),
  },
  test: {
    environment: "jsdom",
    setupFiles: ["src/test/setup.ts"],
    include: ["src/**/*.test.{ts,tsx}", "scripts/**/*.test.mjs"],
    coverage: {
      provider: "v8",
      include: ["src/**/*.{ts,tsx}"],
      exclude: ["src/generated/**", "src/test/**", "src/main.tsx", "**/*.test.{ts,tsx}"],
      thresholds: { lines: 95, statements: 95, functions: 95, branches: 95 },
    },
  },
});
