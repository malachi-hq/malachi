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
    // The tests read the API's description. Named here because Vitest's cache of the module that imports it skips the
    // step that would let it through, so a change to the description alone would be refused.
    fs: { allow: [".", "../docs/api"] },
    // `npm run dev` against a running node.
    proxy: Object.fromEntries(["/api", "/login", "/logout", "/csrf", "/cli/"].map((path) => [path, node])),
  },
  test: {
    projects: [
      {
        extends: true,
        test: {
          name: "console",
          environment: "jsdom",
          setupFiles: ["src/test/setup.ts"],
          // over the wait of one query (src/test/setup.ts), so an element that never comes is named, not the test's end
          testTimeout: 15_000,
          include: ["src/**/*.test.{ts,tsx}"],
        },
      },
      { test: { name: "scripts", environment: "node", include: ["scripts/**/*.test.mjs"] } },
    ],
    coverage: {
      provider: "v8",
      include: ["src/**/*.{ts,tsx}"],
      // components/ui is copied from shadcn/ui; what the console uses of it is exercised through its own components
      exclude: ["src/generated/**", "src/components/ui/**", "src/test/**", "src/main.tsx", "**/*.test.{ts,tsx}"],
      thresholds: { lines: 95, statements: 95, functions: 95, branches: 95 },
    },
  },
});
