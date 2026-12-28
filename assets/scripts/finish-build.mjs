// After vite build: precompresses what the node serves, and fails when the first load grew past its budget.
import { appendFileSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { brotliCompressSync, constants, gzipSync } from "node:zlib";

const BUDGET = 250 * 1024;
const dist = new URL("../dist/", import.meta.url).pathname;

// The components copied from shadcn/ui are no package, so the bundler cannot name their licence.
const copied = readFileSync(new URL("../src/components/ui/LICENSE", import.meta.url), "utf8");
appendFileSync(join(dist, "third-party-licenses.txt"), `\n\n## shadcn/ui (src/components/ui)\n\n${copied}`);

const files = readdirSync(dist, { recursive: true, withFileTypes: true })
  .filter((entry) => entry.isFile())
  .map((entry) => join(entry.parentPath, entry.name));

for (const file of files.filter((name) => /\.(js|css|html|svg|txt)$/.test(name))) {
  const bytes = readFileSync(file);
  if (bytes.length < 1024) continue;
  writeFileSync(`${file}.gz`, gzipSync(bytes, { level: 9 }));
  writeFileSync(
    `${file}.br`,
    brotliCompressSync(bytes, { params: { [constants.BROTLI_PARAM_SIZE_HINT]: bytes.length } }),
  );
}

// what index.html names is what every visit downloads; a screen's own chunk comes later
const html = readFileSync(join(dist, "index.html"), "utf8");
const first = [...html.matchAll(/(?:src|href)="\/(assets\/[^"]+\.(?:js|css))"/g)].map(([, path]) => path);
const size = first.reduce((sum, path) => sum + gzipSync(readFileSync(join(dist, path)), { level: 9 }).length, 0);
console.log(
  `first load: ${(size / 1024).toFixed(1)} KiB gzipped in ${first.length} files, of ${BUDGET / 1024} allowed`,
);
if (!first.length || size > BUDGET) process.exit(1);
