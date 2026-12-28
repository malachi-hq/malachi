// Fails on a package whose license is not on the list. What is bundled is shipped to users, so its list is the
// shorter one; a build tool only runs here.
import { readFileSync } from "node:fs";

const BUNDLED = ["MIT", "ISC", "BSD-2-Clause", "BSD-3-Clause", "0BSD", "Apache-2.0"];
const TOOLS = [...BUNDLED, "MPL-2.0", "BlueOak-1.0.0", "Python-2.0", "CC0-1.0"];

// "A OR B" needs one of them allowed, "A AND B" all of them
export function allowed(license, list) {
  const bare = (license ?? "").replace(/[()]/g, "");
  if (bare.includes(" OR ")) return bare.split(" OR ").some((part) => list.includes(part));
  return bare.split(" AND ").every((part) => list.includes(part));
}

export function refused(packages) {
  return Object.entries(packages)
    .filter(([path, { license, dev }]) => path && !allowed(license, dev ? TOOLS : BUNDLED))
    .map(([path, { license }]) => `${path}: ${license ?? "no license"}`);
}

if (process.argv[1] === new URL(import.meta.url).pathname) {
  const lock = JSON.parse(readFileSync(new URL("../package-lock.json", import.meta.url), "utf8"));
  const found = refused(lock.packages);
  if (found.length) {
    console.error(`licenses that are not allowed:\n${found.join("\n")}`);
    process.exit(1);
  }
}
