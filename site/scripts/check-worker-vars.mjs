// Runs in the deploy workflow just before `wrangler deploy`.
//
// `wrangler deploy` replaces the Worker's plain-text variables with the ones
// in wrangler.jsonc, and prints the ones it is about to drop, values and all.
// So a key added in the dashboard as type Text, not Secret, is both lost and
// printed into the CI log. This script reads the Worker's current bindings
// through the Cloudflare API first and:
//
//   - registers every plain-text value as a masked string, so that nothing
//     later in the job can print it;
//   - fails the job, naming the variables (never their values), when any
//     plain-text variable is not declared in wrangler.jsonc, because the
//     deploy would delete it.
//
// Secrets (type Secret) are never returned by the API and deploys keep them.
//
// Usage: node scripts/check-worker-vars.mjs
// Needs CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID in the environment.

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const API = "https://api.cloudflare.com/client/v4";

/** Reads `name` and the `vars` keys from wrangler.jsonc. */
export function readConfig(text) {
  // wrangler.jsonc keeps its comments on lines of their own, and URLs in
  // values contain "//", so only whole comment lines are removed.
  const json = text
    .split("\n")
    .filter((line) => !/^\s*\/\//.test(line))
    .join("\n")
    .replace(/,(\s*[}\]])/g, "$1");
  const config = JSON.parse(json);
  return { name: config.name, vars: Object.keys(config.vars ?? {}) };
}

/** Escapes a value for a GitHub Actions workflow command. */
function escapeCommand(value) {
  return value.replace(/%/g, "%25").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
}

/**
 * Checks the live Worker's bindings. Returns { lines, ok }: `lines` are what
 * to print (workflow commands and messages, never a value in clear).
 */
export async function check({ accountId, token, script, declared, fetch: f = fetch }) {
  const res = await f(
    `${API}/accounts/${encodeURIComponent(accountId)}/workers/scripts/${encodeURIComponent(script)}/settings`,
    { headers: { Authorization: `Bearer ${token}` } },
  );
  if (res.status === 404) {
    return { ok: true, lines: [`The Worker ${script} does not exist yet, so there is nothing to check.`] };
  }
  if (!res.ok) {
    return {
      ok: false,
      lines: [
        `::error::Could not read the ${script} Worker's settings (HTTP ${res.status}), so the deploy was stopped ` +
          "before it could print or drop any variable. The API token needs Workers Scripts read access.",
      ],
    };
  }
  const body = await res.json();
  const bindings = body?.result?.bindings ?? [];
  const lines = [];
  const undeclared = [];
  for (const b of bindings) {
    if (b?.type !== "plain_text") continue;
    for (const part of String(b.text ?? "").split(/\r?\n/)) {
      if (part.trim()) lines.push(`::add-mask::${escapeCommand(part)}`);
    }
    if (!declared.includes(b.name)) undeclared.push(b.name);
  }
  if (undeclared.length) {
    lines.push(
      `::error::The ${script} Worker has plain-text variables that wrangler.jsonc does not declare: ` +
        `${undeclared.join(", ")}. A deploy would delete them. Add each one again in the dashboard ` +
        "(Workers & Pages > moqqy > Settings > Variables and Secrets) with type Secret, then delete the Text one, " +
        "and run this workflow again.",
    );
    return { ok: false, lines };
  }
  lines.push(`Checked ${bindings.length} bindings on ${script}: no undeclared plain-text variables.`);
  return { ok: true, lines };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const token = process.env.CLOUDFLARE_API_TOKEN;
  const accountId = process.env.CLOUDFLARE_ACCOUNT_ID;
  if (!token || !accountId) {
    console.error("CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID must be set.");
    process.exit(2);
  }
  const { name, vars } = readConfig(readFileSync(new URL("../wrangler.jsonc", import.meta.url), "utf8"));
  const { ok, lines } = await check({ accountId, token, script: name, declared: vars });
  for (const line of lines) console.log(line);
  process.exit(ok ? 0 : 1);
}
