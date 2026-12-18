import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const declarations = (await Promise.all(["runtime-contract", "types"].map(name =>
  readFile(new URL(`../packages/dd-vite/src/${name}.d.ts`, import.meta.url), "utf8"),
))).join("\n");

// The stdio interfaces are flat records of required fields. Fail closed if
// the declarations grow beyond this subset instead of skipping a field.
export function checkResponse(name, value) {
  const match = new RegExp(`^export interface ${name} \\{\\n([\\s\\S]*?)^\\}`, "m").exec(declarations);
  assert(match, `missing interface ${name}`);
  const fields = match[1].trim().split("\n").map(line => {
    const field = /^\s*(\w+): (.+);$/.exec(line);
    assert(field, `unsupported declaration ${line}`);
    return field.slice(1);
  });
  assert.deepEqual(Object.keys(value).sort(), fields.map(([key]) => key).sort(), name);
  for (const [key, type] of fields) {
    const item = value[key];
    const label = `${name}.${key}`;
    if (item === null && type.endsWith(" | null")) continue;
    const required = type.replace(/ \| null$/, "");
    if (required.startsWith("Dd")) checkResponse(required, item);
    else if (required.startsWith('"')) assert.equal(item, JSON.parse(required), label);
    else assert.equal(typeof item, required, label);
  }
}
