import { readdir, readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { runInNewContext } from "node:vm";
import { ESLint } from "eslint";
import globals from "globals";

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const jsDir = join(root, "crates/runtime/js");
const sourceDir = join(jsDir, "execute_worker");
const units = (await readFile(join(sourceDir, "units.txt"), "utf8"))
  .split(/\r?\n/).map((unit) => unit.trim()).filter(Boolean);
const sources = await Promise.all(units.map((unit) => readFile(join(sourceDir, unit), "utf8")));

// Worker code shares the runtime's context and can replace any global, so
// the runtime's own scripts name none: built-ins come from primordials and
// web classes from the bootstrap object. Every ES and browser global is off;
// only the values no script can change remain.
const unchangeable = new Set(["undefined", "NaN", "Infinity"]);
const noGlobals = Object.fromEntries(
  [...Object.keys(globals.builtin), ...Object.keys(globals.browser)]
    .filter((name) => !unchangeable.has(name))
    .map((name) => [name, "off"]),
);
const primordialSource = await readFile(join(jsDir, "core/00_primordials.js"), "utf8");
const captures = new Set(runInNewContext(primordialSource + "\nObject.getOwnPropertyNames(__bootstrap.primordials)"));
const primordialAccess = {
  create(context) {
    const bootstrap = (node) => node?.name === "__bootstrap" ||
      (node?.object?.name === "globalThis" && node.property?.name === "__bootstrap");
    const namespace = (node) => {
      if (node?.type === "MemberExpression")
        return bootstrap(node.object) && node.property.name === "primordials";
      if (node?.type !== "Identifier") return false;
      for (let scope = context.sourceCode.getScope(node); scope; scope = scope.upper) {
        const binding = scope.set.get(node.name);
        if (!binding) continue;
        const def = binding.defs[0]?.node;
        if (def?.type !== "VariableDeclarator") return false;
        if (def.id.type === "ObjectPattern" && bootstrap(def.init))
          return def.id.properties.some((prop) => prop.key?.name === "primordials" && prop.value?.name === node.name);
        return def.id.type === "Identifier" && namespace(def.init);
      }
      return false;
    };
    function check(node, name) {
      if (typeof name === "string" && !captures.has(name))
        context.report({ node, message: "Unknown primordial " + name });
    }
    return {
      MemberExpression(node) {
        if (namespace(node.object)) check(node.property, node.computed ? node.property.value : node.property.name);
      },
      VariableDeclarator(node) {
        if (node.id.type === "ObjectPattern" && namespace(node.init))
          for (const prop of node.id.properties) check(prop, prop.key?.name ?? prop.key?.value);
      },
    };
  },
};
const eslint = new ESLint({
  overrideConfigFile: true,
  overrideConfig: {
    languageOptions: {
      ecmaVersion: "latest",
      sourceType: "script",
      globals: noGlobals,
    },
    plugins: { dd: { rules: { "primordial-access": primordialAccess } } },
    rules: {
      "dd/primordial-access": "error",
      "no-undef": "error",
      "no-unused-vars": ["error", { args: "none", caughtErrors: "none" }],
    },
  },
});

let errors = 0;
// Each runtime script runs as the body of a function whose one parameter is
// the runtime's bootstrap object.
async function lint(label, source, locate, parameter = "__bootstrap") {
  const [result] = await eslint.lintText(
    `(function (${parameter}) {\n${source}\n})();\n`,
    { filePath: `${label}.js` },
  );
  for (const message of result.messages) {
    const [file, line] = locate(message.line - 1);
    console.error(`${file}:${line}:${message.column}: ${message.message} (${message.ruleId ?? "syntax"})`);
  }
  errors += result.errorCount;
}

await lint("execute_worker", sources.join("\n"), (line) => {
  let index = 0;
  while (index < sources.length - 1 && line > sources[index].split("\n").length) {
    line -= sources[index].split("\n").length;
    index += 1;
  }
  return [units[index], line];
});
const web = (await readdir(join(jsDir, "web")))
  .filter((name) => name.endsWith(".js"))
  .map((name) => `web/${name}`)
  .sort();
for (const script of ["bootstrap.js", ...web]) {
  await lint(script, await readFile(join(jsDir, script), "utf8"), (line) => [script, line]);
}
const coreSource = await readFile(join(jsDir, "core/core.js"), "utf8");
// core.js creates __bootstrap and runs before worker code can change the realm.
await lint("core/core", coreSource, (line) => ["core/core.js", line], "ops, globalThis");
if (errors > 0) process.exitCode = 1;
else console.log(`runtime JavaScript: bootstrap, ${units.length} worker units and ${web.length} Web API scripts passed`);
