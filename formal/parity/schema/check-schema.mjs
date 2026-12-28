#!/usr/bin/env node
// Fails when a BPMN model breaks the BPMN 2.0 XML schema, without a Camunda
// (https://github.com/nanobpm/nano-bpm/issues/4815).
//
//   node formal/parity/schema/check-schema.mjs [file-or-directory ...]   (default: formal/)
//
// Camunda validates every deployed model against the schema, which fixes the
// order of elements in a scope. Nano's parser does not, so a misordered corpus
// model passes every nano check and is only refused by a live Camunda. The
// validation is Camunda's own: ValidateBpmn.java runs the pinned
// zeebe-bpmn-model jars (formal/harvest/zeebe-test-pin.json) and their XSDs, so
// there is no second copy of the ordering rules here. Requires a JDK.

import { execFileSync } from "node:child_process";
import { readdirSync, statSync } from "node:fs";
import { delimiter, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { defaultCacheRoot, ensureModelJars } from "../../harvest/harvest.mjs";

const formalDir = fileURLToPath(new URL("../..", import.meta.url));
const validator = fileURLToPath(new URL("./ValidateBpmn.java", import.meta.url));

/** Every `.bpmn` file at or below `path`, sorted. */
export function findModels(path) {
  if (statSync(path).isFile()) return [path];
  return readdirSync(path, { recursive: true, withFileTypes: true })
    .filter((e) => e.isFile() && e.name.endsWith(".bpmn"))
    .map((e) => join(e.parentPath, e.name))
    .sort();
}

/** Validate `files`; returns `[{ file, message }]` for the invalid ones. */
export function schemaErrors(files) {
  const classpath = ensureModelJars(defaultCacheRoot()).join(delimiter);
  const out = execFileSync("java", ["-cp", classpath, validator], {
    input: files.map((f) => `${f}\n`).join(""),
    encoding: "utf8",
    stdio: ["pipe", "pipe", "inherit"],
  });
  return out
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const tab = line.indexOf("\t");
      return { file: line.slice(0, tab), message: line.slice(tab + 1) };
    });
}

function main(args) {
  const files = (args.length > 0 ? args : [formalDir]).flatMap(findModels);
  if (files.length === 0) {
    console.error("no .bpmn files found");
    return 1;
  }
  const errors = schemaErrors(files);
  for (const { file, message } of errors) {
    console.error(`FAIL ${relative(process.cwd(), file)}\n  ${message}`);
  }
  console.log(`${files.length} BPMN model(s) checked, ${errors.length} invalid.`);
  return errors.length > 0 ? 1 : 0;
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  process.exitCode = main(process.argv.slice(2));
}
