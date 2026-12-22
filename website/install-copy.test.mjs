import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { buildSite } from "./test-build.mjs";
import { bindInstallCopy } from "./install-copy.mjs";
import { nageFacts } from "./nage-facts.mjs";

function control(command) {
  const attributes = new Map();
  const handlers = {};
  const button = {
    hidden: true,
    addEventListener: (event, handler) => { handlers[event] = handler; },
    setAttribute: (name, value) => attributes.set(name, value),
    removeAttribute: (name) => attributes.delete(name),
  };
  const code = { textContent: command };
  const status = { textContent: "" };
  const elements = { button, code, '[role="status"]': status };
  return {
    button, code, status, attributes,
    querySelector: (selector) => elements[selector],
    click: () => handlers.click(),
  };
}

function bind(controls, clipboard) {
  bindInstallCopy({
    querySelectorAll(selector) {
      assert.equal(selector, "[data-install-copy]");
      return controls;
    },
  }, clipboard);
}

test("each control copies its current visible command, with independent feedback", async () => {
  const controls = [control("first command"), control("second command")];
  const writes = [];
  bind(controls, { writeText: async (text) => { writes.push(text); } });
  assert.ok(controls.every(({ button }) => !button.hidden));
  controls[0].code.textContent = "updated visible command";
  await controls[0].click();
  assert.deepEqual(writes, ["updated visible command"]);
  assert.equal(controls[0].status.textContent, "Copied!");
  assert.equal(controls[1].status.textContent, "");
  await controls[1].click();
  assert.deepEqual(writes, ["updated visible command", "second command"]);
  assert.equal(controls[1].status.textContent, "Copied!");
});

test("unsupported clipboard APIs give actionable feedback", async () => {
  for (const clipboard of [undefined, {}]) {
    const item = control("command");
    bind([item], clipboard);
    await item.click();
    assert.match(item.status.textContent, /Copy failed.*copy it manually/);
    assert.equal(item.attributes.has("aria-busy"), false);
  }
});

test("clipboard rejection clears stale success and permits another attempt", async () => {
  const item = control("command");
  let denied = false;
  bind([item], {
    async writeText() {
      if (denied) throw new Error("Permission denied");
    },
  });
  await item.click();
  assert.equal(item.status.textContent, "Copied!");
  denied = true;
  await item.click();
  assert.match(item.status.textContent, /Copy failed/);
  assert.equal(item.attributes.has("aria-busy"), false);
  denied = false;
  await item.click();
  assert.equal(item.status.textContent, "Copied!");
});

test("a pending copy cannot be raced by repeated clicks", async () => {
  const item = control("command");
  let finish;
  let writes = 0;
  bind([item], {
    writeText() {
      writes += 1;
      return new Promise((resolve) => { finish = resolve; });
    },
  });
  const pending = item.click();
  assert.equal(item.attributes.get("aria-busy"), "true");
  await item.click();
  assert.equal(writes, 1);
  finish();
  await pending;
  assert.equal(item.attributes.has("aria-busy"), false);
  assert.equal(item.status.textContent, "Copied!");
});

const CURL = "curl -fsSL https://nanobpm.io/install.sh | sh";
const NPM = "npm install -g @nanobpm/nano-coder";
const BREW = "brew install nanobpm/tap/nano-coder";

// The agent-graph-engine page's controls, in page order: every command of every tested NAGE
// host tab (derived from the same facts the page renders), then nano-coder's
// npm and Homebrew installs. The distributed installer lives on the Workforce page.
const GRAPH = [...nageFacts().hosts.filter((h) => h.tested).flatMap((h) => h.commands), NPM, BREW];

// `commands` lists, in page order, the install command each control must carry.
function assertInstallControls(html, commands = GRAPH) {
  const controls = [...html.matchAll(/<div class="install-copy" data-install-copy>\s*<div class="install install-command(?: noprompt)?" role="group" aria-label="([^"]+)"[^>]*>([\s\S]*?)<\/div>\s*<p[^>]*role="status"[^>]*><\/p>\s*<\/div>/g)];
  assert.equal(controls.length, commands.length);
  assert.equal(new Set(controls.map(([, label]) => label)).size, commands.length);
  for (const [i, [, , content]] of controls.entries()) {
    assert.doesNotMatch(content, /<\/?div\b/, "the match must not cross a container boundary");
    assert.ok(content.includes(`<code>${commands[i].replaceAll("&", "&amp;")}</code>`), `control ${i} carries ${commands[i]}`);
    assert.match(content, /<button type="button"[^>]*aria-label="Copy install command"[^>]*hidden>/);
    assert.match(content, /<svg[^>]*aria-hidden="true"/);
  }
}

test("the nano-coder page wires its npm and Homebrew install controls to the shipped handler", () => {
  const site = buildSite();
  const html = site("nano-coder/index.html");
  assertInstallControls(html, [NPM, BREW]);
  assert.match(html, /bindInstallCopy\(document, navigator\.clipboard\)/);
});

test("the published agent-graph-engine page wires every install control to the shipped handler", () => {
  const site = buildSite();
  const html = site("agent-graph-engine/index.html");
  assertInstallControls(html);
  const workforce = site("workforce/index.html");
  assertInstallControls(workforce, [CURL]);
  assert.match(workforce, /bindInstallCopy\(document, navigator\.clipboard\)/);
  const misplacedStatus = html.replaceAll(
    /(<p class="install-copy-status" role="status"><\/p>)(\s*<\/div>)/g,
    "$2$1",
  );
  assert.notEqual(misplacedStatus, html);
  assert.throws(() => assertInstallControls(misplacedStatus), assert.AssertionError);
  assert.match(html, /import \{ bindInstallCopy \} from "\/install-copy\.mjs"/);
  assert.match(html, /bindInstallCopy\(document, navigator\.clipboard\)/);
  assert.equal(
    site("install-copy.mjs"),
    readFileSync(new URL("./install-copy.mjs", import.meta.url), "utf8"),
  );
});

// The install box is `width: max-content`. WebKit computes a flex item's max-content
// contribution from its content, ignoring a fixed flex-basis, while still painting it
// at the basis — so a fixed-size part sized only by `flex: 0 0 <n>px` (the 44px copy
// button) made Safari size the box too narrow and clip the end of every command
// (`$ nage` showed as `$ nag`). Any fixed flex-basis inside the install box must be
// mirrored by an explicit width.
test("fixed-size install-box parts declare an explicit width, not only a flex-basis", () => {
  const html = buildSite()("agent-graph-engine/index.html");
  const rules = [...html.matchAll(/(\.install[^{}]*)\{([^}]*)\}/g)];
  assert.ok(rules.length > 0, "install-box CSS not found");
  const fixed = rules.filter(([, , body]) => /flex:\s*0 0 \d+px/.test(body));
  assert.ok(fixed.length > 0, "expected the copy button's fixed flex-basis rule");
  for (const [, selector, body] of fixed) {
    const basis = body.match(/flex:\s*0 0 (\d+px)/)[1];
    assert.match(body, new RegExp(`(^|[;\\s])width:\\s*${basis}`), `${selector.trim()} sets flex-basis ${basis} without width: ${basis}`);
  }
});
