#!/usr/bin/env node
// Cost of a complete read model on every voter (#4603): boots a real RF=3
// cluster of three processes on this machine, once with the owner-only read
// model and once with NANOBPMN_READ_MODEL_REPLICAS=voters, under the same
// load, and prints throughput, search delay, CPU and disk writes. Linux only
// (reads /proc).
//
//   node scripts/voter-read-model-cost.mjs --bin <server binary>
//        [--seconds 40] [--clients 16] [--rounds 2] [--rate 0] [--dir <on a real disk>]
//
// --rate caps creates per second across all clients, so both modes do the same
// work and CPU and disk writes compare directly; 0 runs as fast as it goes.

import { spawn } from "node:child_process";
import { mkdtempSync, openSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";

import { newestCreate } from "./lib-newest-create.mjs";
import { stopChild } from "./lib-stop-child.mjs";

const { values: opt } = parseArgs({
  options: {
    bin: { type: "string" },
    seconds: { type: "string", default: "40" },
    clients: { type: "string", default: "16" },
    rounds: { type: "string", default: "2" },
    rate: { type: "string", default: "0" },
    dir: { type: "string", default: tmpdir() },
  },
});
if (!opt.bin) {
  console.error("--bin <server binary> is required");
  process.exit(2);
}
const SECONDS = Number(opt.seconds);
const CLIENTS = Number(opt.clients);
const RATE = Number(opt.rate);
const NODES = 3;
const TICKS_PER_SECOND = 100; // USER_HZ on every Linux Nano supports
const agent = new http.Agent({ keepAlive: true, maxSockets: 256 });
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));

function call(port, method, path, body, type = "application/json") {
  return new Promise((done) => {
    const data = body === undefined ? "" : typeof body === "string" ? body : JSON.stringify(body);
    const req = http.request(
      {
        host: "127.0.0.1",
        port,
        method,
        path,
        agent,
        timeout: 15_000,
        headers: { "content-type": type, "content-length": Buffer.byteLength(data) },
      },
      (res) => {
        let text = "";
        res.on("data", (d) => (text += d));
        res.on("end", () => {
          let json = null;
          try {
            json = JSON.parse(text);
          } catch {
            // Not every answer is JSON.
          }
          done({ status: res.statusCode, json, text });
        });
      },
    );
    req.on("timeout", () => req.destroy(new Error("timeout")));
    req.on("error", (e) => done({ status: 0, json: null, text: String(e) }));
    req.end(data);
  });
}

function freePorts(n) {
  const held = Array.from({ length: n }, () => createServer());
  return Promise.all(held.map((s) => new Promise((ok) => s.listen(0, "127.0.0.1", () => ok(s))))).then(
    async (servers) => {
      const ports = servers.map((s) => s.address().port);
      await Promise.all(servers.map((s) => new Promise((ok) => s.close(ok))));
      return ports;
    },
  );
}

async function until(what, f, ms = 90_000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await f()) return;
    await sleep(200);
  }
  throw new Error(`timed out waiting for ${what}`);
}

/** CPU seconds and bytes written to disk by a process so far. */
function usage(pid) {
  const fields = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1].split(" ");
  const cpu = (Number(fields[11]) + Number(fields[12])) / TICKS_PER_SECOND;
  const written = Number(/^write_bytes: (\d+)/m.exec(readFileSync(`/proc/${pid}/io`, "utf8"))[1]);
  return { cpu, written };
}

const quantile = (sorted, q) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))] ?? null;

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs" targetNamespace="http://bpmn.io/schema/bpmn">
<bpmn:process id="cost" isExecutable="true">
<bpmn:startEvent id="start"><bpmn:outgoing>a</bpmn:outgoing></bpmn:startEvent>
<bpmn:sequenceFlow id="a" sourceRef="start" targetRef="work"/>
<bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="cost-work"/></bpmn:extensionElements><bpmn:incoming>a</bpmn:incoming><bpmn:outgoing>b</bpmn:outgoing></bpmn:serviceTask>
<bpmn:sequenceFlow id="b" sourceRef="work" targetRef="end"/>
<bpmn:endEvent id="end"><bpmn:incoming>b</bpmn:incoming></bpmn:endEvent>
</bpmn:process>
<bpmndi:BPMNDiagram id="d"><bpmndi:BPMNPlane id="p" bpmnElement="cost">
<bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36"/></bpmndi:BPMNShape>
<bpmndi:BPMNShape id="s2" bpmnElement="work"><dc:Bounds x="200" y="78" width="100" height="80"/></bpmndi:BPMNShape>
<bpmndi:BPMNShape id="s3" bpmnElement="end"><dc:Bounds x="360" y="100" width="36" height="36"/></bpmndi:BPMNShape>
<bpmndi:BPMNEdge id="e1" bpmnElement="a"><di:waypoint x="136" y="118"/><di:waypoint x="200" y="118"/></bpmndi:BPMNEdge>
<bpmndi:BPMNEdge id="e2" bpmnElement="b"><di:waypoint x="300" y="118"/><di:waypoint x="360" y="118"/></bpmndi:BPMNEdge>
</bpmndi:BPMNPlane></bpmndi:BPMNDiagram></bpmn:definitions>`;

async function run(mode) {
  const dir = mkdtempSync(join(resolve(opt.dir), "voter-read-cost-"));
  const ports = await freePorts(NODES);
  const nodes = ports.map((p) => `127.0.0.1:${p}`).join(",");
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^NANOBPMN?_/.test(k)));
  const servers = ports.map((port, id) => {
    const log = openSync(join(dir, `node-${id}.log`), "w");
    return spawn(resolve(opt.bin), [], {
      stdio: ["ignore", log, log],
      env: {
        ...env,
        PORT: String(port),
        NANOBPMN_DATA_DIR: join(dir, `node-${id}`),
        NANOBPMN_NODES: nodes,
        NANOBPMN_NODE_ID: String(id),
        NANOBPMN_RF: String(NODES),
        NANOBPMN_PARTITIONS: String(NODES),
        NANOBPMN_RAFT: "1",
        NANOBPMN_CLUSTER_SECRET: "cost-measurement",
        NANOBPMN_CLUSTER_TLS: "off",
        NANOBPMN_HISTORY_RESERVE_MB: "0",
        NANOBPMN_READ_MODEL_REPLICAS: mode,
      },
    });
  });
  try {
    await until("leaders on every node", async () => {
      const answers = await Promise.all(ports.map((p) => call(p, "GET", "/debug/raft")));
      return answers.every((a) => a.status === 200 && (a.text.match(/ leader=\d/g) ?? []).length === NODES);
    });
    const form =
      `--b\r\nContent-Disposition: form-data; name="resources"; filename="cost.bpmn"\r\n` +
      `Content-Type: application/xml\r\n\r\n${BPMN}\r\n--b--\r\n`;
    await until("the deployment", async () => {
      const r = await call(ports[0], "POST", "/v2/deployments", form, "multipart/form-data; boundary=b");
      return r.status === 200;
    });
    await sleep(3000);

    const before = servers.map((s) => usage(s.pid));
    const start = Date.now();
    const end = start + SECONDS * 1000;
    let created = 0;
    let completed = 0;
    let refused = 0;
    let unanswered = 0;
    const delays = [];
    const creates = newestCreate();
    const creators = Array.from({ length: CLIENTS }, async (_, i) => {
      for (let n = 0; Date.now() < end; n++) {
        if (RATE > 0) {
          const due = start + ((n * CLIENTS + i) * 1000) / RATE;
          if (due >= end) break;
          await sleep(Math.max(0, due - Date.now()));
        }
        const port = ports[(i + n) % NODES];
        const r = await call(port, "POST", "/v2/process-instances", {
          processDefinitionId: "cost",
          variables: { order: `${i}-${n}`, amount: n },
        });
        if (r.status === 200) {
          created++;
          creates.answered({ port, key: r.json?.processInstanceKey, from: performance.now() });
        } else {
          refused++;
          await sleep(20);
        }
      }
    });
    const workers = Array.from({ length: Math.max(3, CLIENTS / 2) }, async (_, i) => {
      while (Date.now() < end) {
        const port = ports[i % NODES];
        const r = await call(port, "POST", "/v2/jobs/activation", {
          type: "cost-work",
          worker: `w${i}`,
          timeout: 30_000,
          maxJobsToActivate: 16,
          requestTimeout: 1000,
        });
        const jobs = r.json?.jobs ?? [];
        if (jobs.length === 0) await sleep(20);
        await Promise.all(
          jobs.map(async (j) => {
            const done = await call(port, "POST", `/v2/jobs/${j.jobKey}/completion`, { variables: { ok: true } });
            if (done.status === 204) completed++;
          }),
        );
      }
    });
    // Search delay: from the create's answer until a search finds the
    // instance through the node that took the create. It samples the load's own
    // creates: extra ones would grow with the speed of the searches.
    const probe = (async () => {
      for (let made = await creates.next(); made; made = await creates.next()) {
        const { port, key, from } = made;
        for (;;) {
          const r = await call(port, "POST", "/v2/process-instances/search", {
            filter: { processInstanceKey: key },
          });
          if (r.json?.items?.length === 1) {
            delays.push(performance.now() - from);
            break;
          }
          if (r.status !== 200) refused++;
          // Owner-only: a create placed on another node is never found here.
          if (performance.now() - from > 3000) {
            unanswered++;
            break;
          }
          await sleep(5);
        }
        await sleep(50);
      }
    })();
    await Promise.all(creators);
    creates.end();
    await Promise.all([...workers, probe]);
    const seconds = (Date.now() - start) / 1000;
    await sleep(3000); // let the projections finish what the load queued
    const after = servers.map((s) => usage(s.pid));
    const sum = (key) => after.reduce((t, a, i) => t + a[key] - before[i][key], 0);
    delays.sort((a, b) => a - b);
    const ms = (v) => (v === null ? null : Number(v.toFixed(1)));
    return {
      mode,
      createdPerSecond: Number((created / seconds).toFixed(1)),
      completedPerSecond: Number((completed / seconds).toFixed(1)),
      refused,
      searchDelayMs: { p50: ms(quantile(delays, 0.5)), p99: ms(quantile(delays, 0.99)), samples: delays.length },
      notFoundIn3s: unanswered,
      cpuMsPerInstance: Number(((sum("cpu") * 1000) / created).toFixed(2)),
      cpuCores: Number((sum("cpu") / seconds).toFixed(2)),
      writtenKiBPerInstance: Number((sum("written") / 1024 / created).toFixed(1)),
    };
  } finally {
    await Promise.all(servers.map(stopChild));
    rmSync(dir, { recursive: true, force: true });
  }
}

for (let round = 0; round < Number(opt.rounds); round++) {
  // Alternate the order, so drift of the machine does not favour one mode.
  const modes = round % 2 === 0 ? ["owner", "voters"] : ["voters", "owner"];
  for (const mode of modes) console.log(JSON.stringify(await run(mode)));
}
agent.destroy();
