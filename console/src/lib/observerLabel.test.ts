import assert from "node:assert/strict";
import { test } from "node:test";

import { observerLabel } from "./observerLabel.ts";

test("observer label shows the lag only when the gateway knows it", () => {
  assert.equal(
    observerLabel({ node_id: 3, replication_lag: 0 }),
    "node 3 (lag 0)",
  );
  assert.equal(
    observerLabel({ node_id: 4, replication_lag: 12 }),
    "node 4 (lag 12)",
  );
  assert.equal(observerLabel({ node_id: 3, replication_lag: null }), "node 3");
});
