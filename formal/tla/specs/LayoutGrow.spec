# Spec descriptor for LayoutGrow (#4337): a cluster of one grows to three voters
# (ADR 0076). Self-contained; see formal/README.md ("Adding a spec family").
#
# Anti-drift anchor: `Step` is `next_grow_step` / `next_cancel_step` in
# server/crates/nano-server-runtime/src/layout_change.rs, which has an exhaustive
# test. No trace fixtures: the replay parser knows only BPMN token flow.

SPEC_NAME="LayoutGrow"
SPEC_MODELS_DIR="raft"
SPEC_MODELS_GLOB="LG*.tla"

SPEC_CONSTANTS=(
  "Broken    <- MCBroken"
  "MaxFaults <- MCMaxFaults"
  "MaxWrites <- MCMaxWrites"
  "MaxLog    <- MCMaxLog"
)

SPEC_INVARIANTS=(TypeOK NoLostWrite OneHistory NoLateChange RecordedIsCommitted NoNewWeakness NoHole)
SPEC_PROPERTIES=(Ends)

# Each row but the first removes one rule of ADR 0076, and the violation is the
# proof that the model needs the rule.
SPEC_EXPECTED=(
  "LGGrow        pass"
  "LGNoExpected  violates:NoLateChange,RecordedIsCommitted"
  "LGNoStart     violates:NoLateChange,RecordedIsCommitted"
  "LGBlindStart  violates:NoLateChange"
  "LGTwoActions  violates:NoLateChange"
  "LGNoSettle    violates:NoLateChange,RecordedIsCommitted"
  "LGUncommitted violates:RecordedIsCommitted"
  "LGTwoVoters   violates:NoNewWeakness"
  "LGLateCopy    violates:NoHole"
  "LGEmptied     violates:NoLostWrite,OneHistory"
)
