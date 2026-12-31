------------------------------ MODULE LGNoStart ------------------------------
(* A runner sends without a start record. *)
EXTENDS LayoutGrow

MCBroken    == "noStart"
MCMaxFaults == 0
MCMaxWrites == 1
MCMaxLog    == 12
==============================================================================
