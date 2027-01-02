----------------------------- MODULE LGLateCopy ------------------------------
(* A late store copy fills the present stores. *)
EXTENDS LayoutGrow

MCBroken    == "lateCopy"
MCMaxFaults == 0
MCMaxWrites == 1
MCMaxLog    == 12
==============================================================================
