---------------------------- MODULE LGUncommitted ----------------------------
(* A runner trusts an entry that is not committed. *)
EXTENDS LayoutGrow

MCBroken    == "uncommittedView"
MCMaxFaults == 0
MCMaxWrites == 1
MCMaxLog    == 12
==============================================================================
