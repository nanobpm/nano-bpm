------------------------------ MODULE LGEmptied ------------------------------
(* A member with a lost disk still votes. *)
EXTENDS LayoutGrow

MCBroken    == "emptiedVotes"
MCMaxFaults == 2
MCMaxWrites == 1
MCMaxLog    == 12
==============================================================================
