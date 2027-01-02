----------------------------- MODULE LGNoSettle ------------------------------
(* A cancel closes without a newer membership entry. *)
EXTENDS LayoutGrow

MCBroken    == "noSettle"
MCMaxFaults == 0
MCMaxWrites == 1
MCMaxLog    == 12
==============================================================================
