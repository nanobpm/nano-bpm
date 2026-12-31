------------------------------ MODULE LayoutGrow ------------------------------
(***************************************************************************)
(* Growing a cluster of one to three voters (#4337, ADR 0076 sections 3-5). *)
(*                                                                         *)
(* Two groups run together. The layout group holds the change slot: which  *)
(* step is next, and the start record of the step that runs. One partition *)
(* group is a small Raft with joint membership as openraft does it: the    *)
(* effective membership is the last one in the log, committed or not, and   *)
(* a change is refused while that entry is not committed.                  *)
(*                                                                         *)
(* A runner looks at the partition (View), stores a start record (Begin)   *)
(* and only then sends the request. The request may arrive at any later     *)
(* time (Deliver), also after a cancel. Views survive too: a runner that    *)
(* was stopped may go on with an old one, next to another runner.          *)
(*                                                                         *)
(* Left out: the layout group is one register that changes only with a      *)
(* quorum, because Raft makes it one. The two learners are added and        *)
(* removed together, since a learner is in no quorum. A follower gets all   *)
(* missing entries at once. Only one member copies stores, since the two do *)
(* not meet. A forced recovery is slice 5 of the ADR.                       *)
(*                                                                         *)
(* `Broken` removes one rule. Every such model must fail.                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Broken,     \* the rule that is missing, or "none"
    MaxFaults,  \* crashes, lost disks and elections against a live leader
    MaxWrites,
    MaxLog      \* bounds the log where a missing rule would let it grow

ASSUME Broken \in {"none", "noExpected", "noStart", "twoActions", "noSettle",
                   "uncommittedView", "blindStart", "lateCopy", "twoVoters", "emptiedVotes"}

First == 1
New   == {2, 3}
Nodes == {First} \cup New
Copiers == {2}

VARIABLES
    up, out,        \* out: the disk was lost, so the member is refused for good
    role, term, log,
    committed,      \* the longest log prefix that was ever committed
    commitTerm,     \* the highest term that committed
    split,          \* two leaders committed different entries
    faults, writes,
    lay,            \* the layout: change state, layout voters, finished steps
    started,        \* the start record of the current step
    viewed, sent,   \* requests a runner has in mind, and requests under way
    resume,         \* only "twoActions": calls that still owe a second entry
    late,           \* a request of a closed change changed the membership
    store, storeId, copies, hole

raft   == <<role, term, log, committed, commitTerm, split>>
layout == <<lay, started, viewed, sent, resume, late>>
stores == <<store, storeId, copies, hole>>
vars   == <<up, out, faults, writes, raft, layout, stores>>

\* The model of this rule needs two faults: a lost disk, and an election against
\* a live leader. It has them only once all vote and the write is made, and has no
\* crash and no cancel. That keeps it small, and "none" has them all.
Narrow == Broken = "emptiedVotes"
MayFail == faults < MaxFaults /\ (Narrow => lay.votes /\ writes = MaxWrites)

\* A runner with an old view that can still act on it.
Unchecked == Broken \in {"noStart", "blindStart"}

None == [kind |-> "none", exp |-> <<0, 0>>, to |-> {}]

------------------------------------------------------------------------------
\* The partition group.

Conf(vs, ln) == [vs |-> vs, ln |-> ln]
NoConf       == Conf({}, {})
Entry(t, k, c) == [t |-> t, k |-> k, c |-> c]

\* The index of the effective membership entry, 0 in an empty log.
RECURSIVE LastConf(_, _)
LastConf(l, i) == IF i = 0 THEN 0 ELSE IF l[i].k = "conf" THEN i ELSE LastConf(l, i - 1)
EffAt(l) == LastConf(l, Len(l))
Eff(l)   == LET at == EffAt(l) IN IF at = 0 THEN NoConf ELSE l[at].c
EffId(l) == LET at == EffAt(l) IN IF at = 0 THEN <<0, 0>> ELSE <<l[at].t, at>>
Voters(c)  == UNION c.vs
Members(c) == Voters(c) \cup c.ln
Uniform(c) == Cardinality(c.vs) = 1
\* The voters a joint membership goes to. Voters are only ever added.
Target(c)  == Voters(c)

Majority(s, q) == 2 * Cardinality(s \cap q) > Cardinality(s)
Quorum(c, q)   == c.vs # {} /\ \A s \in c.vs : Majority(s, q)

IsPrefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a
LastTerm(l)    == IF l = <<>> THEN 0 ELSE l[Len(l)].t
UpToDate(a, b) == \/ LastTerm(a) > LastTerm(b)
                  \/ LastTerm(a) = LastTerm(b) /\ Len(a) >= Len(b)

Live     == {n \in Nodes : up[n] /\ n \notin out}
Higher(a, b) == IF a > b THEN a ELSE b
MaxTerm  == Higher(term[1], Higher(term[2], term[3]))
Leading  == {n \in Live : role[n] = "leader"}
\* The leader that a linearizable read finds.
Current  == {n \in Leading : term[n] = MaxTerm /\ Quorum(Eff(log[n]), {m \in Live : term[m] <= term[n]})}

------------------------------------------------------------------------------
\* What must hold.

\* M1: what was committed, every later leader has.
NoLostWrite ==
    \A n \in Leading : term[n] >= commitTerm => IsPrefix(committed, log[n])

\* M2: two leaders never commit different entries.
OneHistory == ~split

\* C3: a request of a change that is over changes no membership.
NoLateChange == ~late

\* C4: what the layout records as voters did commit.
RecordedIsCommitted == lay.votes => Eff(committed).vs = {Nodes}

\* M6: losing one member stops the group only if it also would before the change
\* or after it.
NoNewWeakness ==
    \A n \in Current, m \in Nodes :
        (/\ Majority({First}, Nodes \ {m})
         /\ Majority(Nodes, Nodes \ {m})) => Quorum(Eff(log[n]), Nodes \ {m})

\* D1: a complete copy has every row.
NoHole == \A n \in Copiers : store[n] = "complete" => ~hole[n]

Safe == NoLostWrite /\ OneHistory /\ NoLateChange /\ RecordedIsCommitted /\
        NoNewWeakness /\ NoHole

\* Nothing follows a violation, so that a broken model stays small. Part of every
\* action, because TLC reports each one only if `Next` lists nothing else.
Go == Broken = "none" \/ Safe

------------------------------------------------------------------------------
\* The partition group.

Elect(n) ==
    /\ Go
    /\ n \in Live
    /\ role[n] # "leader"
    /\ n \in Voters(Eff(log[n]))
    /\ \/ {m \in Leading : term[m] = MaxTerm} = {} /\ UNCHANGED faults
       \/ /\ {m \in Leading : term[m] = MaxTerm} # {}
          /\ MayFail
          /\ faults' = faults + 1
    /\ \E q \in SUBSET {m \in Live : UpToDate(log[n], log[m])} :
         /\ n \in q
         /\ q \subseteq Voters(Eff(log[n]))
         /\ Quorum(Eff(log[n]), q)
         /\ term' = [m \in Nodes |-> IF m \in q THEN MaxTerm + 1 ELSE term[m]]
         /\ role' = [m \in Nodes |-> IF m = n THEN "leader"
                                     ELSE IF m \in q THEN "follower" ELSE role[m]]
    /\ log' = [log EXCEPT ![n] = Append(@, Entry(MaxTerm + 1, "blank", NoConf))]
    /\ UNCHANGED <<up, out, writes, committed, commitTerm, split, layout, stores>>

Replicate(n, m) ==
    /\ Go
    /\ n \in Leading /\ m \in Live /\ n # m
    /\ m \in Members(Eff(log[n]))
    /\ term[m] <= term[n]
    /\ log[m] # log[n] \/ term[m] < term[n]
    /\ log'  = [log EXCEPT ![m] = log[n]]
    /\ term' = [term EXCEPT ![m] = term[n]]
    /\ role' = [role EXCEPT ![m] = "follower"]
    /\ UNCHANGED <<up, out, faults, writes, committed, commitTerm, split, layout, stores>>

Holds(n, i) == {m \in Nodes : /\ term[m] = term[n]
                              /\ Len(log[m]) >= i
                              /\ SubSeq(log[m], 1, i) = SubSeq(log[n], 1, i)}
Commit(n) ==
    /\ Go
    /\ n \in Leading
    /\ \E i \in 1..Len(log[n]) :
         LET p == SubSeq(log[n], 1, i) IN
         /\ log[n][i].t = term[n]
         /\ Quorum(Eff(log[n]), Holds(n, i))
         /\ ~IsPrefix(p, committed)
         /\ split'      = (split \/ ~IsPrefix(committed, p))
         /\ committed'  = p
         /\ commitTerm' = IF term[n] > commitTerm THEN term[n] ELSE commitTerm
    /\ UNCHANGED <<up, out, faults, writes, role, term, log, layout, stores>>

Write(n) ==
    /\ Go
    /\ n \in Leading
    /\ writes < MaxWrites
    /\ writes' = writes + 1
    /\ log' = [log EXCEPT ![n] = Append(@, Entry(term[n], "write", NoConf))]
    /\ UNCHANGED <<up, out, faults, role, term, committed, commitTerm, split, layout, stores>>

------------------------------------------------------------------------------
\* Faults.

\* A copy that is not complete is thrown away and gets a new id at the restart.
Reset(S) ==
    /\ store'   = [n \in Copiers |-> IF n \in S THEN "none" ELSE store[n]]
    /\ storeId' = [n \in Copiers |-> IF n \in S THEN storeId[n] + 1 ELSE storeId[n]]
    /\ UNCHANGED <<copies, hole>>

Crash(n) ==
    /\ Go
    /\ ~Narrow
    /\ n \in Live
    /\ MayFail
    /\ faults' = faults + 1
    /\ up'   = [up EXCEPT ![n] = FALSE]
    /\ role' = [role EXCEPT ![n] = "follower"]
    /\ IF n \in Copiers /\ store[n] = "building" THEN Reset({n}) ELSE UNCHANGED stores
    /\ UNCHANGED <<out, writes, term, log, committed, commitTerm, split, layout>>

Restart(n) ==
    /\ Go
    /\ ~up[n]
    /\ up' = [up EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<out, faults, writes, raft, layout, stores>>

\* The disk of a new member is lost. Its directory id is gone, so the layout no
\* longer knows it (M3).
LoseDisk(n) ==
    /\ Go
    /\ n \in New \cap Live
    /\ log[n] # <<>>
    /\ MayFail
    /\ faults' = faults + 1
    /\ out'  = IF Broken = "emptiedVotes" THEN out ELSE out \cup {n}
    /\ log'  = [log EXCEPT ![n] = <<>>]
    /\ term' = [term EXCEPT ![n] = 0]
    /\ role' = [role EXCEPT ![n] = "follower"]
    /\ Reset({n})
    /\ UNCHANGED <<up, writes, committed, commitTerm, split, layout>>

------------------------------------------------------------------------------
\* The layout group and the runner.

LayoutConf ==
    CASE lay.group = "one"   -> {{First}}
      [] lay.group = "joint" -> {{First}, Nodes}
      [] lay.group = "three" -> {Nodes}
LayoutUp == Quorum(Conf(LayoutConf, {}), Live)

OfMembership == {"follow", "vote", "settle", "unfollow"}

\* `next_grow_step` and `next_cancel_step`
\* (server/crates/nano-server-runtime/src/layout_change.rs).
Step ==
    IF lay.state = "running" THEN
        CASE lay.group # "three" -> "layout"
          [] lay.group = "three" /\ ~lay.votes /\ ~lay.follows -> "follow"
          [] lay.group = "three" /\ ~lay.votes /\ lay.follows  -> "vote"
          [] lay.group = "three" /\ lay.votes /\ ~lay.projects -> "project"
          [] OTHER -> "close"
    ELSE IF lay.state = "cancelled" THEN
        IF started.kind \in {"follow", "vote", "settle"} /\ Broken # "noSettle" THEN "settle"
        ELSE IF lay.follows /\ ~lay.votes THEN "unfollow"
        ELSE "close"
    ELSE "none"

GrowLayout ==
    /\ Go
    /\ LayoutUp
    /\ \/ lay.group = "one" /\ lay.state = "running" /\ New \subseteq Live
          /\ lay' = [lay EXCEPT !.group = "joint"]
       \/ lay.group = "joint" /\ lay' = [lay EXCEPT !.group = "three"]
    /\ UNCHANGED <<up, out, faults, writes, raft, started, viewed, sent, resume, late, stores>>

\* What a runner may see: the leader's membership entry, once it is committed.
Seen(n) ==
    /\ n \in Current
    /\ \/ Broken = "uncommittedView"
       \/ EffAt(log[n]) <= Len(committed) /\ IsPrefix(SubSeq(log[n], 1, EffAt(log[n])), committed)

CaughtUp(n) == \A m \in New : m \in Live /\ log[m] = log[n]

Goal(c) ==
    IF Broken = "twoVoters" /\ 2 \notin Voters(c) THEN {First, 2} ELSE Nodes

Finished(c, id) ==
    CASE Step = "follow"   -> New \subseteq Members(c)
      [] Step = "vote"     -> c.vs = {Nodes}
      [] Step = "settle"   -> started.kind = "settle" /\ started.exp # id /\ Uniform(c)
      [] OTHER             -> c.ln = {}  \* unfollow

RequestTo(c) == IF Step = "vote" THEN Voters(c) \cup Goal(c) ELSE Target(c)

View ==
    /\ Go
    /\ LayoutUp
    /\ Step \in OfMembership
    /\ \E n \in Nodes :
         LET c == Eff(log[n])
             r == [kind |-> Step, exp |-> EffId(log[n]), to |-> RequestTo(c)]
         IN /\ Seen(n)
            /\ ~Finished(c, r.exp)
            /\ (Step = "vote" /\ Uniform(c)) => CaughtUp(n)
            /\ r \notin sent
            /\ [req |-> r, was |-> started] \notin viewed
            /\ viewed' = viewed \cup {[req |-> r, was |-> started]}
    /\ UNCHANGED <<up, out, faults, writes, raft, lay, started, sent, resume, late, stores>>

\* The start record names the one it replaces. So a view from before another
\* record is of no use, and is dropped here to keep the model small.
Begin ==
    /\ Go
    /\ LayoutUp
    /\ \E v \in viewed :
         /\ v.req.kind = Step \/ Broken = "noStart"
         /\ v.was = started \/ Unchecked
         /\ started' = IF Broken = "noStart" THEN started ELSE v.req
         /\ sent'    = sent \cup {v.req}
         /\ viewed'  = IF Unchecked THEN viewed \ {v} ELSE {}
    /\ UNCHANGED <<up, out, faults, writes, raft, lay, resume, late, stores>>

\* The leader of the partition compares and appends in one turn.
Result(r, c) ==
    CASE r.kind = "follow"   -> Conf(c.vs, c.ln \cup (New \ Voters(c)))
      [] r.kind = "unfollow" -> Conf(c.vs, {})
      [] OTHER -> IF c.vs = {r.to} \/ ~Uniform(c)
                  THEN Conf({r.to}, c.ln \ r.to)
                  ELSE Conf(c.vs \cup {r.to}, c.ln \ r.to)

EffCommitted(n) ==
    /\ EffAt(log[n]) <= Len(committed)
    /\ IsPrefix(SubSeq(log[n], 1, EffAt(log[n])), committed)

Accepts(n, r) ==
    /\ EffCommitted(n)
    /\ Len(log[n]) < MaxLog
    /\ Broken = "noExpected" \/ r.exp = EffId(log[n])
    /\ r.kind \in {"vote", "settle"} => r.to \subseteq Members(Eff(log[n]))

Closed == lay.state = "closed" \/ lay.state = "undone"

\* An entry of a leader that was replaced never commits, so it changes nothing.
IsLate(n) == Closed /\ term[n] = MaxTerm

Deliver ==
    /\ Go
    /\ \E r \in sent, n \in Leading :
         LET c == Result(r, Eff(log[n])) IN
         /\ sent' = sent \ {r}
         /\ IF Accepts(n, r)
            THEN /\ log'  = [log EXCEPT ![n] = Append(@, Entry(term[n], "conf", c))]
                 /\ late' = (late \/ IsLate(n))
                 /\ resume' = IF Broken = "twoActions" /\ ~Uniform(c)
                              THEN resume \cup {[at |-> n, to |-> r.to]} ELSE resume
            ELSE UNCHANGED <<log, late, resume>>
    /\ UNCHANGED <<up, out, faults, writes, role, term, committed, commitTerm, split,
                   lay, started, viewed, stores>>

\* Only "twoActions": the caller of the first phase sends the second one, and
\* nothing compares what became of the membership in between.
Resume ==
    /\ Go
    /\ \E r \in resume :
         /\ r.at \in Leading
         /\ EffCommitted(r.at)
         /\ log'  = [log EXCEPT ![r.at] =
                Append(@, Entry(term[r.at], "conf", Conf({r.to}, {})))]
         /\ late' = (late \/ IsLate(r.at))
         /\ resume' = resume \ {r}
    /\ UNCHANGED <<up, out, faults, writes, role, term, committed, commitTerm, split,
                   lay, started, viewed, sent, stores>>

Finish ==
    /\ Go
    /\ LayoutUp
    /\ Step \in OfMembership
    /\ \E n \in Nodes :
         LET c == Eff(log[n]) IN
         /\ Seen(n)
         /\ Finished(c, EffId(log[n]))
         /\ (Step = "follow") => CaughtUp(n)
         /\ lay' = [lay EXCEPT !.follows = c.ln # {} \/ New \subseteq Voters(c),
                               !.votes   = New \subseteq Voters(c)]
    /\ started' = None
    /\ viewed'  = IF Unchecked THEN viewed ELSE {}
    \* Members that no longer follow delete their stores.
    /\ IF Step = "unfollow" THEN Reset(New) ELSE UNCHANGED stores
    /\ UNCHANGED <<up, out, faults, writes, raft, sent, resume, late>>

Project ==
    /\ Go
    /\ LayoutUp
    /\ Step = "project"
    /\ \A n \in Copiers : store[n] = "complete"
    /\ lay' = [lay EXCEPT !.projects = TRUE]
    /\ UNCHANGED <<up, out, faults, writes, raft, started, viewed, sent, resume, late, stores>>

Close ==
    /\ Go
    /\ LayoutUp
    /\ Step = "close"
    /\ lay' = [lay EXCEPT !.state = IF @ = "running" THEN "closed" ELSE "undone"]
    /\ UNCHANGED <<up, out, faults, writes, raft, started, viewed, sent, resume, late, stores>>

Cancel ==
    /\ Go
    /\ ~Narrow
    /\ LayoutUp
    /\ lay.state = "running"
    /\ lay' = [lay EXCEPT !.state = "cancelled"]
    \* These views were for a step that no longer comes.
    /\ viewed' = IF Unchecked THEN viewed ELSE {}
    /\ UNCHANGED <<up, out, faults, writes, raft, started, sent, resume, late, stores>>

------------------------------------------------------------------------------
\* Searchable stores (S5). A member copies for itself, from the first member.

StartCopy(n) ==
    /\ Go
    /\ n \in Live /\ First \in Live
    /\ n \in Members(Eff(log[n]))
    /\ store[n] = "none"
    /\ store'  = [store EXCEPT ![n] = "building"]
    /\ copies' = copies \cup {[to |-> n, id |-> storeId[n]]}
    /\ UNCHANGED <<up, out, faults, writes, raft, layout, storeId, hole>>

\* A copy for other stores than the present ones lacks rows. It is dropped.
CopyArrives(n) ==
    /\ Go
    /\ n \in Live
    /\ \E c \in copies :
         /\ c.to = n
         /\ copies' = copies \ {c}
         /\ IF c.id = storeId[n] \/ (Broken = "lateCopy" /\ store[n] = "building")
            THEN /\ store' = [store EXCEPT ![n] = "complete"]
                 /\ hole'  = [hole EXCEPT ![n] = c.id # storeId[n]]
            ELSE UNCHANGED <<store, hole>>
    /\ UNCHANGED <<up, out, faults, writes, raft, layout, storeId>>

------------------------------------------------------------------------------

Init ==
    /\ up   = [n \in Nodes |-> TRUE]
    /\ out  = {}
    /\ role = [n \in Nodes |-> IF n = First THEN "leader" ELSE "follower"]
    /\ term = [n \in Nodes |-> IF n = First THEN 1 ELSE 0]
    /\ log  = [n \in Nodes |-> IF n = First
                               THEN <<Entry(1, "conf", Conf({{First}}, {}))>> ELSE <<>>]
    /\ committed  = log[First]
    /\ commitTerm = 1
    /\ split = FALSE
    /\ faults = 0 /\ writes = 0
    /\ lay = [state |-> "running", group |-> "one",
              follows |-> FALSE, votes |-> FALSE, projects |-> FALSE]
    /\ started = None
    /\ viewed = {} /\ sent = {} /\ resume = {} /\ late = FALSE
    /\ store   = [n \in Copiers |-> "none"]
    /\ storeId = [n \in Copiers |-> 1]
    /\ copies = {}
    /\ hole = [n \in Copiers |-> FALSE]

\* Nothing has to happen. `Ends` finds a state in which the change is stuck.
Stay == UNCHANGED <<up, out, faults, writes, raft, layout, stores>>

Next ==
    \/ GrowLayout
    \/ View
    \/ Begin
    \/ Deliver
    \/ Resume
    \/ Finish
    \/ Project
    \/ Close
    \/ Cancel
    \/ \E n \in Nodes : Elect(n)
    \/ \E n, m \in Nodes : Replicate(n, m)
    \/ \E n \in Nodes : Commit(n)
    \/ \E n \in Nodes : Write(n)
    \/ \E n \in Nodes : Crash(n)
    \/ \E n \in Nodes : Restart(n)
    \/ \E n \in New : LoseDisk(n)
    \/ \E n \in Copiers : StartCopy(n)
    \/ \E n \in Copiers : CopyArrives(n)
    \/ Stay

\* The runner and the partition are separate processes, and each goes on. Not
\* every action needs its own fairness: this is less to assume, and much less for
\* TLC to check.
RunnerGoesOn ==
    GrowLayout \/ View \/ Begin \/ Deliver \/ Finish \/ Project \/ Close
PartitionGoesOn ==
    \/ \E n \in Nodes : Elect(n) \/ Commit(n) \/ Restart(n)
    \/ \E n, m \in Nodes : Replicate(n, m)
    \/ \E n \in Copiers : StartCopy(n) \/ CopyArrives(n)

Spec == Init /\ [][Next]_vars /\ WF_vars(RunnerGoesOn) /\ WF_vars(PartitionGoesOn)

------------------------------------------------------------------------------

TypeOK ==
    /\ role \in [Nodes -> {"leader", "follower"}]
    /\ lay.state \in {"running", "cancelled", "closed", "undone"}
    /\ faults \in 0..MaxFaults /\ writes \in 0..MaxWrites
    /\ store \in [Copiers -> {"none", "building", "complete"}]

\* The change ends once faults stop. A member that lost its disk is refused, so a
\* grow then waits for the operator.
Ends == <>(Closed \/ out # {} \/ ~Safe)

==============================================================================
