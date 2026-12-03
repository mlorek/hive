#!/usr/bin/env python3
"""Exhaustive state-space check of the HiveDAE erasure privilege model.

The model is a transition system over (grants, policy lifecycle, binding, data provenance).
Every command is guarded exactly as the engine guards it: the command -> privilege table
below is compared against the table extracted from the Java sources (extract_guards), and
the run fails if they differ, so the model cannot drift from the code.

What is checked (exit status 0 only if all hold):
  I1  only an ERASURE_ADMIN creates a grant, never for itself, never for another admin,
      and only while it holds no operational privilege
  I2  an ERASURE_ADMIN can run no operational command
  I3  a non-admin can change the grant table only by revoking its own grant
  I4  a principal holding a single privilege can run exactly the commands of that privilege
  I5  a version is applied to data only after VALIDATE by a POLICY_VALIDATE holder and
      ACTIVATE by a POLICY_ACTIVATE holder, through a binding made by a POLICY_MANAGE
      holder, in an ERASE by an ERASE holder; with the history-based rule its validator,
      activator and executor are pairwise distinct; DROP only removes all-DRAFT policies
  S1  under the paper's role assignment no coalition smaller than {DPO, engineer, operator}
      can get a newly loaded rule applied to data
  S2  (when the engine carries the history-based rule) no single non-admin principal can
      drive rule -> data whatever the administrator grants, and every coalition that can
      holds at least three operational accounts, administrator included or not
What is reported:
  F1  the smallest coalitions when the administrator may be part of the coalition
  F2  whether one non-admin principal alone can drive rule -> data when the administrator
      grants freely (without the history-based rule it can, so S2 is then only reported)

The history-based rule (ACTIVATE refused to the version's validator, ERASE refused to its
validator and activator) is modelled when the sources carry it; the model detects that from
PolicyPrivilegeUtils.requireDutySeparation and its two call sites.

Usage:  python3 privilege_model.py [--src <hive checkout>] [--enforce-ssod]
        --enforce-ssod models an engine that refuses a grant which would give one principal
        both POLICY_VALIDATE and ERASE (a static separation-of-duty constraint).
        --enforce-dsod / --no-dsod override what was detected in the sources, to compare the
        engine with and without the history-based rule.
"""
import argparse
import itertools
import os
import re
import sys
from collections import deque

V, A, M, E, X = "POLICY_VALIDATE", "POLICY_ACTIVATE", "POLICY_MANAGE", "ERASE", "EXPORT"
PRIVS = (V, A, M, E, X)

# command (analyzer method) -> privilege, as the engine guards it.
GUARDS = {
    # lifecycle
    "analyzeLoadErasurePolicy": V, "analyzeValidateErasurePolicy": V,
    "analyzeInvalidateErasurePolicy": V,
    "analyzeActivateErasurePolicy": A, "analyzeDeactivateErasurePolicy": A,
    "analyzeDropErasurePolicy": M,
    # binding, index, lock
    "analyzeAttachErasurePolicyCmd": M, "analyzeDetachErasurePolicyCmd": M,
    "analyzeCreateIndex": M, "analyzeDropIndex": M, "AlterIndexRebuildAnalyzer": M,
    "analyzeReleaseErasureLock": M,
    # execution and subject access
    "analyzeAnonymizeTable": E, "analyzeExtractFromTable": X,
    # read-only oversight
    "analyzeExplainAttachPolicy": V, "analyzeValidateErasureBinding": V,
    "analyzeAuditErasurePolicy": V, "analyzeAuditErasureBinding": V,
    "analyzeAuditErasureExecutions": V, "analyzeAuditErasureConflicts": V,
    "analyzeAuditErasureCompliance": V, "analyzeAuditByIdentity": V,
    "analyzeShowAllErasureLocks": V, "ShowErasurePolicyAnalyzer": V,
    "ShowErasurePolicyHistoryAnalyzer": V, "DescErasurePolicyAnalyzer": V,
}
# commands guarded by grant authority instead of a privilege
ADMIN_GUARDS = {
    "analyzeGrantPolicyPriv": "requireGrantAuthority",
    "analyzeRevokePolicyPriv": "requireRevokeAuthority",
    "ShowErasureGrantsAnalyzer": "requireGrantView",
}


# --------------------------------------------------------------------------- conformance
def extract_guards(src_root):
    """Read the privilege guard of every DAE command out of the Java sources."""
    ql = os.path.join(src_root, "ql/src/java/org/apache/hadoop/hive/ql")
    found, admin = {}, {}
    analyzer = open(os.path.join(ql, "anon/AnonStatementAnalyzer.java")).read().split("\n")
    meth = re.compile(r"^  (?:private|public|protected)\s+(?:static\s+)?[\w<>\[\], .]+\s+(\w+)\s*\(")
    cur = None
    for line in analyzer:
        m = meth.match(line)
        if m:
            cur = m.group(1)
        if cur is None or "private void requirePrivilege" in line:
            continue
        for p in re.findall(r"requirePrivilege\(PRIV_(\w+)", line):
            found.setdefault(cur, set()).add(p)
        for g in re.findall(r"(requireGrantAuthority|requireRevokeAuthority|requireGrantView)\(", line):
            admin[cur] = g
    others = [
        "ddl/policy/show/ShowErasurePolicyAnalyzer.java",
        "ddl/policy/show/ShowErasurePolicyHistoryAnalyzer.java",
        "ddl/policy/show/ShowErasureGrantsAnalyzer.java",
        "ddl/policy/desc/DescErasurePolicyAnalyzer.java",
        "ddl/index/AlterIndexRebuildAnalyzer.java",
    ]
    for rel in others:
        text = open(os.path.join(ql, rel)).read()
        name = os.path.basename(rel)[:-5]
        for p in re.findall(r"PRIV_(POLICY_\w+|ERASE|EXPORT)\b", text):
            if "requirePrivilege" in text:
                found.setdefault(name, set()).add(p)
        for g in re.findall(r"(requireGrantAuthority|requireRevokeAuthority|requireGrantView)\(", text):
            admin[name] = g
    return found, admin


def check_conformance(src_root):
    found, admin = extract_guards(src_root)
    problems = []
    for cmd, privs in sorted(found.items()):
        if len(privs) != 1:
            problems.append("%s is guarded by %d privileges %s" % (cmd, len(privs), sorted(privs)))
        elif cmd not in GUARDS:
            problems.append("%s (guard %s) is in the code but not in the model" % (cmd, sorted(privs)[0]))
        elif GUARDS[cmd] != sorted(privs)[0]:
            problems.append("%s: code guards with %s, model with %s" % (cmd, sorted(privs)[0], GUARDS[cmd]))
    for cmd in sorted(set(GUARDS) - set(found)):
        problems.append("%s is in the model but no guard was found in the code" % cmd)
    if admin != ADMIN_GUARDS:
        problems.append("grant-authority commands differ: code %s, model %s" % (admin, ADMIN_GUARDS))
    utils = open(os.path.join(
        src_root, "ql/src/java/org/apache/hadoop/hive/ql/anon/utils/PolicyPrivilegeUtils.java")).read()
    for needle, meaning in [
        ("if (isErasureAdmin(conf, principal)) {\n      throw", "an admin is refused every operational command"),
        ("if (!isErasureAdmin(conf, grantor))", "only an admin may grant"),
        ("if (heldGrantConflict(db, grantor))", "an admin holding a privilege may not grant"),
        ("if (grantor.equals(grantee))", "an admin may not grant to itself"),
        ("if (isErasureAdmin(conf, grantee))", "an admin may not be granted a privilege"),
        ("if (revoker != null && revoker.equals(target)) {\n      return;", "a principal may revoke its own grant"),
        ("if (!isErasureAdmin(conf, revoker))", "only an admin may revoke another principal's grant"),
    ]:
        if needle not in utils:
            problems.append("PolicyPrivilegeUtils no longer contains the check: " + meaning)
    return found, admin, problems


def detect_duty_separation(src_root):
    """True when the engine enforces the history-based rule at ACTIVATE and at ERASE."""
    ql = os.path.join(src_root, "ql/src/java/org/apache/hadoop/hive/ql")
    utils = open(os.path.join(ql, "anon/utils/PolicyPrivilegeUtils.java")).read()
    analyzer = open(os.path.join(ql, "anon/AnonStatementAnalyzer.java")).read()
    rule = ("public static void requireDutySeparation(" in utils
            and "if (principal.equals(validatedBy))" in utils
            and "if (principal.equals(activatedBy))" in utils)
    activate = "requireDutySeparation(conf, false, policyName, candidate)" in analyzer
    erase = "requireDutySeparation(conf, true, boundPolicyName, activeForErase)" in analyzer
    return rule and activate and erase, (rule, activate, erase)


# --------------------------------------------------------------------------- the model
ABSENT, DRAFT, VALIDATED, ACTIVE, INACTIVE, SUPERSEDED = range(6)
NAMES = ["ABSENT", "DRAFT", "VALIDATED", "ACTIVE", "INACTIVE", "SUPERSEDED"]


class Model:
    """State = (grants, versions, bound_by, applied).

    grants    frozenset of (principal, privilege)            catalogue-wide grants
    versions  tuple per version of (state, loader, validator, activator)
    bound_by  principal that attached the policy to the table, or None
    applied   frozenset of (version index, chain) where chain is the frozenset of principals
              whose commands led to that version being applied to data
    """

    def __init__(self, principals, admins, n_versions=1, allow_grants=True, enforce_ssod=False,
                 actors=None, track=True, enforce_dsod=False):
        self.principals = tuple(principals)
        self.admins = frozenset(admins)
        self.n = n_versions
        self.allow_grants = allow_grants
        self.enforce_ssod = enforce_ssod
        self.actors = frozenset(actors) if actors is not None else frozenset(principals)
        # track=False drops the "who did it" provenance (kept as a plain marker), which keeps
        # the state space small for the checks that only look at guards and grants
        self.track = track or enforce_dsod
        # history-based (dynamic) separation of duty: the account that validated a version may
        # not activate it, and neither of them may execute it
        self.enforce_dsod = enforce_dsod

    def initial(self, grants=()):
        return (frozenset(grants), tuple((ABSENT, None, None, None) for _ in range(self.n)),
                None, frozenset())

    def holds(self, grants, who, priv):
        return (who, priv) in grants

    def transitions(self, s):
        """Yield (actor, command, detail, next_state) for every enabled command."""
        grants, versions, bound_by, applied = s
        for who in self.principals:
            if who not in self.actors:
                continue
            is_admin = who in self.admins
            me = who if self.track else True
            # ---- grant / revoke (a grant to an account outside the acting set is never useful to it)
            if self.allow_grants:
                for target in self.principals:
                    if target not in self.actors:
                        continue
                    for priv in PRIVS:
                        g = (target, priv)
                        if g not in grants:
                            ok = (is_admin and target != who and target not in self.admins
                                  and not any(p == who for p, _ in grants))
                            if ok and self.enforce_ssod:
                                held = {q for p, q in grants if p == target} | {priv}
                                ok = not (V in held and E in held)
                            if ok:
                                yield who, "GRANT", g, (grants | {g}, versions, bound_by, applied)
                        else:
                            ok = (target == who) or (is_admin and not any(p == who for p, _ in grants))
                            if ok:
                                yield who, "REVOKE", g, (grants - {g}, versions, bound_by, applied)
            if is_admin:
                continue            # requirePrivilege refuses an admin outright
            # ---- lifecycle
            for i, (st, ld, vd, ac) in enumerate(versions):
                def put(new):
                    return versions[:i] + (new,) + versions[i + 1:]
                if self.holds(grants, who, V):
                    if st == ABSENT:
                        yield who, "LOAD", i, (grants, put((DRAFT, me, None, None)), bound_by, applied)
                    if st == DRAFT and not any(v[0] == VALIDATED for v in versions):
                        yield who, "VALIDATE", i, (grants, put((VALIDATED, ld, me, None)), bound_by, applied)
                    if st == VALIDATED:
                        yield who, "INVALIDATE", i, (grants, put((DRAFT, ld, None, None)), bound_by, applied)
                if self.holds(grants, who, A):
                    if st in (VALIDATED, INACTIVE) and not (self.enforce_dsod and who == vd):
                        nv = list(put((ACTIVE, ld, vd, me)))
                        for j, v in enumerate(nv):
                            if j != i and v[0] == ACTIVE:
                                nv[j] = (SUPERSEDED,) + v[1:]
                        yield who, "ACTIVATE", i, (grants, tuple(nv), bound_by, applied)
                    if st == ACTIVE:
                        yield who, "DEACTIVATE", i, (grants, put((INACTIVE, ld, vd, ac)), bound_by, applied)
            if self.holds(grants, who, M):
                present = [v for v in versions if v[0] != ABSENT]
                if present and all(v[0] == DRAFT for v in present):
                    cleared = tuple((ABSENT, None, None, None) for _ in versions)
                    yield who, "DROP", None, (grants, cleared, bound_by, applied)
                if bound_by is None and present:
                    yield who, "ATTACH", None, (grants, versions, me, applied)
                if bound_by is not None:
                    yield who, "DETACH", None, (grants, versions, None, applied)
            # ---- execution
            if self.holds(grants, who, E) and bound_by is not None:
                for i, (st, ld, vd, ac) in enumerate(versions):
                    if st == ACTIVE and not (self.enforce_dsod and who in (vd, ac)):
                        chain = frozenset({ld, vd, ac, bound_by, who}) if self.track else True
                        yield who, "ERASE", i, (grants, versions, bound_by, applied | {(i, chain)})

    def explore(self, start, on_transition=None, goal=None):
        """Breadth-first search. Returns (states, transitions, trace to the first goal state)."""
        seen = {start: None}
        queue = deque([start])
        n_tr = 0
        while queue:
            s = queue.popleft()
            if goal and goal(s):
                return len(seen), n_tr, self.trace(seen, s)
            for who, cmd, detail, t in self.transitions(s):
                n_tr += 1
                if on_transition:
                    on_transition(s, who, cmd, detail, t)
                if t not in seen:
                    seen[t] = (s, who, cmd, detail)
                    queue.append(t)
        return len(seen), n_tr, None

    @staticmethod
    def trace(seen, s):
        steps = []
        while seen[s] is not None:
            prev, who, cmd, detail = seen[s]
            steps.append((who, cmd, detail))
            s = prev
        return list(reversed(steps))


def fmt_step(step):
    who, cmd, detail = step
    if cmd in ("GRANT", "REVOKE"):
        return "%s: %s %s %s %s" % (who, cmd, detail[1], "TO" if cmd == "GRANT" else "FROM", detail[0])
    return "%s: %s%s" % (who, cmd, "" if detail is None else " v%d" % (detail + 1))


# --------------------------------------------------------------------------- the checks
def check_invariants(enforce_ssod, enforce_dsod=False):
    """I1-I3, I5 over every reachable state with the administrator granting freely."""
    principals, admins = ("admin", "u1", "u2"), ("admin",)
    m = Model(principals, admins, n_versions=1, allow_grants=True, enforce_ssod=enforce_ssod, track=False,
              enforce_dsod=enforce_dsod)
    bad = []

    def on(s, who, cmd, detail, t):
        grants = s[0]
        if cmd == "GRANT":
            target = detail[0]
            if who not in admins or target == who or target in admins or any(p == who for p, _ in grants):
                bad.append(("I1", who, cmd, detail))
        elif cmd == "REVOKE":
            if who not in admins and detail[0] != who:
                bad.append(("I3", who, cmd, detail))
        else:
            if who in admins:
                bad.append(("I2", who, cmd, detail))
            if t[0] != grants:
                bad.append(("I3", who, cmd, detail))
        if cmd == "DROP" and any(v[0] not in (ABSENT, DRAFT) for v in s[1]):
            bad.append(("I5-drop", who, cmd, detail))
        if cmd == "ERASE":
            st, ld, vd, ac = s[1][detail]
            ok = (st == ACTIVE and ld and vd and ac and s[2]
                  and (who, E) in grants)
            if not ok:
                bad.append(("I5-erase", who, cmd, detail))
            # with the history-based rule: validator, activator and executor are pairwise distinct
            if enforce_dsod and not (vd != ac and who != vd and who != ac):
                bad.append(("I5-distinct", who, cmd, detail))
        need = {"LOAD": V, "VALIDATE": V, "INVALIDATE": V, "ACTIVATE": A, "DEACTIVATE": A,
                "DROP": M, "ATTACH": M, "DETACH": M, "ERASE": E}.get(cmd)
        if need and (who, need) not in grants:
            bad.append(("guard", who, cmd, detail))

    states, trans, _ = m.explore(m.initial(), on_transition=on)
    return states, trans, bad


def check_single_privilege():
    """I4: holding exactly one privilege enables exactly that privilege's state-changing commands."""
    cmd_priv = {"LOAD": V, "VALIDATE": V, "INVALIDATE": V, "ACTIVATE": A, "DEACTIVATE": A,
                "DROP": M, "ATTACH": M, "DETACH": M, "ERASE": E}
    bad, seen_cmds = [], {p: set() for p in PRIVS}
    for priv in PRIVS:
        # helpers hold everything, so every lifecycle state is reachable; the subject holds one privilege
        principals = ("subject", "helper")
        m = Model(principals, (), n_versions=2, allow_grants=False, track=False)
        start = m.initial([("subject", priv)] + [("helper", p) for p in PRIVS])

        def on(s, who, cmd, detail, t, priv=priv):
            if who == "subject":
                seen_cmds[priv].add(cmd)
                if cmd_priv[cmd] != priv:
                    bad.append((priv, cmd))
        m.explore(start, on_transition=on)
    for priv in PRIVS:
        expected = {c for c, p in cmd_priv.items() if p == priv}
        if seen_cmds[priv] != expected:
            bad.append((priv, "enabled %s, expected %s" % (sorted(seen_cmds[priv]), sorted(expected))))
    return seen_cmds, bad


ROLES = {"dpo": (V,), "engineer": (A, M), "operator": (E,), "sar_officer": (X,), "outsider": ()}


def coalitions(with_admin, enforce_ssod, enforce_dsod=False):
    """Smallest sets of accounts that can get a newly loaded rule applied to data."""
    people = tuple(ROLES)
    grants = [(p, q) for p, qs in ROLES.items() for q in qs]
    result = []
    universe = people + (("admin",) if with_admin else ())
    for size in range(1, len(universe) + 1):
        for c in itertools.combinations(universe, size):
            if any(set(r) <= set(c) for r, _ in result):
                continue                      # a smaller winning coalition is contained in it
            m = Model(universe if with_admin else people, ("admin",) if with_admin else (),
                      n_versions=1, allow_grants=with_admin, enforce_ssod=enforce_ssod, actors=c,
                      enforce_dsod=enforce_dsod)
            _, _, tr = m.explore(m.initial(grants), goal=lambda s: bool(s[3]))
            if tr is not None:
                result.append((c, tr))
    return result


def single_principal_takeover(enforce_ssod, enforce_dsod=False):
    """F2: with a freely granting administrator, can one non-admin drive rule -> data alone?"""
    m = Model(("admin", "u1"), ("admin",), n_versions=1, allow_grants=True, enforce_ssod=enforce_ssod,
              enforce_dsod=enforce_dsod)
    goal = lambda s: any(chain == frozenset({"u1"}) for _, chain in s[3])
    return m.explore(m.initial(), goal=goal)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--src", default=os.path.normpath(os.path.join(here, "..", "..", "..")))
    ap.add_argument("--enforce-ssod", action="store_true")
    ap.add_argument("--enforce-dsod", action="store_true")
    ap.add_argument("--no-dsod", action="store_true")
    args = ap.parse_args()
    failed = False
    in_code, parts = detect_duty_separation(args.src)
    if args.no_dsod:
        args.enforce_dsod = False
    elif not args.enforce_dsod:
        args.enforce_dsod = in_code

    print("== conformance: model guards vs Java sources (%s)" % args.src)
    found, admin, problems = check_conformance(args.src)
    by_priv = {p: sorted(c for c, q in GUARDS.items() if q == p) for p in PRIVS}
    for p in PRIVS:
        print("   %-16s %2d commands" % (p, len(by_priv[p])))
    print("   grant authority  %2d commands (GRANT, REVOKE, SHOW ERASURE GRANTS)" % len(admin))
    for pr in problems:
        print("   MISMATCH: " + pr)
    print("   %s" % ("FAILED" if problems else "ok: %d guarded commands, every one by exactly one privilege"
                     % len(found)))
    failed |= bool(problems)
    print("   history-based duty separation in the sources: %s (rule %s, ACTIVATE %s, ERASE %s); modelled: %s"
          % ("yes" if in_code else "no", parts[0], parts[1], parts[2], "yes" if args.enforce_dsod else "no"))

    print("== I1-I3, I5: administrator grants freely, 1 admin + 2 users, 1 policy version%s"
          % ((" [SSoD enforced]" if args.enforce_ssod else "") + (" [DSoD enforced]" if args.enforce_dsod else "")))
    states, trans, bad = check_invariants(args.enforce_ssod, args.enforce_dsod)
    print("   %d reachable states, %d transitions, %d violations" % (states, trans, len(bad)))
    for b in bad[:10]:
        print("   VIOLATION %s" % (b,))
    failed |= bool(bad)

    print("== I4: a single privilege enables exactly its own commands")
    seen_cmds, bad = check_single_privilege()
    for p in PRIVS:
        print("   %-16s -> %s" % (p, ", ".join(sorted(seen_cmds[p])) or "(no state-changing command)"))
    for b in bad:
        print("   VIOLATION %s" % (b,))
    failed |= bool(bad)

    print("== S1: paper role assignment, grants fixed (" +
          "; ".join("%s={%s}" % (r, ",".join(q) or "-") for r, q in ROLES.items()) + ")")
    res = coalitions(with_admin=False, enforce_ssod=args.enforce_ssod, enforce_dsod=args.enforce_dsod)
    for c, tr in res:
        print("   minimal coalition %s:  %s" % (set(c), "  ->  ".join(fmt_step(s) for s in tr)))
    ok = [set(c) for c, _ in res] == [{"dpo", "engineer", "operator"}]
    print("   %s" % ("ok: the only minimal coalition is {dpo, engineer, operator}" if ok else "FAILED"))
    failed |= not ok

    print("== F1: same roles, the administrator account may join the coalition")
    with_admin = coalitions(with_admin=True, enforce_ssod=args.enforce_ssod, enforce_dsod=args.enforce_dsod)
    shown = 0
    for c, tr in with_admin:
        if shown < 4:
            print("   minimal coalition %s (%d accounts):  %s"
                  % (set(c), len(c), "  ->  ".join(fmt_step(s) for s in tr)))
        shown += 1
    if shown > 4:
        print("   ... %d minimal coalitions in total" % shown)
    fewest_ops = min(len([a for a in c if a != "admin"]) for c, _ in with_admin)
    print("   fewest operational accounts in any coalition: %d" % fewest_ops)

    print("== F2: can one non-admin principal alone drive rule -> data if the administrator grants freely?")
    states, trans, tr = single_principal_takeover(args.enforce_ssod, args.enforce_dsod)
    if tr is None:
        print("   no: unreachable in %d states (separation of duties holds against any grant sequence)" % states)
    else:
        print("   yes, after these grants: " + "  ->  ".join(fmt_step(s) for s in tr))
        print("   so separation of duties rests on the administrator's grant discipline, not on the engine")
    if args.enforce_dsod:
        s2 = tr is None and fewest_ops >= 3
        print("== S2: with the history-based rule, one principal alone is impossible and every coalition"
              " holds >= 3 operational accounts: %s" % ("ok" if s2 else "FAILED"))
        failed |= not s2

    print("== result: %s" % ("FAILED" if failed else "all invariants hold"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
