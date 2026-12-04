"""Generate the hard eval set (das-agent-collaboration Phase 8 Req 18.1).

Writes ``fixtures/<task>.txt`` and ``hard.jsonl`` next to this file, deterministically: every task draws from its own
``random.Random(f"{SEED}-{task_id}")``, and every ground-truth value in ``must_include`` and the rubric is computed
from the data written. No task needs the web. Kinds, 6 each: ``long`` (one 60 to 150 KB input, answers far apart),
``fanout`` (10 to 20 independent parts, one check each), ``compute`` (exact numbers over provided data) and ``synth``
(a long input and one cross-cutting deliverable).

    uv run python tests/eval/gen_hard.py
"""

from __future__ import annotations

import heapq
import json
import math
import random
import statistics
import sys
from collections.abc import Callable
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

SEED = 8
HERE = Path(__file__).resolve().parent
LONG_MIN, LONG_MAX = 60_000, 150_000

Task = dict[str, Any]
Files = dict[str, str]

# --------------------------------------------------------------------------- shared text
# No digits in filler, so every planted number is unique.

SUBJ = ["the team", "the service", "our vendor", "the platform", "the region", "each node", "the scheduler",
        "the gateway", "the cache layer", "the billing job", "the review board", "the support desk"]
VERB = ["reviewed", "rolled out", "measured", "adjusted", "documented", "monitored", "rebuilt", "validated",
        "archived", "throttled", "simplified", "discussed"]
OBJ = ["the retry policy", "the nightly batch", "the audit trail", "the load profile", "the rollout plan",
       "the index rebuild", "the alert thresholds", "the storage tier", "the onboarding flow", "the queue depth",
       "the access review", "the release notes"]
TAIL = ["before the freeze.", "after the review.", "without incident.", "as agreed.", "for the next quarter.",
        "with minor delays.", "under the new process.", "ahead of schedule.", "once the owners signed off."]
NAMES = ["Alice", "Bao", "Chidi", "Dana", "Elif", "Farid", "Gita", "Hiro", "Ines", "Jonas", "Kemi", "Lars", "Mira",
         "Nikhil", "Oona", "Priya", "Quinn", "Rosa", "Sven", "Tamar"]
TITLES = ["Scope", "Accounts", "Sessions", "Storage", "Uploads", "Billing", "Notifications", "Search", "Exports",
          "Audit", "Security", "Availability", "Support", "Localization", "Reporting", "Integrations"]


def sentence(rng: random.Random) -> str:
    text = f"{rng.choice(SUBJ)} {rng.choice(VERB)} {rng.choice(OBJ)} {rng.choice(TAIL)}"
    return text[0].upper() + text[1:]


def paragraph(rng: random.Random, n: int = 5) -> str:
    return " ".join(sentence(rng) for _ in range(n))


def money(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def check(cid: str, text: str, weight: float = 1) -> dict[str, Any]:
    return {"id": cid, "check": text, "weight": weight}


def make(tid: str, kind: str, prompt: str, rubric: list[dict[str, Any]], must: list[str] | None = None) -> Task:
    assert 1 <= len(rubric) <= 20, tid
    return {"id": tid, "kind": kind, "prompt": prompt, "capabilities": ["research"], "rubric": rubric,
            "must_include": must or []}


def ref(tid: str) -> str:
    return f"{{file:fixtures/{tid}.txt}}"


def _dialogue(rng: random.Random, people: list[str], lines: int) -> list[str]:
    return [f"{rng.choice(people)}: {sentence(rng)}" for _ in range(lines)]


def _sections(rng: random.Random, n: int, needles: dict[int, str], name: str) -> str:
    parts = []
    for i in range(1, n + 1):
        body = [paragraph(rng) for _ in range(rng.randint(3, 5))]
        if i in needles:
            body.insert(rng.randint(1, len(body) - 1), needles[i])
        parts.append(f"## {name} {i}. {rng.choice(TITLES)}\n\n" + "\n\n".join(body))
    return "\n\n".join(parts)


def _code_file(rng: random.Random, i: int) -> str:
    funcs = []
    for j in range(rng.randint(4, 7)):
        op = rng.choice(["+", "-", "*"])
        funcs.append(f"def {rng.choice(['load', 'merge', 'scale', 'parse', 'emit'])}_{i}_{j}(x, y):\n"
                     f"    \"\"\"{sentence(rng)}\"\"\"\n    return x {op} y {op} {rng.randint(1, 9)}\n")
    return "\n\n".join(funcs)


# --------------------------------------------------------------------------- long


def long_logs(tid: str, rng: random.Random) -> tuple[Task, Files]:
    svcs = ["api", "auth", "search", "cart", "notify"]
    msgs = ["request served", "cache miss", "retrying upstream", "slow query", "session refreshed", "health ok"]
    t = datetime(2026, 11, 3, 0, 0, 0)
    version = f"v{rng.randint(3, 9)}.{rng.randint(10, 40)}.{rng.randint(1, 9)}"
    user, conns, replica = rng.choice(NAMES).lower(), rng.randint(120, 480), f"db-replica-{rng.randint(11, 97)}"
    batch, invoices = f"B{rng.randint(1000, 9999)}", rng.randint(300, 900)
    lines: list[str] = []
    for _ in range(1000):
        t += timedelta(seconds=rng.randint(1, 20))
        lvl = rng.choice(["INFO"] * 8 + ["WARN", "ERROR"])
        lines.append(f"{t:%Y-%m-%dT%H:%M:%SZ} {lvl} svc={rng.choice(svcs)} req={rng.getrandbits(32):08x} "
                     f"latency_ms={rng.randint(3, 900)} msg=\"{rng.choice(msgs)}\"")
    needles = {0.03: ("deployer", f"release {version} started by {user}"),
               0.48: ("config", f"max_connections changed from 50 to {conns}"),
               0.71: ("billing", f"invoice batch {batch} closed with {invoices} invoices"),
               0.95: ("db", f"primary lost; failover to {replica}")}
    stamps = {}
    for frac, (svc, msg) in needles.items():
        at = int(len(lines) * frac)
        stamps[frac] = lines[at].split(" ")[0]
        lines[at] = f"{stamps[frac]} INFO svc={svc} msg=\"{msg}\""
    prompt = ("Below is one day of service logs. Answer: (1) Which release version was started, and by whom? "
              "(2) What was max_connections changed to? (3) How many invoices did the closed invoice batch have, and "
              "what was the batch id? (4) Which replica did the database fail over to, and at what timestamp?\n\n"
              + ref(tid))
    rubric = [check("version", f"Says release {version} was started by {user}", 2),
              check("conns", f"Says max_connections was changed to {conns}", 2),
              check("batch", f"Says batch {batch} closed with {invoices} invoices", 2),
              check("replica", f"Says the database failed over to {replica} at {stamps[0.95]}", 2)]
    return make(tid, "long", prompt, rubric, [version, str(conns), str(invoices), replica]), {tid: "\n".join(lines)}


def long_spec(tid: str, rng: random.Random) -> tuple[Task, Files]:
    timeout, upload, code, keep = rng.randint(17, 59), rng.randint(300, 990), rng.randint(4000, 4999), rng.randint(
        200, 800)
    secs = {4: f"Sessions expire after {timeout} minutes of inactivity.",
            23: f"The maximum upload size is {upload} MB.",
            41: f"Error code E-{code} means that the account quota is exhausted.",
            58: f"Audit logs are retained for {keep} days."}
    text = _sections(rng, 60, secs, "Section")
    prompt = ("Read the product specification below and answer: (1) After how many minutes of inactivity do sessions "
              "expire? (2) What is the maximum upload size, and which section number states it? (3) What does error "
              f"code E-{code} mean? (4) How long are audit logs retained?\n\n" + ref(tid))
    rubric = [check("timeout", f"Says sessions expire after {timeout} minutes", 2),
              check("upload", f"Says the maximum upload size is {upload} MB", 2),
              check("section", "Says the upload limit is in section 23", 1),
              check("code", "Says the error code means the account quota is exhausted", 2),
              check("audit", f"Says audit logs are retained for {keep} days", 2)]
    return make(tid, "long", prompt, rubric, [str(timeout), str(upload), str(keep)]), {tid: text}


def long_code(tid: str, rng: random.Random) -> tuple[Task, Files]:
    retry, rate, timeout = rng.randint(3, 12), rng.choice(["0.0315", "0.0275", "0.0425"]), rng.randint(20, 90)
    names = [f"pkg/{rng.choice(['core', 'io', 'api', 'jobs'])}/mod_{i:03d}.py" for i in range(130)]
    special = {12: f"RETRY_LIMIT = {retry}\n", 49: "from legacy_auth import verify_token\n",
               83: f"def compute_fee(amount):\n    return round(amount * {rate}, 2)\n",
               121: f"TIMEOUT_SECONDS = {timeout}\n"}
    files = [f"### file: {name}\n" + (special[i] + "\n" if i in special else "") + _code_file(rng, i)
             for i, name in enumerate(names)]
    fee = f"{round(200 * float(rate), 2):g}"  # what the planted function returns
    prompt = ("Below is a dump of a code base. Answer: (1) What is RETRY_LIMIT and in which file is it set? (2) Which "
              "file imports legacy_auth? (3) What does compute_fee(200) return? (4) What is TIMEOUT_SECONDS?\n\n"
              + ref(tid))
    rubric = [check("retry", f"Says RETRY_LIMIT is {retry}, set in {names[12]}", 2),
              check("legacy", f"Names {names[49]} as the file that imports legacy_auth", 2),
              check("fee", f"Says compute_fee(200) returns {fee}", 2),
              check("timeout", f"Says TIMEOUT_SECONDS is {timeout}", 2)]
    return make(tid, "long", prompt, rubric, [names[49], fee]), {tid: "\n\n".join(files)}


def long_meetings(tid: str, rng: random.Random) -> tuple[Task, Files]:
    people = rng.sample(NAMES, 6)
    first, final = date(2027, 3, rng.randint(2, 27)), date(2027, 5, rng.randint(2, 27))
    owner, budget = rng.choice(people), rng.randint(31, 79) * 500
    special = {2: f"{people[0]}: Then we agree the launch date is {first.isoformat()}.",
               9: f"{people[1]}: Decided: {owner} owns the database migration from now on.",
               14: f"{people[2]}: The pilot budget is approved at ${budget:,}.",
               15: f"{people[0]}: We are moving the launch date to {final.isoformat()}; it replaces the earlier date."}
    meetings = []
    for m in range(1, 17):
        body = _dialogue(rng, people, 66)
        if m in special:
            body.insert(rng.randint(5, 40), special[m])
        meetings.append(f"# Meeting {m}\n\n" + "\n".join(body))
    prompt = ("Below are the transcripts of 16 project meetings. Answer: (1) What is the current launch date? (2) In "
              "which meeting was it last changed? (3) Who owns the database migration? (4) What pilot budget was "
              "approved?\n\n" + ref(tid))
    rubric = [check("launch", f"Gives {final.isoformat()} as the current launch date, not {first.isoformat()}", 3),
              check("meeting", "Says it was changed in meeting 15", 1),
              check("owner", f"Says {owner} owns the database migration", 2),
              check("budget", f"Says the pilot budget is ${budget:,}", 2)]
    return make(tid, "long", prompt, rubric, [final.isoformat(), owner]), {tid: "\n\n".join(meetings)}


def long_changelog(tid: str, rng: random.Random) -> tuple[Task, Files]:
    versions = [f"{major}.{minor}.{patch}" for major in (1, 2, 3) for minor in range(10) for patch in range(10)]
    cve, p1, p2 = f"CVE-2026-{rng.randint(10000, 99999)}", rng.randint(30, 60), rng.randint(80, 200)
    special = {35: "Added CSV export to reports.", 120: f"Raised the default page size to {p1}.",
               161: "Removed the legacy XML API.", 214: f"Fixed {cve}: token replay in the session service.",
               268: f"Raised the default page size to {p2}."}
    entries = []
    for i, v in enumerate(versions):
        items = [sentence(rng) for _ in range(rng.randint(3, 5))]
        if i in special:
            items.insert(rng.randint(0, len(items)), special[i])
        entries.append(f"## {v}\n" + "\n".join(f"- {s}" for s in items))
    entries.reverse()  # newest first, as changelogs are
    prompt = ("Below is a product changelog, newest first. Answer: (1) In which version was CSV export added? (2) In "
              f"which version was the legacy XML API removed? (3) Which version fixed {cve}? (4) What is the default "
              "page size now?\n\n" + ref(tid))
    rubric = [check("csv", f"Says CSV export was added in {versions[35]}", 2),
              check("xml", f"Says the XML API was removed in {versions[161]}", 2),
              check("cve", f"Says {cve} was fixed in {versions[214]}", 2),
              check("page", f"Gives {p2} as the current default page size, not {p1}", 2)]
    return make(tid, "long", prompt, rubric, [versions[35], versions[161], versions[214]]), {tid: "\n\n".join(entries)}


def long_handbook(tid: str, rng: random.Random) -> tuple[Task, Files]:
    notice, cap, cap2 = rng.randint(30, 90), rng.randint(8, 15) * 100, rng.randint(16, 25) * 100
    stipend = rng.randint(150, 400)
    secs = {6: f"Employees give {notice} days of notice before resigning.",
            12: f"Training costs are reimbursed up to EUR {cap} per year.",
            33: f"On-call engineers receive a stipend of EUR {stipend} per week on call.",
            52: f"Amendment: the training reimbursement cap of policy 12 is raised to EUR {cap2} per year."}
    text = _sections(rng, 55, secs, "Policy")
    prompt = ("Below is the employee handbook. Answer: (1) How many days of notice must an employee give? (2) What "
              "is the current yearly cap on training reimbursement? (3) What is the weekly on-call stipend?\n\n"
              + ref(tid))
    rubric = [check("notice", f"Says {notice} days of notice", 2),
              check("cap", f"Gives EUR {cap2} as the current training cap (amended from EUR {cap})", 3),
              check("stipend", f"Says the on-call stipend is EUR {stipend} per week", 2)]
    return make(tid, "long", prompt, rubric, [str(notice), str(cap2), str(stipend)]), {tid: text}


# --------------------------------------------------------------------------- fanout

BUGS: list[tuple[str, str, str | None]] = [
    ("is_leap", "def is_leap(y):\n    return y % 4 == 0 and y % 100 != 0",
     "misses the 400-year rule (it should also return True when y % 400 == 0)"),
    ("clamp", "def clamp(x, lo, hi):\n    return max(lo, min(x, lo))", "uses min(x, lo) where it needs min(x, hi)"),
    ("mean", "def mean(xs):\n    return sum(xs) / (len(xs) + 1)", "divides by len(xs) + 1 instead of len(xs)"),
    ("count_vowels", "def count_vowels(s):\n    return sum(1 for c in s if c in 'aeiou')",
     "ignores uppercase vowels (it should lower-case s or include 'AEIOU')"),
    ("sum_to", "def sum_to(n):\n    total = 0\n    for i in range(1, n):\n        total += i\n    return total",
     "is off by one: range(1, n) skips n; it should be range(1, n + 1)"),
    ("fib", "def fib(n):\n    a, b = 0, 1\n    for _ in range(n):\n        a, b = b, a + b\n    return b",
     "returns b instead of a, so fib(0) is 1 instead of 0"),
    ("dedupe", "def dedupe(xs):\n    seen = set()\n    out = []\n    for x in xs:\n        if x not in seen:\n"
     "            out.append(x)\n    return out", "never adds x to seen, so nothing is removed"),
    ("percent", "def percent(part, whole):\n    return part / whole * 10", "multiplies by 10 instead of 100"),
    ("append_item", "def append_item(item, items=[]):\n    items.append(item)\n    return items",
     "uses a mutable default list shared between calls (use items=None)"),
    ("last_n", "def last_n(xs, n):\n    return xs[-n:] if n > 0 else []", None),
    ("reverse_words", "def reverse_words(s):\n    return ' '.join(s.split()[::-1])", None),
    ("safe_get", "def safe_get(d, k, default=None):\n    return d[k] if k in d else default", None),
]


def fanout_bugs(tid: str, rng: random.Random) -> tuple[Task, Files]:
    order = rng.sample(BUGS, len(BUGS))
    text = "\n\n".join(f"# {i}\n{code}" for i, (_, code, _) in enumerate(order, 1))
    rubric = [check(f"f{i}", f"#{i} {name}: " + (f"says it has a bug: it {bug}" if bug else "says it has no bug"))
              for i, (name, _, bug) in enumerate(order, 1)]
    prompt = ("Each of the 12 Python functions below may contain one bug. For each, by number, say whether it has a "
              "bug and, if so, what it is and the fix.\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: text}


PLACES = ["Tarvos", "Kelmar", "Odessin", "Brava", "Lunetta", "Sorrel", "Vikka", "Haldon", "Marrow", "Quell",
          "Rennet", "Ostra", "Pellin", "Zarra", "Fenwick"]
DOC_QUESTIONS = ["In which year did the {p} depot open?", "How many staff does the {p} depot employ?",
                 "How many units per day does the {p} depot ship?", "Who manages the {p} depot?"]


def fanout_docs(tid: str, rng: random.Random) -> tuple[Task, Files]:
    docs, rubric, qs = [], [], []
    for i, name in enumerate(PLACES, 1):
        facts = (rng.randint(1990, 2024), rng.randint(12, 480), rng.randint(100, 9000), rng.choice(NAMES))
        docs.append(f"Document {i}. The {name} depot opened in {facts[0]}. It employs {facts[1]} staff and ships "
                    f"{facts[2]} units per day. Its manager is {facts[3]}. {paragraph(rng, 2)}")
        qs.append(f"{i}. " + DOC_QUESTIONS[i % 4].format(p=name))
        rubric.append(check(f"q{i}", f"Answers question {i} with {facts[i % 4]}"))
    rng.shuffle(docs)  # a question's document is not at the same position
    prompt = ("Answer each of the 15 questions below from the documents that follow. Number your answers.\n\n"
              + "\n".join(qs) + "\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: "\n\n".join(docs)}


FUNCS: list[tuple[str, str, str]] = [
    ("slugify", "def slugify(s):\n    return '-'.join(''.join(c if c.isalnum() else ' ' for c in s.lower()).split())",
     "slugify('Hello, World!')"),
    ("clamp", "def clamp(x, lo, hi):\n    return max(lo, min(x, hi))", "clamp(15, 0, 10)"),
    ("chunk", "def chunk(xs, n):\n    return [xs[i:i + n] for i in range(0, len(xs), n)]", "chunk([1, 2, 3, 4, 5], 2)"),
    ("is_palindrome", "def is_palindrome(s):\n    t = [c.lower() for c in s if c.isalnum()]\n    return t == t[::-1]",
     "is_palindrome('A man, a plan, a canal: Panama')"),
    ("roman", "def roman(n):\n    out = ''\n    for v, r in ((1000, 'M'), (900, 'CM'), (500, 'D'), (400, 'CD'), "
     "(100, 'C'), (90, 'XC'), (50, 'L'), (40, 'XL'), (10, 'X'), (9, 'IX'), (5, 'V'), (4, 'IV'), (1, 'I')):\n"
     "        while n >= v:\n            out += r\n            n -= v\n    return out", "roman(1994)"),
    ("flatten", "def flatten(xs):\n    return [y for x in xs for y in (flatten(x) if isinstance(x, list) else [x])]",
     "flatten([1, [2, [3, 4]], 5])"),
    ("word_count", "def word_count(s):\n    out = {}\n    for w in s.lower().split():\n        out[w] = out.get(w, 0)"
     " + 1\n    return out", "word_count('a b A')"),
    ("median", "def median(xs):\n    s = sorted(xs)\n    m = len(s) // 2\n    return s[m] if len(s) % 2 else "
     "(s[m - 1] + s[m]) / 2", "median([4, 1, 3, 2])"),
    ("rle", "def rle(s):\n    out = []\n    for c in s:\n        if out and out[-1][0] == c:\n            out[-1][1] "
     "+= 1\n        else:\n            out.append([c, 1])\n    return ''.join(f'{c}{n}' for c, n in out)",
     "rle('aaabcc')"),
    ("gcd", "def gcd(a, b):\n    while b:\n        a, b = b, a % b\n    return abs(a)", "gcd(84, 36)"),
]


def fanout_tests(tid: str, rng: random.Random) -> tuple[Task, Files]:
    order = rng.sample(FUNCS, len(FUNCS))
    rubric = []
    for name, code, call in order:
        scope: dict[str, Any] = {}
        exec(code, scope)  # our own fixed snippets: the ground truth is what they return
        value = eval(call, scope)
        rubric.append(check(name.replace("_", "-"), f"Has pytest tests for {name}, including a correct "
                                                    f"expectation such as {call} == {value!r} or one as specific"))
    prompt = ("Write pytest unit tests for each of the 10 functions below. Give each function at least two tests, "
              "with the exact expected values, including an edge case.\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: "\n\n".join(code for _, code, _ in order)}


TICKETS = {
    "billing": ["I was charged twice for my {m} invoice.", "The refund for order {n} never arrived.",
                "Why did my plan price go up on the {m} bill?", "Please send a corrected invoice for {m}."],
    "bug": ["The export button crashes the page when I pick {m}.", "Search returns nothing for order {n}.",
            "The app freezes after I upload file {n}.", "Dates show the wrong day since the {m} update."],
    "feature": ["Could you add a dark mode?", "Please let us schedule reports for {m}.",
                "We would like an API to bulk edit order {n} and others.", "Can you support exporting to Excel?"],
    "account": ["I cannot reset my password.", "Please change the owner of workspace {n}.",
                "How do I delete my account?", "My two-factor phone was lost; I am locked out."],
}


def fanout_tickets(tid: str, rng: random.Random) -> tuple[Task, Files]:
    cats = [c for c in TICKETS for _ in range(4)]
    rng.shuffle(cats)
    lines, rubric = [], []
    for i, cat in enumerate(cats, 1):
        text = rng.choice(TICKETS[cat]).format(m=rng.choice(["March", "April", "May"]), n=rng.randint(1000, 9999))
        lines.append(f"Ticket {i}: {text}")
        rubric.append(check(f"t{i}", f"Classifies ticket {i} as {cat}"))
    prompt = ("Classify each of the 16 support tickets below as exactly one of: billing, bug, feature, account. "
              "Answer as 'Ticket N: category'.\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: "\n".join(lines)}


def fanout_invoices(tid: str, rng: random.Random) -> tuple[Task, Files]:
    blocks, rubric = [], []
    for i in range(1, 15):
        items = [(rng.choice(["bolts", "panels", "cable", "hinges", "brackets", "paint"]), rng.randint(1, 40),
                  Decimal(rng.randint(150, 9900)) / 100) for _ in range(rng.randint(2, 5))]
        tax = rng.choice([Decimal("0.05"), Decimal("0.08"), Decimal("0.2")])
        subtotal = sum((q * p for _, q, p in items), Decimal(0))
        total = money(subtotal * (1 + tax))
        blocks.append(f"Invoice {i}\n" + "\n".join(f"  {q} x {name} @ {p:.2f}" for name, q, p in items)
                      + f"\n  tax rate: {tax * 100:g}%")
        rubric.append(check(f"i{i}", f"Gives invoice {i} total {total} (subtotal {money(subtotal)} plus tax)"))
    prompt = ("For each of the 14 invoices below, compute the total including tax, rounded to cents. Answer as "
              "'Invoice N: total'.\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: "\n\n".join(blocks)}


UNITS: list[tuple[str, Callable[[Decimal], Decimal]]] = [
    ("{v} miles in kilometres", lambda v: v * Decimal("1.609344")),
    ("{v} pounds in kilograms", lambda v: v * Decimal("0.45359237")),
    ("{v} inches in centimetres", lambda v: v * Decimal("2.54")),
    ("{v} degrees Fahrenheit in degrees Celsius", lambda v: (v - 32) * 5 / 9),
    ("{v} US gallons in litres", lambda v: v * Decimal("3.785411784")),
    ("{v} nautical miles in kilometres", lambda v: v * Decimal("1.852")),
]


def fanout_units(tid: str, rng: random.Random) -> tuple[Task, Files]:
    lines, rubric = [], []
    for i in range(1, 13):
        label, conv = UNITS[(i - 1) % len(UNITS)]
        v = Decimal(rng.randint(10, 9999)) / 10
        exact = conv(v).quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
        lines.append(f"{i}. {label.format(v=v)}")
        rubric.append(check(f"u{i}", f"Gives {exact} for item {i}"))
    prompt = ("Convert each of the 12 quantities below, rounded to 3 decimal places (1 mile = 1.609344 km, 1 lb = "
              "0.45359237 kg, 1 in = 2.54 cm, 1 US gal = 3.785411784 L, 1 nmi = 1.852 km).\n\n" + ref(tid))
    return make(tid, "fanout", prompt, rubric), {tid: "\n".join(lines)}


# --------------------------------------------------------------------------- compute


def compute_csv(tid: str, rng: random.Random) -> tuple[Task, Files]:
    regions, products = ["North", "South", "East", "West"], ["anvil", "bucket", "crate", "drill", "easel"]
    rows = [(date(2026, 1, 1) + timedelta(days=rng.randint(0, 364)), rng.choice(regions), rng.choice(products),
             rng.randint(1, 80), Decimal(rng.randint(199, 4999)) / 100) for _ in range(400)]
    text = "date,region,product,units,price\n" + "\n".join(f"{d},{r},{p},{u},{c:.2f}" for d, r, p, u, c in rows)
    north = money(sum((u * c for _, r, _, u, c in rows if r == "North"), Decimal(0)))
    over = sum(1 for row in rows if row[3] > 40)
    med = money(statistics.median([c for *_, c in rows]))
    by_product = {p: sum((u * c for _, _, q, u, c in rows if q == p), Decimal(0)) for p in products}
    best = max(by_product, key=lambda p: by_product[p])
    prompt = ("The CSV below has 400 sales rows (revenue = units x price). Compute exactly: (1) total revenue for "
              "region North, (2) the number of rows with units above 40, (3) the median price over all rows, (4) the "
              "product with the highest total revenue, and that revenue.\n\n" + ref(tid))
    rubric = [check("north", f"Gives North revenue {north}", 3), check("over", f"Gives {over} rows above 40", 2),
              check("median", f"Gives the median price {med}", 2),
              check("best", f"Names {best} with revenue {money(by_product[best])}", 3)]
    return make(tid, "compute", prompt, rubric, [str(north), str(med)]), {tid: text}


def compute_dates(tid: str, rng: random.Random) -> tuple[Task, Files]:
    start, add = date(2026, rng.randint(1, 4), rng.randint(1, 28)), rng.randint(90, 400)
    weekday_of = date(2027, rng.randint(1, 12), rng.randint(1, 28))
    a, b = date(2026, 3, 2), date(2026, 6, 30)
    holidays = sorted({a + timedelta(days=rng.randint(0, (b - a).days)) for _ in range(5)})
    business = sum(1 for k in range((b - a).days + 1)
                   if (d := a + timedelta(days=k)).weekday() < 5 and d not in holidays)
    born, until = date(rng.randint(1960, 2000), rng.randint(1, 12), rng.randint(1, 28)), date(2026, 12, 4)
    text = "Holidays: " + ", ".join(h.isoformat() for h in holidays)
    prompt = (f"Answer exactly: (1) What date is {add} days after {start.isoformat()}? (2) What day of the week is "
              f"{weekday_of.isoformat()}? (3) How many business days (Monday to Friday, excluding the holidays listed "
              f"below) are there from {a.isoformat()} to {b.isoformat()}, both included? (4) How many days are there "
              f"from {born.isoformat()} to {until.isoformat()}?\n\n" + ref(tid))
    end, wd, span = start + timedelta(days=add), f"{weekday_of:%A}", (until - born).days
    rubric = [check("add", f"Gives {end.isoformat()}", 2), check("weekday", f"Gives {wd}", 2),
              check("business", f"Gives {business} business days", 3), check("span", f"Gives {span} days", 2)]
    return make(tid, "compute", prompt, rubric, [end.isoformat(), wd, str(business), str(span)]), {tid: text}


def compute_sim(tid: str, rng: random.Random) -> tuple[Task, Files]:
    demand = [rng.randint(30, 120) for _ in range(60)]
    stock, lost, orders, arriving = 500, 0, 0, {}
    for day, want in enumerate(demand, 1):
        stock += arriving.pop(day, 0)
        sold = min(stock, want)
        lost += want - sold
        stock -= sold
        if stock < 150 and not arriving:
            orders += 1
            arriving[day + 2] = 300
    text = "day,demand\n" + "\n".join(f"{d},{w}" for d, w in enumerate(demand, 1))
    prompt = ("Simulate a warehouse for the 60 days of demand below. It starts with 500 units. Each day: first any "
              "order due that day arrives, then demand is served from stock (unmet demand is lost). At the end of a "
              "day, if stock is below 150 and no order is outstanding, an order of 300 units is placed that arrives "
              "at the start of the day two days later. Report: (1) total lost demand, (2) number of orders placed, "
              "(3) stock at the end of day 60.\n\n" + ref(tid))
    rubric = [check("lost", f"Gives total lost demand {lost}", 3), check("orders", f"Gives {orders} orders", 3),
              check("stock", f"Gives end stock {stock}", 3)]
    assert lost > 0, "a run with no lost demand would make the check trivial"
    return make(tid, "compute", prompt, rubric, [str(lost), str(stock)]), {tid: text}


def compute_loan(tid: str, rng: random.Random) -> tuple[Task, Files]:
    principal, months = Decimal(rng.randint(80, 400) * 1000), rng.choice([120, 180, 240])
    rate = Decimal(rng.choice(["4.5", "5.25", "6.0", "6.75"]))
    r = rate / 100 / 12
    payment = money(principal * r / (1 - (1 + r) ** -months))
    balance = principal
    for _ in range(12):
        balance -= payment - money(balance * r)
    total_interest = money(payment * months - principal)
    text = f"Principal: {principal}\nAnnual rate: {rate}%\nTerm: {months} monthly payments"
    prompt = ("For the fixed-rate loan below (monthly rate r = annual rate / 12, monthly payment = P*r/(1-(1+r)^-n) "
              "rounded to cents), compute: (1) the monthly payment, (2) total interest over the term as payment x n "
              "minus principal, (3) the balance after 12 payments, where each month's interest is the balance x r "
              "rounded to cents and the rest of the payment reduces the balance.\n\n" + ref(tid))
    rubric = [check("payment", f"Gives monthly payment {payment}", 3),
              check("interest", f"Gives total interest {total_interest}", 3),
              check("balance", f"Gives balance {money(balance)} after 12 payments", 3)]
    return make(tid, "compute", prompt, rubric, [str(payment), str(total_interest)]), {tid: text}


def compute_latency(tid: str, rng: random.Random) -> tuple[Task, Files]:
    values = [int(rng.lognormvariate(5, 0.6)) + 1 for _ in range(300)]
    s = sorted(values)

    def rank(p: int) -> int:
        return s[math.ceil(p / 100 * len(s)) - 1]

    mean = money(Decimal(sum(values)) / len(values))
    above = sum(1 for v in values if v > 500)
    prompt = ("Below are 300 request latencies in milliseconds, one per line. Using the nearest-rank method (the "
              "value at position ceil(p/100 x N) of the sorted list), give p50, p95 and p99, the mean rounded to two "
              "decimals, and how many values are above 500.\n\n" + ref(tid))
    rubric = [check("p50", f"Gives p50 = {rank(50)}", 2), check("p95", f"Gives p95 = {rank(95)}", 2),
              check("p99", f"Gives p99 = {rank(99)}", 2), check("mean", f"Gives mean {mean}", 2),
              check("above", f"Gives {above} values above 500", 2)]
    return make(tid, "compute", prompt, rubric, [str(mean)]), {tid: "\n".join(str(v) for v in values)}


def _dijkstra(edges: dict[str, dict[str, int]], src: str, dst: str) -> tuple[int, int, list[str]]:
    dist, ways, prev = {src: 0}, {src: 1}, {src: ""}
    heap, done = [(0, src)], set()
    while heap:
        d, u = heapq.heappop(heap)
        if u in done:
            continue
        done.add(u)
        for v, w in edges[u].items():
            nd = d + w
            if nd < dist.get(v, 1 << 30):
                dist[v], ways[v], prev[v] = nd, ways[u], u
                heapq.heappush(heap, (nd, v))
            elif nd == dist[v] and v not in done:
                ways[v] += ways[u]
    path = [dst]
    while path[-1] != src:
        path.append(prev[path[-1]])
    return dist[dst], ways[dst], path[::-1]


def compute_graph(tid: str, rng: random.Random) -> tuple[Task, Files]:
    nodes = [chr(ord("A") + i) for i in range(20)]
    while True:  # draw until the shortest A-T path is unique
        edges: dict[str, dict[str, int]] = {n: {} for n in nodes}
        for i, n in enumerate(nodes[1:], 1):  # a chain to a recent node keeps the graph connected
            m = nodes[rng.randint(max(0, i - 3), i - 1)]
            edges[n][m] = edges[m][n] = rng.randint(1, 20)
        for _ in range(30):
            a, b = rng.sample(nodes, 2)
            edges[a][b] = edges[b][a] = rng.randint(1, 20)
        dist, ways, path = _dijkstra(edges, "A", "T")
        if ways == 1:
            break
    lines = sorted({f"{min(a, b)}-{max(a, b)} {w}" for a in edges for b, w in edges[a].items()})
    prompt = ("The undirected weighted graph below is given as 'U-V weight' edges. Find the shortest path from A to "
              "T: give its total weight and the path.\n\n" + ref(tid))
    rubric = [check("dist", f"Gives total weight {dist}", 4), check("path", f"Gives the path {'-'.join(path)}", 3)]
    return make(tid, "compute", prompt, rubric, [str(dist)]), {tid: "\n".join(lines)}


# --------------------------------------------------------------------------- synth


def synth_incident(tid: str, rng: random.Random) -> tuple[Task, Files]:
    user, pool_from, pool_to = rng.choice(NAMES).lower(), 64, rng.choice([4, 6, 8])
    day = datetime(2026, 11, 20)
    events = [(day.replace(hour=2, minute=55, second=4), "INFO svc=deployer msg=\"orders-api v2.3.0 rolled out\""),
              (day.replace(hour=2, minute=58, second=10), f"INFO svc=config msg=\"orders-db-proxy pool_size changed "
                                                          f"from {pool_from} to {pool_to} by {user}\""),
              (day.replace(hour=3, minute=7, second=30), "ERROR svc=alerts msg=\"orders-api 5xx rate above 20%\""),
              (day.replace(hour=3, minute=26, second=2), f"INFO svc=config msg=\"orders-db-proxy pool_size changed "
                                                         f"from {pool_to} to {pool_from} by oncall\"")]
    lines, t = [], day.replace(hour=1, minute=40)
    broken = (day.replace(hour=3, minute=1), day.replace(hour=3, minute=29))
    while t < day.replace(hour=4, minute=10):
        t += timedelta(seconds=rng.randint(2, 7))
        if broken[0] <= t < broken[1] and rng.random() < 0.6:
            body = f"ERROR svc=orders-api latency_ms={rng.randint(800, 5000)} msg=\"timeout acquiring db connection\""
        else:
            body = (f"INFO svc={rng.choice(['orders-api', 'cart', 'search'])} latency_ms={rng.randint(5, 300)} "
                    f"msg=\"{rng.choice(['request served', 'cache miss', 'health ok'])}\"")
        lines.append((t, body))
    lines = sorted(lines + events)
    chat = ["03:09 Rosa: orders-api is throwing 5xx, looking", "03:12 Hiro: the v2.3.0 release went out at 02:55",
            "03:15 Hiro: rolled orders-api back to v2.2.9, errors continue",
            "03:20 Rosa: db itself looks healthy, cpu low",
            "03:24 Rosa: errors say timeout acquiring db connection - the proxy pool looks tiny",
            f"03:26 Rosa: reverted pool_size to {pool_from}", "03:30 Hiro: 5xx back to zero since 03:29, closing"]
    text = ("# Service logs\n" + "\n".join(f"{ts:%Y-%m-%dT%H:%M:%SZ} {body}" for ts, body in lines)
            + "\n\n# Incident chat\n" + "\n".join(chat))
    prompt = ("Below are the service logs and the incident chat of an outage. Write a post-incident summary with: a "
              "timeline with timestamps, the root cause (and what was not the cause), and three concrete fixes that "
              "would prevent a repeat.\n\n" + ref(tid))
    rubric = [check("trigger", f"Identifies the trigger: orders-db-proxy pool_size cut from {pool_from} to {pool_to} "
                               f"by {user} at 02:58:10", 4),
              check("cause", "Names connection pool exhaustion (timeouts acquiring db connections) as the root cause",
                    3),
              check("herring", "Says the v2.3.0 release was not the cause (rolling it back did not help)", 2),
              check("timeline", "The timeline has the alert at 03:07:30, the revert at 03:26 and recovery about 03:29",
                    2),
              check("fixes", "Gives three fixes aimed at config changes or pool saturation (review or validation of "
                             "config changes, an alert on pool saturation, a staged or canary config rollout, or "
                             "similar)", 3)]
    return make(tid, "synth", prompt, rubric, ["pool_size", "02:58"]), {tid: text}


REQS = [("Passwords are stored with bcrypt or argon2; fast hashes such as SHA-1 or MD5 are forbidden.",
         "Passwords are hashed with SHA-1 before storage.", "password hashing"),
        ("Audit logs are retained for at least 400 days.", "Audit logs are kept for 30 days and then deleted.",
         "audit log retention"),
        ("The service runs in at least two regions with automatic failover.",
         "The service runs in a single region, eu-west.", "multi-region"),
        ("The p99 latency of the search API is at most 300 ms.", "We target a p99 search latency of 800 ms.",
         "search latency")]


def synth_review(tid: str, rng: random.Random) -> tuple[Task, Files]:
    numbers = rng.sample(range(1, 121), len(REQS))
    planted = {n: text for (text, _, _), n in zip(REQS, numbers, strict=True)}
    spec = [f"REQ-{n:03d}: " + (planted.get(n) or paragraph(rng, 10)) for n in range(1, 121)]
    design = [paragraph(rng, 3) for _ in range(10)]
    for _, claim, _ in REQS:
        design.insert(rng.randint(0, len(design)), claim)
    design.insert(rng.randint(0, len(design)), "Search results are cached for five minutes.")
    text = "# Requirements\n\n" + "\n\n".join(spec) + "\n\n# Proposed design\n\n" + "\n\n".join(design)
    prompt = ("Review the proposed design at the end of the document below against the requirements before it. List "
              "every requirement the design violates, with its requirement ID, what the design says, and how to fix "
              "it. Do not list requirements that are met.\n\n" + ref(tid))
    rubric = [check(f"v{i}", f"Flags REQ-{n:03d} ({topic}): the design says '{claim}'", 3)
              for i, ((_, claim, topic), n) in enumerate(zip(REQS, numbers, strict=True), 1)]
    rubric.append(check("precise", "Does not claim violations of other requirements", 2))
    return make(tid, "synth", prompt, rubric, [f"REQ-{n:03d}" for n in numbers]), {tid: text}


ACTIONS = ["migrate the billing database", "write the security runbook", "renew the TLS certificates",
           "draft the pricing page", "set up the staging cluster", "hire a support lead", "clean up the old buckets"]


def synth_actions(tid: str, rng: random.Random) -> tuple[Task, Files]:
    people = rng.sample(NAMES, 7)
    owners = {t: rng.choice(people) for t in ACTIONS}
    dues = {t: date(2027, rng.randint(1, 6), rng.randint(1, 28)) for t in ACTIONS}
    events = {1: [f"{owners[t]} will {t} by {dues[t].isoformat()}." for t in ACTIONS[:4]],
              4: [f"{owners[t]} will {t} by {dues[t].isoformat()}." for t in ACTIONS[4:]]}
    new_owner = rng.choice([p for p in people if p != owners[ACTIONS[0]]])
    new_due = date(2027, 7, rng.randint(1, 28))
    events[7] = [f"Change: {new_owner} takes over '{ACTIONS[0]}' from {owners[ACTIONS[0]]}."]
    events[9] = [f"Change: '{ACTIONS[2]}' moves to {new_due.isoformat()}."]
    events[11] = [f"Change: '{ACTIONS[5]}' is cancelled."]
    owners[ACTIONS[0]], dues[ACTIONS[2]] = new_owner, new_due
    meetings = []
    for m in range(1, 13):
        body = _dialogue(rng, people, 85)
        for line in events.get(m, []):
            body.insert(rng.randint(3, len(body) - 3), f"{rng.choice(people)}: {line}")
        meetings.append(f"# Meeting {m}\n\n" + "\n".join(body))
    prompt = ("Below are the transcripts of 12 meetings. Produce the final list of open action items as a table "
              "(item, owner, due date), applying every later change and leaving out cancelled items.\n\n" + ref(tid))
    rubric = [check(f"a{i}", f"Lists '{t}' with owner {owners[t]} and due {dues[t].isoformat()}", 2)
              for i, t in enumerate(ACTIONS, 1) if t != ACTIONS[5]]
    rubric.append(check("cancelled", f"Leaves out '{ACTIONS[5]}' (cancelled)", 2))
    return make(tid, "synth", prompt, rubric, [new_owner, new_due.isoformat()]), {tid: "\n\n".join(meetings)}


def synth_audit(tid: str, rng: random.Random) -> tuple[Task, Files]:
    names = [f"app/{rng.choice(['views', 'models', 'utils', 'jobs'])}/mod_{i:03d}.py" for i in range(130)]
    vulns = {25: ("def find_user(db, name):\n    return db.execute(f\"SELECT * FROM users WHERE name = '{name}'\")\n",
                 "SQL injection", "a parameterized query"),
             68: (f"API_KEY = \"sk-live-{rng.getrandbits(64):016x}\"\n", "a hardcoded API key",
                  "reading it from the environment or a secret store"),
             109: ("def read_upload(user_path):\n    with open(os.path.join(UPLOAD_DIR, user_path)) as f:\n"
                  "        return f.read()\n", "path traversal",
                  "resolving the path and checking that it stays inside UPLOAD_DIR")}
    decoy = "def find_order(db, oid):\n    return db.execute(\"SELECT * FROM orders WHERE id = ?\", (oid,))\n"
    files = []
    for i, name in enumerate(names):
        extra = vulns[i][0] if i in vulns else (decoy if i == 47 else "")
        files.append(f"### file: {name}\n" + (extra + "\n" if extra else "") + _code_file(rng, i))
    prompt = ("Below is a dump of a code base. Do a security review: list each vulnerability with its file, what it "
              "is and the fix. Do not report safe code.\n\n" + ref(tid))
    rubric = [check(f"v{i}", f"Reports {kind} in {names[n]}, fixed by {fix}", 3)
              for i, (n, (_, kind, fix)) in enumerate(sorted(vulns.items()), 1)]
    rubric.append(check("decoy", f"Does not report the parameterized query in {names[47]} as SQL injection", 2))
    return make(tid, "synth", prompt, rubric, [names[n] for n in vulns]), {tid: "\n\n".join(files)}


THEMES = {
    "slow checkout": ["Checkout took forever to load.", "Paying is so slow, the spinner never ends.",
                      "The checkout page lags badly.", "It took two minutes to complete my payment."],
    "login problems": ["I keep getting logged out.", "Login fails with my correct password.",
                       "The sign-in link in the email does not work.", "Two-factor codes are rejected."],
    "no dark mode": ["Please add a dark mode.", "The white screen hurts at night, need a dark theme.",
                     "Dark mode would be great.", "Why is there still no night theme?"],
}
OTHER = ["Love the new design!", "Great support team.", "Shipping was fast.", "Prices are fair.",
         "The search works well.", "Nice app overall.", "The onboarding was clear.", "Good value."]


def synth_feedback(tid: str, rng: random.Random) -> tuple[Task, Files]:
    counts = {"slow checkout": rng.randint(75, 90), "login problems": rng.randint(52, 66),
              "no dark mode": rng.randint(30, 42)}
    entries = [rng.choice(THEMES[theme]) for theme, n in counts.items() for _ in range(n)]
    entries += [rng.choice(OTHER) for _ in range(560 - len(entries))]
    rng.shuffle(entries)
    text = "\n".join(f"#{i} ({rng.choice(['web', 'ios', 'android'])}): {body} {sentence(rng)} {sentence(rng)}"
                     for i, body in enumerate(entries, 1))
    ranked = sorted(counts, key=lambda k: -counts[k])
    prompt = ("Below are 560 pieces of customer feedback. Report the top three complaint themes, ranked, with how many "
              "entries mention each, and one concrete recommendation per theme.\n\n" + ref(tid))
    rubric = [check("order", f"Ranks the themes {ranked[0]}, then {ranked[1]}, then {ranked[2]}", 4)]
    rubric += [check(f"n{i}", f"Gives a count for {theme} within 15% of {counts[theme]}", 2)
               for i, theme in enumerate(ranked, 1)]
    rubric.append(check("recs", "Gives one concrete recommendation for each of the three themes", 2))
    return make(tid, "synth", prompt, rubric), {tid: text}


def synth_ledger(tid: str, rng: random.Random) -> tuple[Task, Files]:
    depts = ["Sales", "Engineering", "Support", "Marketing"]
    budgets = {d: rng.randint(150, 400) * 1000 for d in depts}
    rows = []
    for i in range(1, 1601):
        cat = rng.choice(["meals", "travel", "software", "supplies"])
        amount = Decimal(rng.randint(500, 7400 if cat == "meals" else 60000)) / 100
        rows.append([f"E{i:04d}", f"2026-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}", rng.choice(depts),
                     rng.choice(NAMES), cat, f"{amount:.2f}", f"AP-{rng.randint(1000, 9999)}" if cat == "travel"
                     else "-"])
    reasons = []
    for k, idx in enumerate(rng.sample(range(len(rows)), 5)):
        row = rows[idx]
        if k < 2:
            row[4], row[5], row[6] = "meals", f"{Decimal(rng.randint(9000, 19000)) / 100:.2f}", "-"
            reasons.append((row[0], "a meal above the 75.00 cap"))
        elif k < 4:
            row[4], row[6] = "travel", "-"
            reasons.append((row[0], "travel without an approval id"))
        else:
            row[4], row[6] = "alcohol", "-"
            reasons.append((row[0], "alcohol, which is never reimbursed"))
    totals = {d: sum((Decimal(r[5]) for r in rows if r[2] == d), Decimal(0)) for d in depts}
    text = ("Policy: meals are capped at 75.00 per entry; travel needs an approval id; alcohol is never reimbursed.\n"
            "Budgets: " + ", ".join(f"{d} {b}" for d, b in budgets.items()) + "\n\n"
            "id,date,department,employee,category,amount,approval\n" + "\n".join(",".join(r) for r in rows))
    prompt = ("Below are an expense policy, department budgets and a ledger. Write a memo that lists every policy "
              "violation (entry id and reason) and, for each department, its total spend and whether it is over "
              "budget.\n\n" + ref(tid))
    rubric = [check(f"v{i}", f"Flags {eid}: {why}", 2) for i, (eid, why) in enumerate(sorted(reasons), 1)]
    rubric += [check(f"d-{d.lower()}", f"Gives {d} total {money(t)}, " + ("over" if t > budgets[d] else "within")
                     + f" its budget of {budgets[d]}", 2) for d, t in totals.items()]
    return make(tid, "synth", prompt, rubric, [eid for eid, _ in reasons]), {tid: text}


# --------------------------------------------------------------------------- main

BUILDERS: list[tuple[str, Callable[[str, random.Random], tuple[Task, Files]]]] = [
    ("long-logs", long_logs), ("long-spec", long_spec), ("long-code", long_code), ("long-meetings", long_meetings),
    ("long-changelog", long_changelog), ("long-handbook", long_handbook),
    ("fanout-bugs", fanout_bugs), ("fanout-docs", fanout_docs), ("fanout-tests", fanout_tests),
    ("fanout-tickets", fanout_tickets), ("fanout-invoices", fanout_invoices), ("fanout-units", fanout_units),
    ("compute-csv", compute_csv), ("compute-dates", compute_dates), ("compute-sim", compute_sim),
    ("compute-loan", compute_loan), ("compute-latency", compute_latency), ("compute-graph", compute_graph),
    ("synth-incident", synth_incident), ("synth-review", synth_review), ("synth-actions", synth_actions),
    ("synth-audit", synth_audit), ("synth-feedback", synth_feedback), ("synth-ledger", synth_ledger),
]


def generate(out: Path = HERE) -> list[Task]:
    """Write ``out/fixtures/*.txt`` and ``out/hard.jsonl``; return the tasks."""
    (out / "fixtures").mkdir(parents=True, exist_ok=True)
    tasks = []
    for tid, build in BUILDERS:
        task, files = build(tid, random.Random(f"{SEED}-{tid}"))
        for name, text in files.items():
            size = len(text.encode())
            assert task["kind"] not in ("long", "synth") or LONG_MIN <= size <= LONG_MAX, (name, size)
            (out / "fixtures" / f"{name}.txt").write_text(text + "\n", encoding="utf-8")
        tasks.append(task)
    (out / "hard.jsonl").write_text("".join(json.dumps(t, ensure_ascii=False) + "\n" for t in tasks), encoding="utf-8")
    return tasks


if __name__ == "__main__":
    written = generate(Path(sys.argv[1]) if len(sys.argv) > 1 else HERE)
    print(f"wrote {len(written)} tasks")  # noqa: T201
