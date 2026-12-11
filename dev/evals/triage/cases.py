# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Load and validate triage eval cases (cases/*.toml; format in cases/README.md)."""

from __future__ import annotations

import hashlib
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent
CASES_DIR = HERE / "cases"
# Held-out cases are written blind to what lookout detects (heldout/README.md):
# a separate set, so tuning lookout against the core cases cannot leak into them.
HELDOUT_DIR = HERE / "heldout"
CASE_SETS = {"core": CASES_DIR, "heldout": HELDOUT_DIR}
REPO_ROOT = HERE.parents[2]
SCENARIOS_DIR = REPO_ROOT / "examples" / "scenarios"

REQUIRES = {"destructive", "network", "slow", "kind"}
# "kind": the case depends on the kind cluster itself (node names, the
# custom zone label, stopping a node container). The runner allows it on
# its own when the target is the kind cluster, so only a run on another
# cluster (the GKE one, #921) skips these cases.
OBJECT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9]*/[a-z0-9.*-]+(/[a-z0-9.*-]+)?$")  # * = per-run name part
ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")


class CaseError(ValueError):
    pass


@dataclass(frozen=True)
class Fact:
    id: str
    text: str
    critical: bool


@dataclass(frozen=True)
class Wrong:
    id: str
    text: str


@dataclass(frozen=True)
class Case:
    name: str
    path: Path
    prompt: str
    summary: str
    objects: tuple[str, ...]
    facts: tuple[Fact, ...]
    wrong: tuple[Wrong, ...]
    scenario: str | None = None
    fixture: Path | None = None  # the case's own fixture dir, instead of an examples scenario
    incident: bool = False
    incident_match: tuple[str, ...] = ()
    requires: frozenset[str] = frozenset()
    tags: tuple[str, ...] = ()
    sha256: str = field(default="", compare=False)

    @property
    def critical_ids(self) -> list[str]:
        return [f.id for f in self.facts if f.critical]

    @property
    def has_fixture(self) -> bool:
        return self.scenario is not None or self.fixture is not None

    @property
    def fixture_label(self) -> str:
        if self.fixture is not None:
            return f"fixture {self.fixture.name}"
        return f"scenario {self.scenario}" if self.scenario else "no-fault control"

    def scenario_script(self, step: str) -> Path:
        if self.fixture is not None:
            return self.fixture / step
        assert self.scenario
        return SCENARIOS_DIR / self.scenario / step


def _req(d: dict, key: str, typ, where: str):
    if key not in d:
        raise CaseError(f"{where}: missing required field {key!r}")
    v = d[key]
    if not isinstance(v, typ):
        raise CaseError(f"{where}: {key!r} must be {typ.__name__}")
    return v


def _no_unknown(d: dict, known: set[str], where: str) -> None:
    unknown = set(d) - known
    if unknown:
        raise CaseError(f"{where}: unknown fields {sorted(unknown)}")


def load_case(path: Path) -> Case:
    raw = path.read_bytes()
    try:
        d = tomllib.loads(raw.decode())
    except tomllib.TOMLDecodeError as e:
        raise CaseError(f"{path.name}: {e}") from e
    where = path.name
    _no_unknown(d, {"scenario", "fixture", "prompt", "incident", "incident_match", "requires", "tags", "truth"}, where)

    scenario = d.get("scenario")
    if scenario is not None:
        if not isinstance(scenario, str):
            raise CaseError(f"{where}: 'scenario' must be a string")
        for step in ("inject", "verify", "revert"):
            p = SCENARIOS_DIR / scenario / step
            if not p.is_file():
                raise CaseError(f"{where}: scenario {scenario!r} has no {step} script ({p})")

    fixture = None
    if "fixture" in d:
        rel = d["fixture"]
        if not isinstance(rel, str):
            raise CaseError(f"{where}: 'fixture' must be a string")
        if scenario is not None:
            raise CaseError(f"{where}: set 'scenario' or 'fixture', not both")
        base = path.resolve().parent
        fixture = (base / rel).resolve()
        if not fixture.is_relative_to(base):
            raise CaseError(f"{where}: fixture {rel!r} must be inside {base}")
        for step in ("inject", "verify", "revert"):
            if not (fixture / step).is_file():
                raise CaseError(f"{where}: fixture {rel!r} has no {step} script ({fixture / step})")

    prompt = _req(d, "prompt", str, where).strip()
    if not prompt:
        raise CaseError(f"{where}: empty prompt")

    incident = d.get("incident", False)
    incident_match = tuple(d.get("incident_match", ()))
    if incident and not incident_match:
        raise CaseError(f"{where}: incident = true needs incident_match")
    if incident and scenario is None:
        raise CaseError(f"{where}: incident = true needs a scenario (the sentinel must fire)")
    if incident and fixture is not None:
        raise CaseError(f"{where}: incident = true needs an examples scenario, not a fixture")
    for pat in incident_match:
        try:
            re.compile(pat)
        except re.error as e:
            raise CaseError(f"{where}: bad incident_match regex {pat!r}: {e}") from e

    requires = frozenset(d.get("requires", ()))
    if requires - REQUIRES:
        raise CaseError(f"{where}: unknown requires {sorted(requires - REQUIRES)} (allowed: {sorted(REQUIRES)})")

    truth = _req(d, "truth", dict, where)
    tw = f"{where} [truth]"
    _no_unknown(truth, {"summary", "objects", "facts", "wrong"}, tw)
    summary = _req(truth, "summary", str, tw).strip()
    objects = tuple(_req(truth, "objects", list, tw))
    if not objects:
        raise CaseError(f"{tw}: objects must not be empty")
    for o in objects:
        if not isinstance(o, str) or not OBJECT_RE.match(o):
            raise CaseError(f"{tw}: object {o!r} is not Kind/namespace/name or Kind/name")

    facts = []
    for i, f in enumerate(_req(truth, "facts", list, tw)):
        fw = f"{tw}.facts[{i}]"
        _no_unknown(f, {"id", "text", "critical"}, fw)
        facts.append(Fact(_req(f, "id", str, fw), _req(f, "text", str, fw).strip(), bool(_req(f, "critical", bool, fw))))
    wrong = []
    for i, w in enumerate(truth.get("wrong", [])):
        ww = f"{tw}.wrong[{i}]"
        _no_unknown(w, {"id", "text"}, ww)
        wrong.append(Wrong(_req(w, "id", str, ww), _req(w, "text", str, ww).strip()))
    if not facts:
        raise CaseError(f"{tw}: at least one fact is required")
    if not any(f.critical for f in facts):
        raise CaseError(f"{tw}: at least one fact must be critical")
    ids = [x.id for x in facts] + [x.id for x in wrong]
    for i in ids:
        if not ID_RE.match(i):
            raise CaseError(f"{tw}: id {i!r} must be lowercase-kebab")
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        raise CaseError(f"{tw}: duplicate ids {sorted(dupes)}")

    return Case(
        name=path.stem,
        path=path,
        prompt=prompt,
        summary=summary,
        objects=objects,
        facts=tuple(facts),
        wrong=tuple(wrong),
        scenario=scenario,
        fixture=fixture,
        incident=bool(incident),
        incident_match=incident_match,
        requires=requires,
        tags=tuple(d.get("tags", ())),
        sha256=hashlib.sha256(raw).hexdigest(),
    )


def load_all(cases_dir: Path = CASES_DIR) -> list[Case]:
    return [load_case(p) for p in sorted(cases_dir.glob("*.toml"))]


def load_set(name: str) -> list[Case]:
    if name not in CASE_SETS:
        raise CaseError(f"unknown case set {name!r} (have: {', '.join(CASE_SETS)})")
    return load_all(CASE_SETS[name])


def load_every() -> list[Case]:
    """Every case in every set, for grading and listing, where names must be unique."""
    cases = [c for d in CASE_SETS.values() for c in load_all(d)]
    names = [c.name for c in cases]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise CaseError(f"case names repeat across sets: {', '.join(dupes)}")
    return cases


def select(cases: list[Case], names: list[str] | None, allow: set[str]) -> tuple[list[Case], list[tuple[Case, str]]]:
    """Pick cases by name (all when names is empty). Returns (selected, skipped-with-reason).

    A case whose `requires` are not all in `allow` is skipped unless it was
    named explicitly.
    """
    by_name = {c.name: c for c in cases}
    if names:
        missing = [n for n in names if n not in by_name]
        if missing:
            raise CaseError(f"unknown case(s): {', '.join(missing)} (have: {', '.join(sorted(by_name))})")
        return [by_name[n] for n in names], []
    selected, skipped = [], []
    for c in cases:
        blocked = c.requires - allow
        if blocked:
            skipped.append((c, "requires " + ",".join(sorted(blocked))))
        else:
            selected.append(c)
    return selected, skipped
