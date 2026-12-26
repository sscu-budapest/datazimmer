"""Explicit pipeline: declared steps, topological execution, hash-based skipping::

    pipeline = Pipeline()

    @pipeline.step(inputs=[HunElection], outputs=[election_table])
    def load():
        election_table.write(parse(HunElection().events(VoteHandler)))

    @pipeline.step(inputs=[election_table], outputs=[summary_table, "reports/"])
    def summarize():
        summary_table.write(aggregate(election_table.collect()))
        write_report(Path("reports/"))

    pipeline.run()               # topo-sorts, skips steps whose code and inputs are unchanged
    pipeline.run(["summarize"])  # that step and its stale upstream

A step is skipped when its fingerprint — its code plus the fingerprints of its
inputs — matches its last successful run and its outputs are still present: a
table holding a file, a path naming a file or a directory holding one. Step
fingerprints propagate downstream, so editing an upstream step re-runs every
dependent. A step is marked unfinished before it starts and its fingerprint is
recorded as soon as it succeeds, in ``HASH_FILE`` under the state dir
(``config.STATE_DIR``), so a failed or interrupted run never leaves a stale
fingerprint behind. What reads a step's outputs without running it first
(``run(upstream=False)``, ``dz publish``) refuses while that step is unfinished,
as its outputs may be partial; ``dz validate`` and ``dz sql`` warn.

A step's code is the source of the module defining it and of every module of
the same top-level package that it imports, transitively (static ``import``
statements, function-level ones included), less the other steps of the
pipeline: editing a helper re-runs each step that can reach it, editing a
step re-runs that step and no other in its module.

An input is one of:

- a ``Table`` or a path (``str``/``Path``) a step outputs, or that lies under
  a directory a step outputs: that step's recorded fingerprint, the one its
  outputs on disk were made with;
- any other ``Table`` or path: a digest of its files;
- a ``Depot`` or a ``DzAswan`` collector (class or instance) of one: the
  depot's saved run ids, as a saved run never changes, so a new run re-runs
  the step;
- another step (its decorated function): a pure ordering dependency, e.g. on a
  step that produces no table::

    @pipeline.step(outputs=[])
    def export(): ...

    @pipeline.step(inputs=[export], outputs=[])
    def upload(): ...
"""

import ast
import hashlib
import inspect
import json
import os
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from importlib.util import find_spec, resolve_name
from pathlib import Path

from ._hashing import digest_path
from .aswan_integration import Depot, DzAswan
from .config import STATE_DIR
from .table import Table

HASH_FILE = "step_hashes.json"
# a step's entry in HASH_FILE while it runs, and after it failed
_UNFINISHED = None

Output = Table | Path


@dataclass(frozen=True)
class Step:
    fn: Callable
    inputs: tuple
    outputs: tuple[Output, ...]

    @property
    def name(self) -> str:
        return self.fn.__name__


class PipelineError(Exception):
    pass


class UnfinishedStepError(PipelineError):
    """A read of outputs whose producing steps started their last run and did not
    finish."""

    def __init__(self, steps: list[str]) -> None:
        super().__init__(
            f"steps {steps} started and did not finish, so their outputs may be"
            " partial: run them first"
        )
        self.steps = steps


class Pipeline:
    def __init__(self) -> None:
        self.steps: list[Step] = []

    def step(self, *, inputs=(), outputs=()):
        inputs = tuple(inputs)

        def decorate(fn):
            if any(s.name == fn.__name__ for s in self.steps):
                raise PipelineError(f"duplicate step name {fn.__name__!r}")
            for inp in inputs:
                _input_key(inp)
            self.steps.append(Step(fn, inputs, tuple(map(_as_output, outputs))))
            return fn

        return decorate

    @property
    def output_tables(self) -> list[Table]:
        return _unique(t for s in self.steps for t in s.outputs if isinstance(t, Table))

    @property
    def tables(self) -> list[Table]:
        """All tables the pipeline touches (step inputs + outputs)."""
        return _unique(
            t
            for s in self.steps
            for t in (*s.outputs, *s.inputs)
            if isinstance(t, Table)
        )

    def run(
        self,
        steps: Iterable[str] = (),
        *,
        force: bool = False,
        downstream: bool = False,
        upstream: bool = True,
        state_dir: Path | str = STATE_DIR,
    ) -> list[str]:
        """Execute steps in dependency order, skipping unchanged ones.

        The targets are the named ``steps`` (every step when none are named)
        and, with ``downstream``, the steps reading their outputs, transitively.
        The targets' upstream, the steps their inputs come from, runs too,
        skipping unchanged, unless ``upstream`` is off: then their inputs are
        taken as they are, and a target re-runs once the fingerprint its
        upstream records changes.
        ``force`` re-runs the targets, never the upstream added for them.

        Returns the names of the steps that actually ran.
        """
        order = self._topo_sort()
        producers = self._producers()
        deps = {s.name: {d.name for d in self._deps(s, producers)} for s in order}
        targets = _targets(set(steps), deps, downstream=downstream, upstream=upstream)
        todo = _reach(targets, deps) if upstream else targets
        code = _Code(self.steps)
        hash_path = Path(state_dir) / HASH_FILE
        stored = _load(hash_path)
        if not upstream:
            read = {d for t in targets for d in deps[t]} - targets
            if unfinished := _unfinished(read, stored):
                raise UnfinishedStepError(unfinished)
        hash_path.parent.mkdir(parents=True, exist_ok=True)

        ran: list[str] = []
        for step in order:
            if step.name not in todo:
                continue
            fp = self._fingerprint(step, producers, stored, code)
            forced = force and step.name in targets
            unchanged = stored.get(step.name) == fp
            if not forced and unchanged and all(map(_present, step.outputs)):
                continue
            stored[step.name] = _UNFINISHED
            _save(hash_path, stored)
            step.fn()
            stored[step.name] = fp
            _save(hash_path, stored)
            ran.append(step.name)
        return ran

    def unfinished(
        self, reads: Iterable, *, state_dir: Path | str = STATE_DIR
    ) -> list[str]:
        """The steps producing what ``reads`` (tables, paths, steps) holds whose
        last run started and did not finish, so their outputs may be partial."""
        sources = self._sources(tuple(reads), self._producers())
        stored = _load(Path(state_dir) / HASH_FILE)
        return _unfinished({s.name for s in sources}, stored)

    def _producers(self) -> dict[Path, Step]:
        producers: dict[Path, Step] = {}
        for step in self.steps:
            for output in step.outputs:
                key = _path(output)
                if key in producers:
                    raise PipelineError(
                        f"{key} produced by both {producers[key].name} and {step.name}"
                    )
                producers[key] = step
        return producers

    def _upstream(self, inp, producers: dict[Path, Step]) -> Step | None:
        """The step an input depends on: its producer or a referenced step."""
        if isinstance(inp, (Table, str, os.PathLike)):
            path = _path(inp)
            return next(
                (producers[p] for p in (path, *path.parents) if p in producers), None
            )
        if _is_step_ref(inp):
            step = next((s for s in self.steps if s.fn is inp), None)
            if step is None:
                raise PipelineError(
                    f"input step {inp.__name__!r} is not in the pipeline"
                )
            return step
        return None

    def _deps(self, step: Step, producers: dict[Path, Step]) -> list[Step]:
        return [d for d in self._sources(step.inputs, producers) if d is not step]

    def _sources(self, inputs: tuple, producers: dict[Path, Step]) -> list[Step]:
        """The steps what ``inputs`` holds comes from."""
        sources = [self._upstream(inp, producers) for inp in inputs]
        sources += (s for inp in inputs for s in _under(inp, producers))
        return [s for s in sources if s is not None]

    def _topo_sort(self) -> list[Step]:
        producers = self._producers()
        order: list[Step] = []
        seen: set[str] = set()
        visiting: set[str] = set()

        def visit(step: Step):
            if step.name in seen:
                return
            if step.name in visiting:
                raise PipelineError(f"cycle in pipeline at step {step.name!r}")
            visiting.add(step.name)
            for dep in self._deps(step, producers):
                visit(dep)
            visiting.discard(step.name)
            seen.add(step.name)
            order.append(step)

        for step in self.steps:
            visit(step)
        return order

    def _fingerprint(
        self,
        step: Step,
        producers: dict[Path, Step],
        stored: dict[str, str],
        code: "_Code",
    ) -> str:
        h = hashlib.blake2b()
        h.update(code.digest(step).encode("utf-8"))
        for inp in sorted(step.inputs, key=_input_key):
            for under in _under(inp, producers):
                if under is not step:
                    h.update((stored.get(under.name) or "").encode("utf-8"))
            upstream = self._upstream(inp, producers)
            if upstream is not None and upstream is not step:
                h.update((stored.get(upstream.name) or "").encode("utf-8"))
            elif (depot := _as_depot(inp)) is not None:
                h.update(_runs_digest(step, depot).encode("utf-8"))
            elif not _is_step_ref(inp):
                h.update(digest_path(_path(inp)).encode("utf-8"))
        return h.hexdigest()


class _Code:
    """Step code digests over module sources, each module read and parsed once."""

    def __init__(self, steps: list[Step]) -> None:
        self._steps = steps
        self._texts: dict[str, str | None] = {}
        self._imports: dict[str, set[str]] = {}

    def digest(self, step: Step) -> str:
        h = hashlib.blake2b()
        modules = self._closure(step.fn.__module__)
        own = _source(step.fn)
        if self._text(step.fn.__module__) is None:
            h.update((own or step.name).encode("utf-8"))
        # steps made from one definition share their source: it stays in each
        others = [
            src
            for other in self._steps
            if other is not step and other.fn.__module__ in modules
            if (src := _source(other.fn)) and src != own
        ]
        for name in sorted(modules):
            if (text := self._text(name)) is None:
                continue
            for src in others:
                text = text.replace(src, "")
            h.update(name.encode("utf-8"))
            h.update(text.encode("utf-8"))
        return h.hexdigest()

    def _closure(self, root: str) -> set[str]:
        """``root`` and the modules of its top-level package it reaches by import."""
        top = (_package(root) or root).partition(".")[0]
        seen: set[str] = set()
        todo = [root]
        while todo:
            if (name := todo.pop()) in seen:
                continue
            seen.add(name)
            todo.extend(self._project_imports(name, top))
        return seen

    def _project_imports(self, name: str, top: str) -> set[str]:
        if name not in self._imports:
            self._imports[name] = _imports(name, self._text(name), top)
        return self._imports[name]

    def _text(self, name: str) -> str | None:
        if name not in self._texts:
            path = _module_path(name)
            self._texts[name] = path.read_text() if path else None
        return self._texts[name]


def _module_path(name: str) -> Path | None:
    """The source file of a module, imported or not; ``None`` without one."""
    module = sys.modules.get(name)
    if module is not None:
        file = getattr(module, "__file__", None)
    else:
        spec = _find_spec(name)
        file = spec.origin if spec is not None and spec.has_location else None
    return Path(file) if file and file.endswith(".py") else None


def _imports(name: str, text: str | None, top: str) -> set[str]:
    """The modules of package ``top`` that the source of module ``name`` imports."""
    if text is None:
        return set()
    package = _package(name)
    found: set[str] = set()
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                base = resolve_name("." * node.level + base, package)
            if not _in_package(base, top):
                continue
            for alias in node.names:
                sub = f"{base}.{alias.name}"
                found.add(sub if _find_spec(sub) is not None else base)
    return {m for m in found if _in_package(m, top)}


def _package(name: str) -> str:
    """The package a module's relative imports resolve against; an imported
    module knows its own, which for ``python -m pkg`` is not in its name."""
    module = sys.modules.get(name)
    if module is not None and module.__package__ is not None:
        return module.__package__
    path = _module_path(name)
    return name if path and path.name == "__init__.py" else name.rpartition(".")[0]


def _find_spec(name: str):
    if name in sys.modules:
        return sys.modules[name].__spec__
    try:
        return find_spec(name)
    except (ImportError, ValueError):
        return None


def _in_package(name: str, top: str) -> bool:
    return name == top or name.startswith(f"{top}.")


def _targets(
    names: set[str], deps: dict[str, set[str]], *, downstream: bool, upstream: bool
) -> set[str]:
    if not names:
        if downstream or not upstream:
            raise PipelineError("downstream and no-upstream runs take step names")
        return set(deps)
    if unknown := names - deps.keys():
        raise PipelineError(f"no steps {sorted(unknown)}; the steps: {list(deps)}")
    if not downstream:
        return names
    dependents: dict[str, set[str]] = {name: set() for name in deps}
    for name, ups in deps.items():
        for up in ups:
            dependents[up].add(name)
    return _reach(names, dependents)


def _reach(start: set[str], edges: dict[str, set[str]]) -> set[str]:
    """``start`` and every name reachable from it along ``edges``."""
    seen: set[str] = set()
    todo = list(start)
    while todo:
        if (name := todo.pop()) not in seen:
            seen.add(name)
            todo.extend(edges[name])
    return seen


def _runs_digest(step: Step, depot: Depot) -> str:
    run_ids = depot.run_ids()
    if not run_ids:
        raise PipelineError(
            f"step {step.name!r}: depot {depot.name!r} has no saved runs"
        )
    return "\n".join(run_ids)


def _unique(tables: Iterable[Table]) -> list[Table]:
    return list({_path(t): t for t in tables}.values())


def _load(hash_path: Path) -> dict[str, str | None]:
    return json.loads(hash_path.read_text()) if hash_path.exists() else {}


def _unfinished(names: Iterable[str], stored: dict[str, str | None]) -> list[str]:
    return sorted(n for n in names if n in stored and stored[n] is _UNFINISHED)


def _save(hash_path: Path, stored: dict) -> None:
    hash_path.write_text(json.dumps(stored, indent=2, sort_keys=True))


def _path(inp: Table | str | os.PathLike) -> Path:
    return Path(inp.path if isinstance(inp, Table) else inp).resolve()


def _under(inp, producers: dict[Path, Step]) -> list[Step]:
    """The producers of what lies under a path input, which reads their outputs."""
    if not isinstance(inp, (str, os.PathLike)):
        return []
    path = _path(inp)
    return [step for output, step in producers.items() if path in output.parents]


def _as_output(output) -> Output:
    if isinstance(output, Table):
        return output
    if isinstance(output, (str, os.PathLike)):
        return Path(output)
    raise PipelineError(f"output {output!r}: not a Table or path")


def _present(output: Output) -> bool:
    if isinstance(output, Table):
        return output.is_populated()
    return output.is_file() or any(p.is_file() for p in output.rglob("*"))


def _as_depot(inp) -> Depot | None:
    if isinstance(inp, Depot):
        return inp
    if isinstance(inp, DzAswan) or (isinstance(inp, type) and issubclass(inp, DzAswan)):
        return Depot(inp.name)
    return None


def _is_step_ref(inp) -> bool:
    """A bare step (its decorated function) used to declare an ordering dep."""
    return callable(inp) and not isinstance(inp, (str, os.PathLike, type))


def _input_key(inp) -> str:
    if isinstance(inp, Table):
        return f"table:{_path(inp)}"
    if (depot := _as_depot(inp)) is not None:
        return f"depot:{depot.name}"
    if _is_step_ref(inp):
        return f"step:{getattr(inp, '__name__', repr(inp))}"
    if isinstance(inp, (str, os.PathLike)):
        return f"path:{inp}"
    raise PipelineError(
        f"input {inp!r}: not a Table, Depot, DzAswan collector, path or step"
    )


def _source(fn) -> str | None:
    try:
        return inspect.getsource(fn)
    except (OSError, TypeError):
        return None
