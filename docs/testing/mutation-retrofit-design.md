# Mutation Retrofit Design Note

Status: proposed for supervisor review, issue [#306](https://github.com/pselamy/polymarket-insider-tracker/issues/306); baseline `fc85f6946649dc2a944f7f44f95cc8b6a8c8627a` (current main when measured). Constitution v2.1.0 rule 11 and [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240) govern. This note changes no tests, tools, or gates and is not itself a review approval.

## Inventory

On this tree there are **87** tracked production Python files: 7 `__init__.py`, 4 other files with no explicit function definitions, and **76** with at least one explicit function (17 enrolled, 59 unenrolled). The four are `constants.py`, `alerter/models.py`, `pipeline_lifecycle.py`, and `storage/models.py`. This syntactic classification is not proof of no executable behavior or permission to exclude a file: class bodies, generated methods, and module-level behavior need their own review and appropriate tests. Likewise initializers are inventoried, not blanket exempted. The issue's older 84/7/1/76 inventory differs by three functionless files; 17/59 remains the same under this explicit-function definition. The 76 count does not establish that each produces mutants under mutmut.

Reproduce from a clean checkout of the baseline (paths below are repository-relative):

```sh
git ls-files 'src/polymarket_insider_tracker/*.py' 'src/polymarket_insider_tracker/**/*.py' | wc -l
python - <<'PY'
import ast, pathlib, tomllib
root = pathlib.Path('src/polymarket_insider_tracker')
files = sorted(root.rglob('*.py'))
init = [p for p in files if p.name == '__init__.py']
no_functions = [p for p in files if p.name != '__init__.py' and not any(
    isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    for n in ast.walk(ast.parse(p.read_text())))]
enrolled = tomllib.loads(pathlib.Path('pyproject.toml').read_text())['tool']['mutmut']['source_paths']
print('files', len(files), 'init', len(init), 'functionless', len(no_functions),
      'enrolled', len(enrolled), 'unenrolled with functions',
      len(files) - len(init) - len(no_functions) - len(enrolled))
print(*no_functions, sep='\n')
PY
```

A fresh isolated run generated **1,252** mutants: **1,250 killed, 2 timeout, 0 survived**, and zero no-tests, skipped, suspicious, interrupted, or segfault outcomes; the existing gate exited 0. Thus `(1250 + 2) / (1252 - 0) = 100%` for these 17 modules in this run. The issue's older 1,451 differs by 199; this measurement is tied to the baseline and tool/test selection, not an explanation of the change. To reproduce in the temporary archive after the installation below:

```sh
.venv/bin/mutmut run --max-children 8
.venv/bin/mutmut export-cicd-stats
cat mutants/mutmut-cicd-stats.json
.venv/bin/mutmut results --all true | .venv/bin/python scripts/mutation_gate.py
```

The configured paths and `scripts/mutation_gate.py` each name the same 17 enrolled modules. The selected tests and `only_mutate` in `pyproject.toml` define the current run, while `also_copy` supplies imports. The staged gate rejects any enrolled module with no results and every result other than killed or timeout. The workflow's export requires a nonzero total. This is existing evidence, not proof the entire test standard is met.

## Score and review

The required denominator is exactly **`(killed + timeout) / (total - reviewed_equivalents) == 100%`**. Count only generated, completed, uniquely identified mutants; a baseline failure, empty set, incomplete run, untested, suspicious, crash, or unreviewed survivor cannot count as killed. A timeout counts as detected under the current mutmut gate. A human-reviewed equivalent must be listed individually with ID, location and a concise proof of equivalence; do not subtract a mere suspected equivalent. No blanket exclusions or disabled mutators. Retain the previous pass set and record before/after scores per slice; never weaken or delete tests to pass. Mutation evidence supplements review of visibly separated AAA, one assertion per case, and Hypothesis properties for invariants.

## Pinned tool capability experiment

Experiments used a temporary `git archive` of the baseline, Python 3.11, `uv sync --locked --all-extras --python 3.11` and `uv pip install --python .venv/bin/python 'mutmut==3.8.0'` inside that temporary copy. Cosmic Ray 8.7.0 came from the lock. Nothing was installed into the repository. Inspect the actual installed versions and interfaces with:

```sh
.venv/bin/mutmut --version
.venv/bin/cosmic-ray --version
.venv/bin/mutmut run --help
.venv/bin/mutmut results --help
.venv/bin/cosmic-ray exec --help
.venv/bin/cr-rate --help
.venv/bin/cr-filter-pragma --help
.venv/bin/python - <<'PY'
import inspect, mutmut, cosmic_ray.tools.survival_rate
print(inspect.getsource(mutmut.config.__globals__['_load_config']))
print(inspect.getsource(cosmic_ray.tools.survival_rate))
PY
```

`mutmut run` exposes only worker count and mutant selection, and `results` exposes `--all`; its config loader has no score floor or reviewed-equivalent IDs. `mutmut run --mutation-score 100` exits 2, no such option. Exported statistics are reporting, not a configured blocking floor. Its no-mutate pragmas suppress generation, not a reviewed individual-equivalent denominator.

Cosmic Ray `cr-rate` offers a native `--fail-over` survival percentage, but the pinned implementation tests `if fail_over`, so zero is false: `--fail-over 0` does **not** enforce zero survivors. It divides killed by completed results and returns zero survival for an empty session; it does not implement the specified reviewed-equivalent denominator or fail closed for empty/incomplete sessions. `cr-filter-pragma` skips mutations on a line rather than identifying a reviewed equivalent. The zero-threshold behavior was tested with this disposable two-mutant, all-surviving session (run from an empty subdirectory of the temporary archive; `../.venv/bin` is the isolated environment):

```sh
printf 'def value():\n    return 1\n' > sample.py
printf '[cosmic-ray]\nmodule-path = "sample.py"\ntimeout = 5.0\ntest-command = "true"\n[cosmic-ray.distributor]\nname = "local"\n' > cosmic.toml
../.venv/bin/cosmic-ray init cosmic.toml session.sqlite
../.venv/bin/cosmic-ray baseline cosmic.toml
../.venv/bin/cosmic-ray exec cosmic.toml session.sqlite
../.venv/bin/cr-report session.sqlite
../.venv/bin/cr-rate --fail-over 0 session.sqlite; echo $?
../.venv/bin/cr-rate --fail-over 1 session.sqlite; echo $?
```

The report showed 2 completed, 2 survived; both commands printed `100.00`, but the zero threshold exited 0 and the one-percent threshold exited 1. Neither pinned tool provides the full native floor plus equivalent handling required for safe replacement; the positive thresholds and suppression facilities are not equivalent to this contract.

## Enrollment path

1. Keep `scripts/mutation_gate.py` untouched and unextended under [PIT-DEC-015](../decisions/README.md#pit-dec-015--move-mutation-floor-into-standard-tool-configuration-and-delete-scriptsmutation_gatepy-if-supported) and [PIT-DEC-003](../decisions/README.md#pit-dec-003--no-bespoke-ratchet-or-checker-scripts-enforce-standards-via-standard-tool-configuration); do not add another checker. Existing 17-module protection remains in force.
2. In [#307](https://github.com/pselamy/polymarket-insider-tracker/issues/307), retrofit `storage/database_url.py` tests, preserve behavior and pass set, measure all mutants and submit the individually proven equivalent for review. Since this gate cannot represent that equivalent without modification, record the 100% non-equivalent result as reviewed evidence; do not claim automated enrollment or weaken the existing gate. Correct stale configuration comments in that follow-up.
3. [#308](https://github.com/pselamy/polymarket-insider-tracker/issues/308) handles `ingestor/trade_rows.py` and queues remaining module slices. Each slice records baseline and resulting outcomes, reviews survivors, preserves existing coverage, and supplies AAA, single-assertion and invariant-based property tests. Review the initializer and functionless inventory individually as well. Without native support, evidence-backed review is the path for additional modules; do not extend the bespoke enrollment list.
4. Reassess pinned tools on an authorized upgrade or new native capability. Only if a standard tool can enforce the exact floor, reviewed equivalents, nonempty and complete runs without weakening current coverage, demonstrate parity and negative controls, configure it at the target, and delete the old gate in that follow-up. Otherwise retain it unchanged. No such migration is performed here.
