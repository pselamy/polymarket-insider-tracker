# Research: Feature 005 — README-Promised CLI (`absl-py` & Open Rows)

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Baseline Repository Revision**: `4380f24` (clarified spec at `3660b1b`)
**Proposed `absl-py` Version**: `absl-py==2.5.1` (PyPI published wheel `absl_py-2.5.1-py3-none-any.whl`; `Requires-Python: >=3.10`; `License-Expression: Apache-2.0`; zero transitive dependencies; ships `absl/py.typed`, `absl/app.pyi`, `absl/logging/__init__.pyi`).

Every `absl-py` finding below was verified directly against the installed `absl-py==2.5.1` wheel source files and by running isolated CPython 3.11 probes via `uv run --isolated --with absl-py==2.5.1`. File paths under `absl/` cite the exact modules and line numbers inside `absl-py 2.5.1`. Reproducible probe commands and their captured outputs are recorded below so any reviewer with `absl-py==2.5.1` can re-run them. Unbuilt Feature 005 application behavior is explicitly marked as a **design target** (to be verified during the implement step), never as already verified.

---

## 1. Proposed `absl-py` Dependency, Exact Pinning & Strict Typing

- **Question**: Which `absl-py` version and specifier should be declared, and is it compatible with this repository's Python 3.11–3.13 matrix, license, and strict type gates (`mypy --strict` and `pyright 1.1.411` strict with `enableTypeIgnoreComments = false`)?
- **Checked**:
  - `absl_py-2.5.1.dist-info/METADATA` (PyPI wheel for `absl-py 2.5.1`)
  - `absl/py.typed`, `absl/app.pyi`, `absl/logging/__init__.pyi`, `absl/flags/_flagvalues.py:111,450,525,756-759,1415-1505`, `absl/flags/_defines.py:457-799`, `absl/flags/_flag.py:186-230`
  - Live metadata and strict type-checker probes on CPython 3.11.
- **Reproducible Probe 1A (Package metadata & typing files)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import importlib.metadata as md, pathlib, absl
  dist = md.distribution('absl-py')
  for k in ('Name', 'Version', 'Requires-Python', 'License-Expression'):
      print(f'{k}: {dist.metadata[k]}')
  print('Requires-Dist:', dist.requires)
  print('Classifiers (Python):', [c for c in dist.metadata.get_all('Classifier', []) if 'Python :: 3' in c])
  root = pathlib.Path(absl.__file__).parent
  print('Typing files:', sorted(str(p.relative_to(root)) for p in root.rglob('*.pyi')) + [str(p.relative_to(root)) for p in root.rglob('py.typed')])
  "
  ```
  Captured output:
  ```text
  Name: absl-py
  Version: 2.5.1
  Requires-Python: >=3.10
  License-Expression: Apache-2.0
  Requires-Dist: None
  Classifiers (Python): ['Programming Language :: Python :: 3', 'Programming Language :: Python :: 3.10', 'Programming Language :: Python :: 3.11', 'Programming Language :: Python :: 3.12', 'Programming Language :: Python :: 3.13', 'Programming Language :: Python :: 3.14']
  Typing files: ['app.pyi', 'logging/__init__.pyi', 'py.typed']
  ```
- **Reproducible Probe 1B (`mypy --strict` and `pyright 1.1.411` on direct `FlagValues()` vs isolated `deepcopy` + `_EagerBoolParser` + `_Base10IntParser`)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import subprocess, tempfile
  from pathlib import Path

  bad = 'from absl import flags\nfv = flags.FlagValues()\n'
  good = '''from __future__ import annotations
  import copy
  from absl import flags

  class _EarlyHelp(Exception): pass
  class _EarlyVersion(Exception): pass

  class _EagerBoolParser(flags.BooleanParser):
      def __init__(self, signal_cls: type[Exception]) -> None:
          super().__init__()
          self._signal_cls = signal_cls
      def parse(self, argument: str | int) -> bool:
          value = super().parse(argument)
          if value:
              raise self._signal_cls()
          return value

  class _Base10IntParser(flags.ArgumentParser[int]):
      def parse(self, argument: int | str) -> int:
          if isinstance(argument, int) and not isinstance(argument, bool):
              return argument
          if isinstance(argument, str):
              return int(argument)
          raise ValueError(\"not a base-10 integer\")
      def flag_type(self) -> str:
          return \"int\"

  def build() -> tuple[flags.FlagValues, flags.FlagHolder[bool], flags.FlagHolder[str | None], flags.FlagHolder[bool | None], flags.FlagHolder[int | None]]:
      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      flags.DEFINE_flag(
          flags.Flag(_EagerBoolParser(_EarlyHelp), flags.ArgumentSerializer(), \"help\", False, \"\", short_name=\"h\", boolean=True),
          flag_values=fv,
      )
      flags.DEFINE_flag(
          flags.Flag(_EagerBoolParser(_EarlyVersion), flags.ArgumentSerializer(), \"version\", False, \"\", boolean=True),
          flag_values=fv,
      )
      cc = flags.DEFINE_boolean(\"config-check\", False, \"\", flag_values=fv)
      ll = flags.DEFINE_enum(\"log-level\", None, [\"DEBUG\", \"INFO\", \"WARNING\", \"ERROR\", \"CRITICAL\"], \"\", flag_values=fv)
      dr = flags.DEFINE_boolean(\"dry-run\", None, \"\", flag_values=fv)
      hp = flags.DEFINE(_Base10IntParser(), \"health-port\", None, \"\", flag_values=fv)
      return fv, cc, ll, dr, hp
  '''
  with tempfile.TemporaryDirectory() as d:
      for label, src in [('DIRECT', bad), ('ISOLATED', good)]:
          p = Path(d) / f'{label}.py'
          p.write_text(src)
          for tool in (['mypy', '--strict', '--python-version', '3.11', str(p)], ['pyright', str(p)]):
              r = subprocess.run(tool, capture_output=True, text=True)
              print(label, tool[0], f'rc={r.returncode}', r.stdout.strip().splitlines()[-1])
  "
  ```
  Captured output:
  ```text
  DIRECT mypy rc=1 Found 1 error in 1 file (checked 1 source file)
  DIRECT pyright rc=0 0 errors, 0 warnings, 0 informations
  ISOLATED mypy rc=0 Success: no issues found in 1 source file
  ISOLATED pyright rc=0 0 errors, 0 warnings, 0 informations
  ```
  *(Full `DIRECT mypy` diagnostic: `error: Call to untyped function "FlagValues" in typed context [no-untyped-call]`, caused by `def __init__(self):` missing `-> None` at `absl/flags/_flagvalues.py:111`. Subclassing `flags.BooleanFlag` directly also triggers Pyright `reportUnknownMemberType` because `BooleanFlag.__init__` accepts untyped `**args`; passing `_EagerBoolParser(flags.BooleanParser)` into `flags.Flag(..., boolean=True)` avoids that completely.)*
- **Result & Pinning Decision**:
  - Pin **`"absl-py==2.5.1"`** in `pyproject.toml` `[project].dependencies` **and** lock `absl-py==2.5.1` in `uv.lock`. Because this design verifies and relies on exact `absl-py 2.5.1` internal parsing mechanics (`_flagvalues.py` special-directive routes, `_parse_args` ordering, and `FlagValues.__deepcopy__`), pinning `==2.5.1` prevents a downstream resolver from silently pulling an unverified `2.x` minor version that could introduce new built-in directives or alter exception semantics. Upgrading `absl-py` later is a deliberate, reviewed PR that re-runs these probes and `tests/test_cli_properties.py`.
  - **Risk / Unverified item**: Only CPython 3.11 was executed locally for `absl-py==2.5.1` probes; CPython 3.12 and 3.13 compatibility is attested by `absl-py 2.5.1`'s `METADATA` classifiers and must be confirmed by `scripts/verify.py --profile compatibility` across 3.11, 3.12, and 3.13 in CI during the implement step.

---

## 2. Hyphenated Flag Names and How They Are Read

- **Question**: Can an `absl.flags` flag name contain a hyphen (such as `config-check`, `log-level`, `dry-run`, `health-port`), does an underscore alias work automatically, and how is a hyphenated flag's value read?
- **Checked**:
  - `absl/flags/_flagvalues.py:462-476` (`FlagValues.__setitem__`)
  - `absl/flags/_flagvalues.py:525-546` (`__getitem__`, `__getattr__`)
  - `absl/flags/_flagvalues.py:851` (`flag_dict.get(name)`)
  - `absl/flags/_flagvalues.py:1090-1105` (`get_flag_value`)
  - `absl/flags/_flagvalues.py:1415-1518` (`FlagHolder`)
- **Reproducible Probe 2**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy
  from absl import flags
  fv = copy.deepcopy(flags.FLAGS)
  fv.remove_flag_values(list(fv))
  h = flags.DEFINE_boolean('config-check', False, 'check', flag_values=fv)
  fv(['prog', '--config-check'])
  print('hyphen_ok:', h.value, fv['config-check'].value, getattr(fv, 'config-check'))
  fv2 = copy.deepcopy(flags.FLAGS)
  fv2.remove_flag_values(list(fv2))
  flags.DEFINE_boolean('config-check', False, 'check', flag_values=fv2)
  try:
      fv2(['prog', '--config_check'])
  except flags.Error as e:
      print('underscore_err:', type(e).__name__, repr(str(e)))
  "
  ```
  Captured output:
  ```text
  hyphen_ok: True True True
  underscore_err: UnrecognizedFlagError "Unknown command line flag 'config_check'. Did you mean: config-check ?"
  ```
- **Result**:
  - `FlagValues.__setitem__` (`_flagvalues.py:470-476`) rejects only non-strings, empty names, names containing `' '`, and collisions with `dir(FlagValues)`. Hyphens are accepted verbatim.
  - `FlagValues._parse_args` looks up `flag_dict.get(name)` verbatim (`_flagvalues.py:851`): `--config_check` is rejected with `UnrecognizedFlagError`.
  - Reading via typed `FlagHolder[T].value` (`_flagvalues.py:1488-1504`) works with hyphens and avoids Pyright's `reportUnknownMemberType` on unparameterized `fv[name].value` (`_flagvalues.py:525`).
- **Decision**: Define all CLI flags with their exact hyphenated names (`config-check`, `log-level`, `dry-run`, `health-port`, `version`, `help` with `short_name="h"`) and read them strictly through typed `FlagHolder[T].value`.

---

## 3. Flag Value Parsing, Edge Cases & Custom Base-10 Integer Parser

- **Question**: How do `--flag value`, `--flag=value`, boolean `--flag`/`--noflag`, separated boolean values (`--dry-run false`), `-h` variants, bare `--`, missing value followed by another flag, integer flags (`-1`, `0x...`, `0o...`, `8_080`), enum flags, repeated flags, and multiple simultaneous errors behave in `absl-py 2.5.1`?
- **Checked**:
  - `absl/flags/_flagvalues.py:733-745,803-913` (`FlagValues.__call__`, `_parse_args`)
  - `absl/flags/_flag.py:103,186-216,348-395` (`Flag`, `BooleanFlag`, `EnumFlag`)
  - `absl/flags/_argument_parser.py:242-360` (`IntegerParser`, `BooleanParser`, `EnumParser`)
- **Reproducible Probe 3A (Stock `absl.flags` parsing matrix)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy
  from absl import flags

  def make_fv():
      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      h_help = flags.DEFINE_boolean('help', False, 'help', short_name='h', flag_values=fv)
      h_ver = flags.DEFINE_boolean('version', False, 'ver', flag_values=fv)
      h_cc = flags.DEFINE_boolean('config-check', False, 'cc', flag_values=fv)
      h_ll = flags.DEFINE_enum('log-level', None, ['DEBUG','INFO','WARNING','ERROR','CRITICAL'], 'll', flag_values=fv)
      h_dr = flags.DEFINE_boolean('dry-run', None, 'dr', flag_values=fv)
      h_hp = flags.DEFINE_integer('health-port', None, 'hp', flag_values=fv)
      return fv, (h_help, h_ver, h_cc, h_ll, h_dr, h_hp)

  cases = [
      ['--dry-run', 'false'],
      ['--dry-run', 'true'],
      ['--help', 'false'],
      ['-h'], ['-h=true'], ['-h=false'], ['-h=invalid'], ['-noh'], ['--noh'], ['--h'], ['-hh'],
      ['--'], ['--config-check', '--'], ['--config-check', '--', 'extra'],
      ['--log-level', '--dry-run'], ['--health-port', '--config-check'],
      ['--health-port', '-1'], ['--health-port=-1'],
      ['--health-port', '0x1f90'], ['--health-port', '0o17620'], ['--health-port', '0b1010'],
      ['--health-port', '+8080'], ['--health-port', '8_080'], ['--health-port', ' 8080 '],
      ['-'], ['---dry-run'],
      ['--unknown1', '--unknown2'],
      ['--log-level', 'INVALID', '--unknown'],
      ['--unknown', '--log-level', 'INVALID'],
      ['--unknown', 'posarg'], ['posarg', '--unknown'],
      ['--nohelp=true'], ['--nodry-run=false'],
  ]
  for argv in cases:
      fv, holders = make_fv()
      try:
          rem = fv(['prog', *argv])
          vals = {n: h.value for n, h in zip(['help','ver','cc','ll','dr','hp'], holders)}
          print(f'{argv!r:42} -> OK rem={rem[1:]!r} vals={vals}')
      except Exception as e:
          print(f'{argv!r:42} -> {type(e).__name__}: {e!r}')
  "
  ```
  Captured output (abridged only on identical default dict keys; exact return types and exceptions verbatim):
  ```text
  ['--dry-run', 'false']                     -> OK rem=['false'] vals={'help': False, 'ver': False, 'cc': False, 'll': None, 'dr': True, 'hp': None}
  ['--dry-run', 'true']                      -> OK rem=['true'] vals={'help': False, 'ver': False, 'cc': False, 'll': None, 'dr': True, 'hp': None}
  ['--help', 'false']                        -> OK rem=['false'] vals={'help': True, 'ver': False, 'cc': False, 'll': None, 'dr': None, 'hp': None}
  ['-h']                                     -> OK rem=[] vals={'help': True, ...}
  ['-h=true']                                -> OK rem=[] vals={'help': True, ...}
  ['-h=false']                               -> OK rem=[] vals={'help': False, ...}
  ['-h=invalid']                             -> IllegalFlagValueError: IllegalFlagValueError("flag --help=invalid: ('Non-boolean argument to boolean flag', 'invalid')")
  ['-noh']                                   -> OK rem=[] vals={'help': False, ...}
  ['--noh']                                  -> OK rem=[] vals={'help': False, ...}
  ['--h']                                    -> OK rem=[] vals={'help': True, ...}
  ['-hh']                                    -> UnrecognizedFlagError: UnrecognizedFlagError("Unknown command line flag 'hh'")
  ['--']                                     -> OK rem=[] vals={...all defaults...}
  ['--config-check', '--']                   -> OK rem=[] vals={..., 'cc': True, ...}
  ['--config-check', '--', 'extra']          -> OK rem=['extra'] vals={..., 'cc': True, ...}
  ['--log-level', '--dry-run']               -> IllegalFlagValueError: IllegalFlagValueError('flag --log-level=--dry-run: value should be one of <DEBUG|INFO|WARNING|ERROR|CRITICAL>')
  ['--health-port', '--config-check']        -> IllegalFlagValueError: IllegalFlagValueError("flag --health-port=--config-check: invalid literal for int() with base 10: '--config-check'")
  ['--health-port', '-1']                    -> OK rem=[] vals={..., 'hp': -1}
  ['--health-port=-1']                       -> OK rem=[] vals={..., 'hp': -1}
  ['--health-port', '0x1f90']                -> OK rem=[] vals={..., 'hp': 8080}
  ['--health-port', '0o17620']               -> OK rem=[] vals={..., 'hp': 8080}
  ['--health-port', '0b1010']                -> IllegalFlagValueError: IllegalFlagValueError("flag --health-port=0b1010: invalid literal for int() with base 10: '0b1010'")
  ['--health-port', '+8080']                 -> OK rem=[] vals={..., 'hp': 8080}
  ['--health-port', '8_080']                 -> OK rem=[] vals={..., 'hp': 8080}
  ['--health-port', ' 8080 ']                -> OK rem=[] vals={..., 'hp': 8080}
  ['-']                                      -> OK rem=['-'] vals={...all defaults...}
  ['---dry-run']                             -> UnrecognizedFlagError: UnrecognizedFlagError("Unknown command line flag '-dry-run'. Did you mean: dry-run ?")
  ['--unknown1', '--unknown2']               -> UnrecognizedFlagError: UnrecognizedFlagError("Unknown command line flag 'unknown1'")
  ['--log-level', 'INVALID', '--unknown']    -> IllegalFlagValueError: IllegalFlagValueError('flag --log-level=INVALID: value should be one of <DEBUG|INFO|WARNING|ERROR|CRITICAL>')
  ['--unknown', '--log-level', 'INVALID']    -> IllegalFlagValueError: IllegalFlagValueError('flag --log-level=INVALID: value should be one of <DEBUG|INFO|WARNING|ERROR|CRITICAL>')
  ['--unknown', 'posarg']                    -> UnrecognizedFlagError: UnrecognizedFlagError("Unknown command line flag 'unknown'")
  ['posarg', '--unknown']                    -> UnrecognizedFlagError: UnrecognizedFlagError("Unknown command line flag 'unknown'")
  ['--nohelp=true']                          -> ValueError: ValueError('--nohelp=true does not take an argument')
  ['--nodry-run=false']                      -> ValueError: ValueError('--nodry-run=false does not take an argument')
  ```
- **Key Findings from Probe 3A**:
  1. **Boolean flags never consume a separate space-separated value** (`_flagvalues.py:853-854`): `--dry-run false` sets `dry-run=True` and leaves `'false'` as an unparsed positional argument (rejected by our CLI with exit `2`).
  2. **`--no<bool>=<value>` raises raw `ValueError`** (`_flagvalues.py:861-862`), NOT `flags.Error`. `parse_cli_flags` MUST catch `(flags.Error, ValueError)`.
  3. **Stock `absl.flags` accepts undesired forms** unless explicitly rejected: single-dash long names (`-dry-run`, `-log-level`, `_flagvalues.py:826-829`), `-h=true`/`-h=false`/`-noh`/`--noh`/`--h`, bare `--` (whereas `argparse` at `4380f24` exits `2` on bare `--`), and `IntegerParser`'s hex `0x...` / octal `0o...` prefixes (`_argument_parser.py:275-287`). By contrast, `argparse` at `4380f24` registers `--health-port` with `type=int` (`src/polymarket_insider_tracker/__main__.py:97-102`, specifically `type=int` at line `99`), so Python `int(text)` base-10 rules apply — accepting `8080`, `+8080`, `-1`, `8_080`, `' 8080 '`, and `08080`, and rejecting `0x1f90`, `0o17620`, `0b1010`, `''`, and `8080.0`.
  4. **Missing value followed by another flag**: `_parse_args` (`_flagvalues.py:806-810,855-856`) unconditionally consumes the next token as the flag's value (`--log-level --dry-run` fails enum validation; `--health-port --config-check` fails int validation; `--health-port -1` parses `-1`, which `validate_config` rejects as out of `1–65535`).
  5. **Exact Python `int()` preservation & range check compatibility (`CLI-06.AC-1`)**: Registering `--health-port` with `_Base10IntParser` calling Python `int(argument)` directly (with no absl lower/upper bounds and no stricter regex) preserves every form accepted by `argparse` `type=int` (`__main__.py:99`), rejects `0x1f90`, `0o17620`, `0b1010`, `""`, `8080.0`, and non-integer tokens as value-free parser errors (Class 6, exit `2`), and routes valid base-10 integers outside `1..65535` (e.g. `0`, `-1`, `70000`, `99999`) to `validate_config(health_port=...)` (`__main__.py:265-268,280-286`), preserving `tests/stories/test_cli_lifecycle.py:243-251` (`CLI-06.AC-1`: `"Port must be between 1 and 65535, got 70000"`) and `tests/test_main.py:337-349` (`"health_port"` on `99999`), explicitly kept unchanged per owner decision `#5` (2026-12-14).
  6. **Multiple simultaneous errors inside `_parse_args`**: Known-flag parse errors (first left-to-right) raise immediately during the loop, before unknown flags (`_flagvalues.py:737-741`, first left-to-right), which precede post-parse positional rejection.
- **Reproducible Probe 3B (`_Base10IntParser` using `int(argument)` & `_EagerBoolParser` behavior)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy
  from absl import flags

  class _EarlyHelp(Exception): pass
  class _EarlyVersion(Exception): pass

  class _EagerBoolParser(flags.BooleanParser):
      def __init__(self, sig):
          super().__init__()
          self._sig = sig
      def parse(self, argument):
          val = super().parse(argument)
          if val:
              raise self._sig()
          return val

  class _Base10IntParser(flags.ArgumentParser[int]):
      def parse(self, argument):
          if isinstance(argument, int) and not isinstance(argument, bool):
              return argument
          if isinstance(argument, str):
              return int(argument)
          raise ValueError('not a base-10 integer')
      def flag_type(self):
          return 'int'

  def run(argv):
      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      flags.DEFINE_flag(flags.Flag(_EagerBoolParser(_EarlyHelp), flags.ArgumentSerializer(), 'help', False, '', short_name='h', boolean=True), flag_values=fv)
      flags.DEFINE_flag(flags.Flag(_EagerBoolParser(_EarlyVersion), flags.ArgumentSerializer(), 'version', False, '', boolean=True), flag_values=fv)
      flags.DEFINE_enum('log-level', None, ['DEBUG','INFO','WARNING','ERROR','CRITICAL'], '', flag_values=fv)
      h_hp = flags.DEFINE(_Base10IntParser(), 'health-port', None, '', flag_values=fv)
      try:
          rem = fv(['prog', *argv])
          return ('OK', rem[1:], h_hp.value)
      except _EarlyHelp:
          return ('HELP',)
      except _EarlyVersion:
          return ('VERSION',)
      except Exception as e:
          return (type(e).__name__,)

  for argv in [
      ['--version', '--help'], ['--help', '--version'],
      ['--help', '--unknown'], ['--unknown', '--help'],
      ['--log-level', 'INVALID', '--help'], ['--help', '--log-level', 'INVALID'],
      ['--help=false', '--unknown'], ['--nohelp', '--unknown'],
      ['--health-port', '8080'], ['--health-port', '+8080'], ['--health-port', '-1'],
      ['--health-port', '8_080'], ['--health-port', ' 8080 '], ['--health-port', '08080'],
      ['--health-port', '0x1f90'], ['--health-port', '0o17620'], ['--health-port', '0b1010'],
      ['--health-port', ''], ['--health-port', '8080.0'],
  ]:
      print(f'{argv!r:38} -> {run(argv)}')
  "
  ```
  Captured output:
  ```text
  ['--version', '--help']                -> ('VERSION',)
  ['--help', '--version']                -> ('HELP',)
  ['--help', '--unknown']                -> ('HELP',)
  ['--unknown', '--help']                -> ('HELP',)
  ['--log-level', 'INVALID', '--help']   -> ('IllegalFlagValueError',)
  ['--help', '--log-level', 'INVALID']   -> ('HELP',)
  ['--help=false', '--unknown']          -> ('UnrecognizedFlagError',)
  ['--nohelp', '--unknown']              -> ('UnrecognizedFlagError',)
  ['--health-port', '8080']              -> ('OK', [], 8080)
  ['--health-port', '+8080']             -> ('OK', [], 8080)
  ['--health-port', '-1']                -> ('OK', [], -1)
  ['--health-port', '8_080']             -> ('OK', [], 8080)
  ['--health-port', ' 8080 ']            -> ('OK', [], 8080)
  ['--health-port', '08080']             -> ('OK', [], 8080)
  ['--health-port', '0x1f90']            -> ('IllegalFlagValueError',)
  ['--health-port', '0o17620']           -> ('IllegalFlagValueError',)
  ['--health-port', '0b1010']            -> ('IllegalFlagValueError',)
  ['--health-port', '']                  -> ('IllegalFlagValueError',)
  ['--health-port', '8080.0']            -> ('IllegalFlagValueError',)
  ```
- **Reproducible Probe 3C (Exact 1-to-1 parity between Python `int(text)`, baseline `argparse` `type=int` at `src/polymarket_insider_tracker/__main__.py:99`, and `_Base10IntParser`)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy, io, contextlib
  from absl import flags
  from polymarket_insider_tracker.__main__ import create_parser

  class _Base10IntParser(flags.ArgumentParser[int]):
      def parse(self, argument: int | str) -> int:
          if isinstance(argument, int) and not isinstance(argument, bool):
              return argument
          if isinstance(argument, str):
              return int(argument)
          raise ValueError('not a base-10 integer')
      def flag_type(self) -> str:
          return 'int'

  samples = ['8080', '+8080', '-1', '8_080', ' 8080 ', '0x1f90', '0o17620', '0b1010', '08080', '', '8080.0']
  for s in samples:
      try:
          py_res = f'OK({int(s)})'
      except ValueError:
          py_res = 'ERR(ValueError)'

      p = create_parser()
      out, err = io.StringIO(), io.StringIO()
      with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
          try:
              ap_res = f'OK({p.parse_args([\"--health-port\", s]).health_port})'
          except SystemExit as e:
              ap_res = f'ERR(exit={e.code})'

      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      hp = flags.DEFINE(_Base10IntParser(), 'health-port', None, '', flag_values=fv)
      try:
          fv(['prog', '--health-port', s])
          ab_res = f'OK({hp.value})'
      except flags.Error as e:
          ab_res = f'ERR({type(e).__name__})'

      print(f'{s!r:10} | int(): {py_res:16} | argparse: {ap_res:14} | _Base10IntParser: {ab_res}')
  "
  ```
  Captured output:
  ```text
  '8080'     | int(): OK(8080)         | argparse: OK(8080)       | _Base10IntParser: OK(8080)
  '+8080'    | int(): OK(8080)         | argparse: OK(8080)       | _Base10IntParser: OK(8080)
  '-1'       | int(): OK(-1)           | argparse: OK(-1)         | _Base10IntParser: OK(-1)
  '8_080'    | int(): OK(8080)         | argparse: OK(8080)       | _Base10IntParser: OK(8080)
  ' 8080 '   | int(): OK(8080)         | argparse: OK(8080)       | _Base10IntParser: OK(8080)
  '0x1f90'   | int(): ERR(ValueError)  | argparse: ERR(exit=2)    | _Base10IntParser: ERR(IllegalFlagValueError)
  '0o17620'  | int(): ERR(ValueError)  | argparse: ERR(exit=2)    | _Base10IntParser: ERR(IllegalFlagValueError)
  '0b1010'   | int(): ERR(ValueError)  | argparse: ERR(exit=2)    | _Base10IntParser: ERR(IllegalFlagValueError)
  '08080'    | int(): OK(8080)         | argparse: OK(8080)       | _Base10IntParser: OK(8080)
  ''         | int(): ERR(ValueError)  | argparse: ERR(exit=2)    | _Base10IntParser: ERR(IllegalFlagValueError)
  '8080.0'   | int(): ERR(ValueError)  | argparse: ERR(exit=2)    | _Base10IntParser: ERR(IllegalFlagValueError)
  ```
  *(Also verified identical outcomes for `--health-port=<val>` syntax on all 11 inputs.)*

---

## 4. Closing Every Route to `--flagfile` and `--undefok` (Plus Unknown Flags & Positionals)

- **Question**: What are **all** code paths inside `absl-py 2.5.1` that handle `--flagfile` or `--undefok`, and does rejecting `--flagfile`, `-flagfile`, `--undefok`, `-undefok` (with or without `=value`) before `FlagValues.__call__` close 100% of them?
- **Checked**: Full scan of every `.py` module under `absl/flags/` in `absl-py 2.5.1` (`__init__.py`, `_argument_parser.py`, `_defines.py`, `_exceptions.py`, `_flag.py`, `_flagvalues.py`, `_helpers.py`, `_validators.py`, `argparse_flags.py`).
- **Reproducible Probe 4A (Exhaustive scan of `absl/flags/*.py` for `flagfile`/`undefok`/`retired`)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import pathlib, absl.flags
  root = pathlib.Path(absl.flags.__file__).parent
  for p in sorted(root.glob('*.py')):
      for idx, line in enumerate(p.read_text().splitlines(), 1):
          low = line.lower()
          if any(k in low for k in ('flagfile', 'undefok')):
              print(f'{p.name}:{idx}: {line.strip()}')
  "
  ```
  Verified routes inside `FlagValues.__call__`:
  1. **`flagfile` route**: `FlagValues.__call__` calls `self.read_flags_from_files(argv[1:], force_gnu=False)` (`_flagvalues.py:730,1216-1303`), which calls `self._is_flag_file_directive(current_arg)` (`_flagvalues.py:1107-1120`). `_is_flag_file_directive` matches **only** the four exact patterns:
     - `flag_string == '--flagfile'` (`:1112`)
     - `flag_string.startswith('--flagfile=')` (`:1110`)
     - `flag_string == '-flagfile'` (`:1116`)
     - `flag_string.startswith('-flagfile=')` (`:1114`)
     Nested `--flagfile` directives inside a file (`_get_flag_file_lines`, `:1158-1208`) are reachable **only** after `read_flags_from_files` matches one of those four patterns on `argv`.
     - **Critical subtlety discovered at `_flagvalues.py:1286-1299`**: `read_flags_from_files` skips a space-separated value token ONLY when `not rest_of_args[0].startswith('-')`. Therefore, in stock `absl.flags`, passing `['--log-level', '--flagfile=/path']` STILL triggers `read_flags_from_files` and opens `/path`!
  2. **`undefok` route**: `FlagValues._parse_args` (`_flagvalues.py:826-849`) strips `--` if `arg.startswith('--')` else strips `-`, splits once on `=`, and tests `if name == 'undefok':` (`:845`). Thus `undefok` is triggered **only** by the four exact patterns:
     - `token == '--undefok'`
     - `token.startswith('--undefok=')`
     - `token == '-undefok'`
     - `token.startswith('-undefok=')`
  3. **Other references in `absl/flags/`**: `_helpers.SPECIAL_FLAGS` (`__init__.py:207-223`, `_defines.py:321-372`, `_flagvalues.py:972-1050`) is used only for help rendering and `adopt_module_key_flags`, never for parsing. `argparse_flags.py` is never imported or used. `_set_is_retired_flag_func` (`_flagvalues.py:155,761,866`) defaults to `None` and is never set.
- **Reproducible Probe 4B (Confirming `--log-level --flagfile=<file>` opens the file in stock `absl.flags`)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy, tempfile
  from pathlib import Path
  from absl import flags
  with tempfile.TemporaryDirectory() as d:
      ff = Path(d) / 'injected.flags'
      ff.write_text('--dry-run\n')
      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      flags.DEFINE_enum('log-level', None, ['DEBUG','INFO','WARNING','ERROR','CRITICAL'], '', flag_values=fv)
      flags.DEFINE_boolean('dry-run', None, '', flag_values=fv)
      print(fv.read_flags_from_files(['--log-level', f'--flagfile={ff}'], force_gnu=False))
  "
  ```
  Captured output:
  ```text
  ['--log-level', '--dry-run']
  ```
- **Conclusion**: In Stage 1 (before `FlagValues.__call__` ever runs), splitting unconditionally at the first standalone `--` (so no post-`--` token ever enters `FlagValues.__call__`) and replacing **every** pre-`--` token `tok` matching:
  - `tok in {"--flagfile", "-flagfile"} or tok.startswith(("--flagfile=", "-flagfile="))`
  - `tok in {"--undefok", "-undefok"} or tok.startswith(("--undefok=", "-undefok="))`
  with an internal sentinel — an unparseable value sentinel (`--__banned_value_sentinel__`) when immediately following exact `--log-level` or exact `--health-port`, and an unmatchable unknown-flag sentinel (`--__banned_flagfile_sentinel__` / `--__banned_undefok_sentinel__`, while recording `first_banned_directive`) in standalone pre-`--` flag position — mathematically closes **100% of routes** to `--flagfile` and `--undefok` in `absl-py 2.5.1` (including nested flagfiles, `--log-level --flagfile=...`, and post-`--` tokens) with **zero files ever opened or read under any invocation**, while preserving `argparse`'s eager `--help`/`-h` and `--version` exit-`0` behavior when paired with `--flagfile`/`--undefok` (`PIT-DEC-007` `#2`, verified in Probe 6C & 6D below).
- **Error stream & exit code comparison (`absl.app` vs isolated `absl.flags`)**:
  - Stock `absl.app.parse_flags_with_usage` (`absl/app.py:241-263`) catches `flags.Error`, prints `FATAL Flags parsing error: ...` to `stderr`, and exits **`1`** (not `2`).
  - `FlagValues.__call__` returns `[program_name, *positional_args]` without rejecting positional arguments (`_flagvalues.py:745`).
  - Our `cli_flags.py` preserves eager `--help`/`-h`/`--version` (exit `0`, zero files opened) and rejects non-eager banned directives, forbidden syntax, `flags.Error`, `ValueError`, bare `--`, and non-empty `remaining[1:]` with **value-free** diagnostics on `stderr` (empty `stdout`) and exit code **`2`** (`EXIT_CONFIG_ERROR`).

---

## 5. `--help`, `--helpshort`, `--helpfull`, Abseil's Own Flags & Console-Script Help Bug

- **Question**: What do `--help`, `--helpshort`, and `--helpfull` print in `absl-py 2.5.1`, which exit code do they use, how many flags do `absl.app` and `absl.logging` register, and how does `[project.scripts]` behave under `absl.app.run`?
- **Checked**:
  - `absl/app.py:48-89,160-239,269-280,324-355,490-539`
  - `absl/logging/__init__.py:297-366`
  - `absl/flags/__init__.py:207-224`
  - `absl/flags/_flagvalues.py:287-330,946-1089`
  - `absl/flags/_helpers.py:161-165`
- **Reproducible Probe 5 (Flag counts, exit code `1`, and console-script empty-help bug)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import subprocess, sys, tempfile
  from pathlib import Path

  r1 = subprocess.run([sys.executable, '-c', 'from absl import flags; print(len(list(flags.FLAGS)), list(flags.FLAGS))'], capture_output=True, text=True)
  print('ONLY absl.flags:', r1.stdout.strip())
  r2 = subprocess.run([sys.executable, '-c', 'from absl import app, flags, logging; from absl.flags import _helpers; print(len(list(flags.FLAGS)), sorted(flags.FLAGS), sorted(_helpers.SPECIAL_FLAGS))'], capture_output=True, text=True)
  print('ON IMPORT app+logging:', r2.stdout.strip())
  with tempfile.TemporaryDirectory() as d:
      (Path(d) / 'pkg_mod.py').write_text(
          'from absl import app, flags\n'
          'flags.DEFINE_boolean(\"dry-run\", False, \"dry run\")\n'
          'def entry(): app.run(lambda argv: None)\n'
      )
      (Path(d) / 'shim.py').write_text('import sys; from pkg_mod import entry; sys.exit(entry())\n')
      r3 = subprocess.run([sys.executable, str(Path(d) / 'shim.py'), '--help'], cwd=d, capture_output=True, text=True)
      print('SHIM --help rc:', r3.returncode, 'has_dry_run:', '--dry-run' in r3.stdout, 'stdout:', repr(r3.stdout))
      r4 = subprocess.run([sys.executable, str(Path(d) / 'shim.py'), '--unknown'], cwd=d, capture_output=True, text=True)
      print('SHIM --unknown rc:', r4.returncode, 'stderr_first:', repr(r4.stderr.splitlines()[0]))
  "
  ```
  Captured output:
  ```text
  ONLY absl.flags: 0 []
  ON IMPORT app+logging: 15 ['alsologtostderr', 'log_dir', 'logger_levels', 'logtostderr', 'only_check_args', 'pdb', 'pdb_post_mortem', 'profile_file', 'run_with_pdb', 'run_with_profiling', 'showprefixforinfo', 'stderrthreshold', 'use_cprofile_for_profiling', 'v', 'verbosity'] ['flagfile', 'undefok']
  SHIM --help rc: 1 has_dry_run: False stdout: '\n       USAGE: <tmpdir>/shim.py [flags]\n\nTry --helpfull to get a list of all flags.\n'
  SHIM --unknown rc: 1 stderr_first: "FATAL Flags parsing error: Unknown command line flag 'unknown'"
  ```
- **Result**:
  - Importing `absl.flags` alone registers **0** flags on global `flags.FLAGS`.
  - Importing `absl.app` + `absl.logging` registers **15** flag names immediately (`14` long flags + `-v` short name), and `app._register_and_parse_flags_with_usage` (`absl/app.py:269-280`) lazily adds 5 more (`--help`/`-?`, `--helpshort`, `--helpfull`, `--helpxml`, `--only_check_flags`) = **19** unique long flags (plus short names `-v`, `-?`, plus 2 `SPECIAL_FLAGS` `--flagfile`/`--undefok` = 21 total).
  - Under stock `app.run`: `--help` and `--helpfull` exit **`1`** (`absl/app.py:181,200`), `-h` is not defined (`HelpFlag.SHORT_NAME = '?'`, `:164`), `--unknown` exits **`1`** (`:263`), `FlagValues.get_help()` depends on terminal width (`_helpers.py:161-164`), and when invoked through a setuptools `[project.scripts]` shim (`shim.py` importing `pkg_mod.py`), `FLAGS.main_module_help()` returns `""` so `--help` prints **zero** application flags.
- **Decision (Design Target)**: Do **not** use `absl.app.run`. Use `absl.flags` directly on an isolated `FlagValues` instance registering only the 6 supported flags (`-h`/`--help`, `--version`, `--config-check`, `--log-level`, `--dry-run`, `--health-port`). Render the fixed-width literal `--help` text (`contracts/cli.md` §3.1) to `sys.stdout` and exit `0`. *Design target (to be verified during the implement step by `tests/test_cli_contract_drift.py`): byte-for-byte identical output regardless of terminal width or console-script vs `python -m` invocation.*

---

## 6. Providing `--version` & Eager Help/Version Ordering Without Abbreviations

- **Question**: How can `--version` be provided in `absl-py 2.5.1`, how does baseline `argparse` at `4380f24` order `--help`, `--version`, abbreviations, bare `--`, and invalid arguments, and what does `absl-py 2.5.1` do on every combination once `#1` removes prefix abbreviations while `#2` preserves eager help/version?
- **Checked**:
  - Searched all modules under `absl/` in `absl-py 2.5.1`: no built-in `--version` flag exists.
  - `absl/flags/_flagvalues.py:733-741,803-913` (`FlagValues.__call__`, `_parse_args`).
  - Live probes against baseline `create_parser()` (`src/polymarket_insider_tracker/__main__.py:53-104`) and against the chosen Stage 1–4 `absl-py==2.5.1` pipeline.
- **Reproducible Probe 6A (Baseline `argparse` behavior at `4380f24`)**:
  ```bash
  uv run python -c "
  import io, contextlib
  from polymarket_insider_tracker.__main__ import create_parser
  cases = [
      ['--version', '--help'], ['--help', '--version'],
      ['--help', '--unknown'], ['--unknown', '--help'],
      ['--version', '--unknown'], ['--unknown', '--version'],
      ['--help', 'extra'], ['extra', '--help'],
      ['--log-level', 'INVALID', '--help'], ['--help', '--log-level', 'INVALID'],
      ['--log-level', '--help'], ['--health-port', '--version'],
      ['--dry'], ['--conf'], ['--h'], ['--he'], ['--hel'],
      ['--'], ['--config-check', '--'], ['--help', '--'], ['--', '--help'],
      ['-dry-run', '--help'], ['--help', '-dry-run'], ['--he', '--help'], ['--help', '--he'],
  ]
  for argv in cases:
      p = create_parser()
      out, err = io.StringIO(), io.StringIO()
      with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
          try:
              ns = p.parse_args(argv)
              res = f'OK {vars(ns)}'
          except SystemExit as e:
              o = (out.getvalue().splitlines() or [''])[0][:40]
              r = (err.getvalue().splitlines() or [''])[-1][:55]
              res = f'EXIT({e.code}) out={o!r} err={r!r}'
      print(f'{argv!r:38} -> {res}')
  "
  ```
  Captured output:
  ```text
  ['--version', '--help']                -> EXIT(0) out='polymarket-insider-tracker 0.1.0' err=''
  ['--help', '--version']                -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--help', '--unknown']                -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--unknown', '--help']                -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--version', '--unknown']             -> EXIT(0) out='polymarket-insider-tracker 0.1.0' err=''
  ['--unknown', '--version']             -> EXIT(0) out='polymarket-insider-tracker 0.1.0' err=''
  ['--help', 'extra']                    -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['extra', '--help']                    -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--log-level', 'INVALID', '--help']   -> EXIT(2) out='' err='polymarket-insider-tracker: error: argument --log-level'
  ['--help', '--log-level', 'INVALID']   -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--log-level', '--help']              -> EXIT(2) out='' err='polymarket-insider-tracker: error: argument --log-level'
  ['--health-port', '--version']         -> EXIT(2) out='' err='polymarket-insider-tracker: error: argument --health-po'
  ['--dry']                              -> OK {'config_check': False, 'log_level': None, 'dry_run': True, 'health_port': None}
  ['--conf']                             -> OK {'config_check': True, 'log_level': None, 'dry_run': False, 'health_port': None}
  ['--h']                                -> EXIT(2) out='' err='polymarket-insider-tracker: error: ambiguous option: --'
  ['--he']                               -> EXIT(2) out='' err='polymarket-insider-tracker: error: ambiguous option: --'
  ['--hel']                              -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--']                                 -> EXIT(2) out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['--config-check', '--']               -> EXIT(2) out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['--help', '--']                       -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--', '--help']                       -> EXIT(2) out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['-dry-run', '--help']                 -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--help', '-dry-run']                 -> EXIT(0) out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--he', '--help']                     -> EXIT(2) out='' err='polymarket-insider-tracker: error: ambiguous option: --'
  ['--help', '--he']                     -> EXIT(2) out='' err='polymarket-insider-tracker: error: ambiguous option: --'
  ```
- **Reproducible Probe 6B (Baseline `argparse` behavior at `4380f24` for `--` directly after a value-taking flag)**:
  ```bash
  uv run python -c "
  import io, contextlib
  from polymarket_insider_tracker.__main__ import create_parser
  cases = [
      ['--log-level', '--'],
      ['--health-port', '--'],
      ['--log-level', '--', '--help'],
      ['--log-level', '--', 'INFO'],
      ['--log-level=--'],
      ['--health-port=--'],
  ]
  for argv in cases:
      p = create_parser()
      out, err = io.StringIO(), io.StringIO()
      with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
          try:
              ns = p.parse_args(argv)
              res = f'OK {vars(ns)}'
          except SystemExit as e:
              err_last = (err.getvalue().splitlines() or [''])[-1]
              res = f'EXIT({e.code}) out={out.getvalue()!r} err_last={err_last!r}'
      print(f'{argv!r:35} -> {res}')
  "
  ```
  Captured output:
  ```text
  ['--log-level', '--']               -> EXIT(2) out='' err_last='polymarket-insider-tracker: error: argument --log-level: expected one argument'
  ['--health-port', '--']             -> EXIT(2) out='' err_last='polymarket-insider-tracker: error: argument --health-port: expected one argument'
  ['--log-level', '--', '--help']     -> EXIT(2) out='' err_last='polymarket-insider-tracker: error: argument --log-level: expected one argument'
  ['--log-level', '--', 'INFO']       -> EXIT(2) out='' err_last='polymarket-insider-tracker: error: argument --log-level: expected one argument'
  ['--log-level=--']                  -> EXIT(2) out='' err_last="polymarket-insider-tracker: error: argument --log-level: invalid choice: '--' (choose from 'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL')"
  ['--health-port=--']                -> EXIT(2) out='' err_last="polymarket-insider-tracker: error: argument --health-port: invalid int value: '--'"
  ```
  *(In `argparse` at `4380f24`, a standalone `--` immediately after `--log-level` or `--health-port` is treated as the option terminator rather than a flag value, leaving a missing-value error [`expected one argument`, exit `2`, `stderr`, empty `stdout`] for all four space-separated invocations — including `--log-level -- --help` [does not fire eager `--help`] and `--log-level -- INFO` [does not bind `INFO`]. Only inline `--log-level=--` / `--health-port=--` binds `'--'` as the value and fails choice/int validation. Additionally verified that `['--help', '--log-level', '--']` exits `0` printing help on `stdout`.)*
- **Reproducible Probe 6C (Observed baseline `argparse` behavior via `python -m polymarket_insider_tracker` for `--help`/`-h`/`--version` paired with `--flagfile`/`--undefok`)**:
  ```bash
  uv run python -c "
  import subprocess, sys

  cases = [
      ['--help', '--flagfile=x'],
      ['--flagfile=x', '--help'],
      ['-h', '--flagfile=x'],
      ['--flagfile=x', '-h'],
      ['--help', '--flagfile', 'x'],
      ['--flagfile', 'x', '--help'],
      ['--flagfile', '--help'],
      ['--version', '--flagfile=x'],
      ['--flagfile=x', '--version'],
      ['--version', '--flagfile', 'x'],
      ['--flagfile', 'x', '--version'],
      ['--flagfile', '--version'],
      ['--help', '--undefok=foo'],
      ['--undefok=foo', '--help'],
      ['--version', '--undefok=foo'],
      ['--undefok=foo', '--version'],
      ['--help', '--', '--flagfile=x'],
      ['--version', '--', '--flagfile=x'],
      ['--help', '--log-level', '--flagfile=x'],
      ['--version', '--health-port', '--flagfile=x'],
      ['--flagfile=x', '--version', '--help'],
      ['--flagfile=x', '--help', '--version'],
      ['--flagfile=x', '--', '--help'],
      ['--', '--flagfile=x', '--help'],
      ['--flagfile=x', '--log-level', 'INVALID', '--help'],
      ['--log-level', 'INVALID', '--flagfile=x', '--help'],
      ['--log-level', '--flagfile=x', '--help'],
      ['--health-port', '--flagfile=x', '--help'],
      ['--flagfile=x'],
      ['--undefok=foo'],
  ]
  for argv in cases:
      p = subprocess.run([sys.executable, '-m', 'polymarket_insider_tracker', *argv], capture_output=True, text=True)
      o = (p.stdout.splitlines() or [''])[0][:40]
      e = (p.stderr.splitlines() or [''])[-1][:55]
      print(f'{argv!r:52} -> rc={p.returncode} out={o!r} err={e!r}')
  "
  ```
  Captured output:
  ```text
  ['--help', '--flagfile=x']                           -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--flagfile=x', '--help']                           -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['-h', '--flagfile=x']                               -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--flagfile=x', '-h']                               -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--help', '--flagfile', 'x']                        -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--flagfile', 'x', '--help']                        -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--flagfile', '--help']                             -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--version', '--flagfile=x']                        -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--flagfile=x', '--version']                        -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--version', '--flagfile', 'x']                     -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--flagfile', 'x', '--version']                     -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--flagfile', '--version']                          -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--help', '--undefok=foo']                          -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--undefok=foo', '--help']                          -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--version', '--undefok=foo']                       -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--undefok=foo', '--version']                       -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--help', '--', '--flagfile=x']                     -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--version', '--', '--flagfile=x']                  -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--help', '--log-level', '--flagfile=x']            -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--version', '--health-port', '--flagfile=x']       -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--flagfile=x', '--version', '--help']              -> rc=0 out='polymarket-insider-tracker 0.1.0' err=''
  ['--flagfile=x', '--help', '--version']              -> rc=0 out='usage: polymarket-insider-tracker [-h] [' err=''
  ['--flagfile=x', '--', '--help']                     -> rc=2 out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['--', '--flagfile=x', '--help']                     -> rc=2 out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['--flagfile=x', '--log-level', 'INVALID', '--help'] -> rc=2 out='' err='polymarket-insider-tracker: error: argument --log-level'
  ['--log-level', 'INVALID', '--flagfile=x', '--help'] -> rc=2 out='' err='polymarket-insider-tracker: error: argument --log-level'
  ['--log-level', '--flagfile=x', '--help']            -> rc=2 out='' err='polymarket-insider-tracker: error: argument --log-level'
  ['--health-port', '--flagfile=x', '--help']          -> rc=2 out='' err='polymarket-insider-tracker: error: argument --health-po'
  ['--flagfile=x']                                     -> rc=2 out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ['--undefok=foo']                                    -> rc=2 out='' err='polymarket-insider-tracker: error: unrecognized argumen'
  ```
  *(Also verified identical exit-`0` help/version outcomes for `-flagfile=x` and `-undefok=foo` paired with `--help`/`--version`, and exit `2` for `--log-level=--flagfile=x --help` and `--health-port=--flagfile=x --help`. Under `argparse`, `--flagfile` and `--undefok` are unknown flags deferred past eager `--help`/`-h` and `--version`, so every pre-`--` eager combination prints help/version and exits `0` without opening any file.)*
- **Reproducible Probe 6D (Chosen `absl-py==2.5.1` Stage 1–3 neutralized-sentinel behavior with `#1` abbreviations removed, `#2` eager help/version preserved including alongside `--flagfile`/`--undefok`, Stage 1 splitting at `--` before value-token skipping, and a `builtins.open` spy verifying `opens=0` against a real temporary flagfile)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 --python 3.11 python -c "
  import builtins, copy, tempfile
  from pathlib import Path
  from absl import flags

  class _EarlyHelp(Exception): pass
  class _EarlyVersion(Exception): pass

  class _EagerBoolParser(flags.BooleanParser):
      def __init__(self, sig):
          super().__init__()
          self._sig = sig
      def parse(self, argument):
          val = super().parse(argument)
          if val:
              raise self._sig()
          return val

  class _Base10IntParser(flags.ArgumentParser[int]):
      def parse(self, argument):
          if isinstance(argument, int) and not isinstance(argument, bool):
              return argument
          if isinstance(argument, str):
              return int(argument)
          raise ValueError('not a base-10 integer')
      def flag_type(self):
          return 'int'

  def _banned_kind(tok):
      if tok in {'--flagfile', '-flagfile'} or tok.startswith(('--flagfile=', '-flagfile=')):
          return 'flagfile'
      if tok in {'--undefok', '-undefok'} or tok.startswith(('--undefok=', '-undefok=')):
          return 'undefok'
      return None

  def parse_chosen(argv):
      normalized, saw_dd, skip_next, first_banned = [], False, False, None
      for tok in argv:
          if tok == '--':
              saw_dd = True; break
          banned = _banned_kind(tok)
          if skip_next:
              normalized.append('--__banned_value_sentinel__' if banned else tok)
              skip_next = False; continue
          if banned:
              if first_banned is None:
                  first_banned = banned
              normalized.append(f'--__banned_{banned}_sentinel__'); continue
          if tok in {'--log-level', '--health-port'}:
              normalized.append(tok); skip_next = True; continue
          if tok == '-h':
              normalized.append(tok); continue
          if tok in {'--h', '--noh'} or tok.startswith(('--h=', '--noh=')) or (tok.startswith('-') and not tok.startswith('--') and tok != '-'):
              normalized.append('--__invalid_flag_sentinel__'); continue
          normalized.append(tok)
      fv = copy.deepcopy(flags.FLAGS)
      fv.remove_flag_values(list(fv))
      flags.DEFINE_flag(flags.Flag(_EagerBoolParser(_EarlyHelp), flags.ArgumentSerializer(), 'help', False, '', short_name='h', boolean=True), flag_values=fv)
      flags.DEFINE_flag(flags.Flag(_EagerBoolParser(_EarlyVersion), flags.ArgumentSerializer(), 'version', False, '', boolean=True), flag_values=fv)
      flags.DEFINE_boolean('config-check', False, '', flag_values=fv)
      flags.DEFINE_enum('log-level', None, ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'], '', flag_values=fv)
      flags.DEFINE_boolean('dry-run', None, '', flag_values=fv)
      flags.DEFINE(_Base10IntParser(), 'health-port', None, '', flag_values=fv)
      orig_open, opened = builtins.open, []
      def spy_open(*a, **kw):
          opened.append(a[0])
          return orig_open(*a, **kw)
      builtins.open = spy_open
      try:
          try:
              rem = fv(['prog', *normalized])
          except _EarlyHelp:
              return ('HELP(0)', len(opened))
          except _EarlyVersion:
              return ('VERSION(0)', len(opened))
          except flags.UnrecognizedFlagError:
              if first_banned == 'flagfile':
                  return ('CLASS1_FLAGFILE(2)', len(opened))
              if first_banned == 'undefok':
                  return ('CLASS2_UNDEFOK(2)', len(opened))
              return ('CLASS3_UNKNOWN(2)', len(opened))
          except flags.IllegalFlagValueError as e:
              msg = str(e)
              if msg.startswith('flag --log-level'):
                  return ('CLASS5_LOG_LEVEL(2)', len(opened))
              if msg.startswith('flag --health-port'):
                  return ('CLASS6_HEALTH_PORT(2)', len(opened))
              return ('CLASS7_BOOL(2)', len(opened))
          except flags.Error as e:
              if str(e).startswith('Missing value for flag '):
                  return (f'CLASS4_MISSING_VALUE({str(e)!r}, 2)', len(opened))
              return (f'ERR({type(e).__name__}, 2)', len(opened))
          except ValueError:
              return ('CLASS8_NEGATED_BOOL_EQ(2)', len(opened))
      finally:
          builtins.open = orig_open
      if saw_dd:
          return ('CLASS10_DOUBLE_DASH(2)', len(opened))
      if rem[1:]:
          return ('CLASS9_POSITIONAL(2)', len(opened))
      return ('OK(0)', len(opened))

  with tempfile.TemporaryDirectory() as d:
      ff = Path(d) / 'real.flags'
      ff.write_text('--dry-run\n')
      f = str(ff)
      for argv in [
          ['--version', '--help'], ['--help', '--version'],
          ['--help', '--unknown'], ['--unknown', '--help'],
          ['--help', f'--flagfile={f}'], [f'--flagfile={f}', '--help'],
          ['-h', f'--flagfile={f}'], [f'--flagfile={f}', '-h'],
          ['--help', '--flagfile', f], ['--flagfile', f, '--help'],
          ['--flagfile', '--help'],
          ['--version', f'--flagfile={f}'], [f'--flagfile={f}', '--version'],
          ['--help', '--undefok=foo'], ['--undefok=foo', '--help'],
          ['--version', '--undefok=foo'], ['--undefok=foo', '--version'],
          [f'--flagfile={f}', '--version', '--help'],
          ['--help', '--', f'--flagfile={f}'], ['--version', '--', f'--flagfile={f}'],
          ['--help', '--log-level', f'--flagfile={f}'],
          [f'--flagfile={f}', '--', '--help'],
          ['--', f'--flagfile={f}'], ['--', f'--flagfile={f}', '--help'],
          [f'--flagfile={f}'], [f'-flagfile={f}'], ['--undefok=foo'], ['-undefok=foo'],
          ['--help=false', f'--flagfile={f}'], ['--undefok=unknown', '--unknown'],
          ['--unknown', f'--flagfile={f}'], [f'--flagfile={f}', '--unknown'],
          [f'--flagfile={f}', '--log-level', 'INVALID', '--help'],
          ['--log-level', f'--flagfile={f}', '--help'],
          ['--health-port', f'--flagfile={f}', '--help'],
          ['--log-level', '--'], ['--health-port', '--'],
          ['--log-level', '--', '--help'], ['--log-level', '--', 'INFO'],
          ['--log-level=--'], ['--health-port=--'],
          ['--help', '--log-level', '--'], ['--help', '--'], ['--', '--help'],
          ['--unknown', '--'], ['--he', '--'], ['extra', '--'],
          ['--he', '--help'], ['--help', '--he'], ['--h', '--help'], ['--dry'],
      ]:
          res, opens = parse_chosen(argv)
          shown = [a.replace(f, '<file>') for a in argv]
          print(f'{shown!r:50} -> {res} opens={opens}')
  "
  ```
  Captured output:
  ```text
  ['--version', '--help']                            -> VERSION(0) opens=0
  ['--help', '--version']                            -> HELP(0) opens=0
  ['--help', '--unknown']                            -> HELP(0) opens=0
  ['--unknown', '--help']                            -> HELP(0) opens=0
  ['--help', '--flagfile=<file>']                    -> HELP(0) opens=0
  ['--flagfile=<file>', '--help']                    -> HELP(0) opens=0
  ['-h', '--flagfile=<file>']                        -> HELP(0) opens=0
  ['--flagfile=<file>', '-h']                        -> HELP(0) opens=0
  ['--help', '--flagfile', '<file>']                 -> HELP(0) opens=0
  ['--flagfile', '<file>', '--help']                 -> HELP(0) opens=0
  ['--flagfile', '--help']                           -> HELP(0) opens=0
  ['--version', '--flagfile=<file>']                 -> VERSION(0) opens=0
  ['--flagfile=<file>', '--version']                 -> VERSION(0) opens=0
  ['--help', '--undefok=foo']                        -> HELP(0) opens=0
  ['--undefok=foo', '--help']                        -> HELP(0) opens=0
  ['--version', '--undefok=foo']                     -> VERSION(0) opens=0
  ['--undefok=foo', '--version']                     -> VERSION(0) opens=0
  ['--flagfile=<file>', '--version', '--help']       -> VERSION(0) opens=0
  ['--help', '--', '--flagfile=<file>']              -> HELP(0) opens=0
  ['--version', '--', '--flagfile=<file>']           -> VERSION(0) opens=0
  ['--help', '--log-level', '--flagfile=<file>']     -> HELP(0) opens=0
  ['--flagfile=<file>', '--', '--help']              -> CLASS1_FLAGFILE(2) opens=0
  ['--', '--flagfile=<file>']                        -> CLASS10_DOUBLE_DASH(2) opens=0
  ['--', '--flagfile=<file>', '--help']              -> CLASS10_DOUBLE_DASH(2) opens=0
  ['--flagfile=<file>']                              -> CLASS1_FLAGFILE(2) opens=0
  ['-flagfile=<file>']                               -> CLASS1_FLAGFILE(2) opens=0
  ['--undefok=foo']                                  -> CLASS2_UNDEFOK(2) opens=0
  ['-undefok=foo']                                   -> CLASS2_UNDEFOK(2) opens=0
  ['--help=false', '--flagfile=<file>']              -> CLASS1_FLAGFILE(2) opens=0
  ['--undefok=unknown', '--unknown']                 -> CLASS2_UNDEFOK(2) opens=0
  ['--unknown', '--flagfile=<file>']                 -> CLASS1_FLAGFILE(2) opens=0
  ['--flagfile=<file>', '--unknown']                 -> CLASS1_FLAGFILE(2) opens=0
  ['--flagfile=<file>', '--log-level', 'INVALID', '--help'] -> CLASS5_LOG_LEVEL(2) opens=0
  ['--log-level', '--flagfile=<file>', '--help']     -> CLASS5_LOG_LEVEL(2) opens=0
  ['--health-port', '--flagfile=<file>', '--help']   -> CLASS6_HEALTH_PORT(2) opens=0
  ['--log-level', '--']                              -> CLASS4_MISSING_VALUE('Missing value for flag --log-level', 2) opens=0
  ['--health-port', '--']                            -> CLASS4_MISSING_VALUE('Missing value for flag --health-port', 2) opens=0
  ['--log-level', '--', '--help']                    -> CLASS4_MISSING_VALUE('Missing value for flag --log-level', 2) opens=0
  ['--log-level', '--', 'INFO']                      -> CLASS4_MISSING_VALUE('Missing value for flag --log-level', 2) opens=0
  ['--log-level=--']                                 -> CLASS5_LOG_LEVEL(2) opens=0
  ['--health-port=--']                               -> CLASS6_HEALTH_PORT(2) opens=0
  ['--help', '--log-level', '--']                    -> HELP(0) opens=0
  ['--help', '--']                                   -> HELP(0) opens=0
  ['--', '--help']                                   -> CLASS10_DOUBLE_DASH(2) opens=0
  ['--unknown', '--']                                -> CLASS3_UNKNOWN(2) opens=0
  ['--he', '--']                                     -> CLASS3_UNKNOWN(2) opens=0
  ['extra', '--']                                    -> CLASS10_DOUBLE_DASH(2) opens=0
  ['--he', '--help']                                 -> HELP(0) opens=0
  ['--help', '--he']                                 -> HELP(0) opens=0
  ['--h', '--help']                                  -> HELP(0) opens=0
  ['--dry']                                          -> CLASS3_UNKNOWN(2) opens=0
  ```
- **Why `--` directly after `--log-level` or `--health-port` produces Class 4 (missing value), why `--flagfile` never opens a file even with eager `--help`/`--version`, and why `--unknown --` produces Class 3**: In Stage 1, checking `if tok == '--':` **before** `if skip_next:` means the token position immediately after a value-taking flag is **not** exempt from the `--` split: splitting at the first `--` truncates `normalized` to `['--log-level']` (or `['--health-port']`), so Stage 2 raises `flags.Error('Missing value for flag --log-level')` (Class 4, exit `2`, `stderr`, empty `stdout`) on all four space-separated invocations (`--log-level --`, `--health-port --`, `--log-level -- --help`, `--log-level -- INFO`), matching `argparse`'s `expected one argument` outcome from Probe 6B. Neutralizing every pre-`--` `--flagfile`/`-flagfile`/`--undefok`/`-undefok` token in Stage 1 (to `--__banned_value_sentinel__` when `skip_next` is `True`, and to `--__banned_flagfile_sentinel__`/`--__banned_undefok_sentinel__` while recording `first_banned_directive` in standalone flag position) ensures `normalized` never contains a flagfile or undefok directive, so `FlagValues.read_flags_from_files` opens `0` files on every invocation (`opens=0`) and `FlagValues._parse_args` defers standalone banned directives identically to unknown flags so eager `--help`/`-h`/`--version` exits `0` identically to Probe 6C while every non-eager invocation exits `2` (Class 1/2 for standalone, Class 5/6 for value position, Class 10 after `--`). Stage 3 (`if saw_dd: return CLASS10`) runs **only after Stage 2 succeeds without firing eager help/version**: for `--flagfile=x --` (Class 1) and `--unknown --` / `--he --` / `-dry-run --` (Class 3), Stage 2 raises `UnrecognizedFlagError` before Stage 3 is reached, whereas `extra --`, `--dry-run false --`, and `-- --flagfile=x` succeed in Stage 2 and hit `CLASS10_DOUBLE_DASH(2)` in Stage 3.
- **Why `--he --help` and `--help --he` exit `0` now that `#1` removed abbreviations**: In `absl/flags/_flagvalues.py:803-913`, `_parse_args` iterates left-to-right; when `flag is not None` (`:888`), it calls `flag.parse(value)` immediately (`:890`), so `_EagerBoolParser` raises `_EarlyHelp` / `_EarlyVersion` on the first true `-h`/`--help` or `--version` token. When `flag is None` (any unknown flag, including neutralized banned directives, `--he`, `--dry`, `--hel`, and Stage 1 sentinel-mapped `--h` / `-dry-run`), `_parse_args` **defers** the token into `unparsed_names_and_args` (`:894`) and raises `UnrecognizedFlagError` only after the loop returns to `FlagValues.__call__` (`:737-741`). Thus in `--he --help`, `--he` is deferred at `:894` and `--help` fires `_EarlyHelp` at `:890` (exit `0`); in `--help --he`, `--help` fires `_EarlyHelp` at `:890` before reaching `--he` (exit `0`). By contrast, `--he` alone (or `--help=false --he`) finishes the loop without triggering `_EarlyHelp` and raises `UnrecognizedFlagError` at `:739` (Class 3, exit `2`).
- **Decision**: Per owner decisions `#1` (break approved: reject abbreviations as unknown flags) and `#2` (preserve eager left-to-right `--help`/`--version` ordering, including alongside `--flagfile`/`--undefok` with zero file opens) recorded on 2026-12-14 (`PIT-DEC-007`, `spec.md` `FR-058` & `FR-061`), use `_EagerBoolParser` on `flags.Flag(..., boolean=True)` with zero prefix expansion, split unconditionally at the first `--` in Stage 1 (before `skip_next`), and neutralize every pre-`--` `--flagfile`/`-flagfile`/`--undefok`/`-undefok` token in Stage 1 before calling `FlagValues.__call__` (verified in Probes 1B, 3B, 6B, 6C, and 6D). See [plan.md](plan.md#owner-decision-record--cli-compatibility--diagnostics).

---

## 7. Interaction Between `absl.logging`, Application Logging / Redaction & Signals

- **Question**: How do `absl.logging` and `absl.app.run` interact with `configure_logging()` (`__main__.py:107-157`), `_RedactingLogFilter` (`__main__.py:392-414`), and `GracefulShutdown` (`shutdown.py:184-283`)?
- **Checked**:
  - `absl/app.py:334-356,374-433,462-485`
  - `absl/logging/__init__.py:166-233,974-1018,1237-1253,1316-1360`
  - `src/polymarket_insider_tracker/shutdown.py:184-283`
- **Reproducible Probe 7 (`absl.logging` handler attachment, `dictConfig` replacement, and `SIGINT`/`SIGTERM` handlers)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import subprocess, sys
  code = '''
  import logging, logging.config, signal
  from absl import app
  def main(argv):
      before = [type(h).__name__ for h in logging.root.handlers]
      sigint = signal.getsignal(signal.SIGINT) is signal.default_int_handler
      sigterm = signal.getsignal(signal.SIGTERM) is signal.SIG_DFL
      logging.config.dictConfig({\"version\": 1, \"handlers\": {\"c\": {\"class\": \"logging.StreamHandler\", \"stream\": \"ext://sys.stdout\"}}, \"root\": {\"level\": \"INFO\", \"handlers\": [\"c\"]}})
      after = [type(h).__name__ for h in logging.root.handlers]
      print(\"handlers_before:\", before, \"handlers_after:\", after, \"sigint_default:\", sigint, \"sigterm_dfl:\", sigterm)
  app.run(main, argv=[\"prog\"])
  '''
  print(subprocess.run([sys.executable, '-c', code], capture_output=True, text=True).stdout.strip())
  "
  ```
  Captured output:
  ```text
  handlers_before: ['ABSLHandler'] handlers_after: ['StreamHandler'] sigint_default: True sigterm_dfl: True
  ```
- **Result**:
  - `absl.app.run` calls `absl.logging.use_absl_handler()` (`absl/app.py:471`), attaching an unredacted `ABSLHandler` (writing to `stderr`) to `logging.root` before `main()` runs; `app._run_init` also enables `faulthandler` (`:476-482`) and post-mortem `pdb` when `--pdb`/`--pdb_post_mortem` is set (`:423-428`).
  - `absl.app.run` does **not** alter `SIGINT` or `SIGTERM` handlers.
  - Because our CLI imports only `absl.flags` (never `absl.app` or `absl.logging`), `ABSLHandler` is never attached, `configure_logging(settings.log_level)` + `_RedactingLogFilter` remain uninterrupted (`NFR-001`), and `GracefulShutdown` (`shutdown.py:184-283`) retains sole control of `SIGINT`/`SIGTERM` after loop entry.

---

## 8. Resetting Flags Between Tests (`unparse_flags` vs Isolated `deepcopy`)

- **Question**: How are `absl.flags` values reset between tests, and what pitfalls exist with `unparse_flags()` and `runpy.run_module`?
- **Checked**:
  - `absl/flags/_flagvalues.py:477-489,756-759,928-936` (`DuplicateFlagError`, `__deepcopy__`, `unparse_flags`)
  - `absl/testing/flagsaver.py:230-269`
  - `tests/test_main_edges.py:159-169` (`runpy.run_module("polymarket_insider_tracker.__main__", run_name="__main__")`)
- **Reproducible Probe 8 (`unparse_flags()` stdout pollution & isolated `_FlagBundle` `deepcopy`)**:
  ```bash
  uv run --isolated --with absl-py==2.5.1 python -c "
  import copy, subprocess, sys
  from dataclasses import dataclass
  from absl import flags

  code_unparse = '''
  import copy, logging, sys
  from absl import flags
  logging.basicConfig(level=logging.INFO, stream=sys.stdout, format=\"%(levelname)s:%(message)s\", force=True)
  fv = copy.deepcopy(flags.FLAGS)
  fv.remove_flag_values(list(fv))
  flags.DEFINE_boolean(\"dry-run\", False, \"\", flag_values=fv)
  fv([\"prog\", \"--dry-run\"])
  fv.unparse_flags()
  '''
  print('unparse_stdout:', repr(subprocess.run([sys.executable, '-c', code_unparse], capture_output=True, text=True).stdout))

  @dataclass(frozen=True)
  class Bundle:
      fv: flags.FlagValues
      dr: flags.FlagHolder[bool | None]

  fv = copy.deepcopy(flags.FLAGS)
  fv.remove_flag_values(list(fv))
  b0 = Bundle(fv=fv, dr=flags.DEFINE_boolean('dry-run', None, '', flag_values=fv))
  b1 = copy.deepcopy(b0)
  b1.fv(['prog', '--dry-run'])
  b2 = copy.deepcopy(b0)
  b2.fv(['prog'])
  print('isolated_bundle:', b1.dr.value, b2.dr.value, b0.fv.is_parsed(), b1.dr._flagvalues is b1.fv)
  "
  ```
  Captured output:
  ```text
  unparse_stdout: 'INFO:unparse_flags() called; flags access will now raise errors.\n'
  isolated_bundle: True None False True
  ```
- **Decision**: Define `_TEMPLATE: _FlagBundle` once in `src/polymarket_insider_tracker/cli_flags.py` on an isolated `FlagValues` copy (never touching global `flags.FLAGS`) and `copy.deepcopy(_TEMPLATE)` inside `parse_cli_flags(argv)` on every call. This guarantees zero cross-test state, zero `unparse_flags()` log noise on `stdout`, zero `DuplicateFlagError` under `runpy.run_module`, and safe Hypothesis execution.

---

## 9. Precedence (`pydantic-settings`), Banner Exact Bytes, `stdin` & `BrokenPipeError`

### 9.1 Unconditional CLI-Over-Environment Precedence (Finding 1)

- **Baseline behavior at `4380f24`**: `validate_config(health_port=args.health_port)` (`src/polymarket_insider_tracker/__main__.py:271-296`) constructs and validates `Settings()` via `get_settings()` (`:290`, `config.py:521-534`) **before** assigning `settings.health_port = health_port` (`:291-292`) and **before** `apply_cli_overrides(settings, args)` (`:759-770, 786`). Therefore, today (`4380f24`) does **not** allow a valid CLI flag to override an invalid `LOG_LEVEL`, `DRY_RUN`, or `HEALTH_PORT` in the process environment or `.env`.
- **Reproducible Probe 9A (`pydantic-settings` `init_settings` precedence over invalid `os.environ` and invalid `.env`, plus strict `mypy`/`pyright`)**:
  ```bash
  uv run python -c "
  import os, tempfile
  from pathlib import Path
  from polymarket_insider_tracker.config import Settings

  with tempfile.TemporaryDirectory() as d:
      (Path(d) / '.env').write_text(
          'DATABASE_URL=postgresql+psycopg://localhost/test\n'
          'LOG_LEVEL=BAD_DOTENV\nDRY_RUN=bad_dotenv\nHEALTH_PORT=bad_dotenv\n'
      )
      old_cwd = os.getcwd()
      os.chdir(d)
      os.environ['DATABASE_URL'] = 'postgresql+psycopg://localhost/test'
      os.environ['LOG_LEVEL'] = 'BAD_ENV'
      os.environ['DRY_RUN'] = 'bad_env'
      os.environ['HEALTH_PORT'] = '999999'
      s1 = Settings(LOG_LEVEL='DEBUG', DRY_RUN=True, HEALTH_PORT=9090)
      s2 = Settings(LOG_LEVEL='WARNING', DRY_RUN=False, HEALTH_PORT=8081)
      os.environ['LOG_LEVEL'] = 'ERROR'
      os.environ['DRY_RUN'] = 'true'
      os.environ['HEALTH_PORT'] = '8085'
      s3 = Settings()
      print('CLI_OVER_BAD_ENV:', s1.log_level, s1.dry_run, s1.health_port)
      print('CLI_FALSE_OVER_BAD_ENV:', s2.log_level, s2.dry_run, s2.health_port)
      print('ENV_OVER_BAD_DOTENV:', s3.log_level, s3.dry_run, s3.health_port)
      os.chdir(old_cwd)
  "
  ```
  Captured output:
  ```text
  CLI_OVER_BAD_ENV: DEBUG True 9090
  CLI_FALSE_OVER_BAD_ENV: WARNING False 8081
  ENV_OVER_BAD_DOTENV: ERROR True 8085
  ```
  *(Verified also that unpacking a `_SettingsOverrides(TypedDict, total=False)` dict with keys `LOG_LEVEL`, `DRY_RUN`, `HEALTH_PORT` into `Settings(**overrides)` passes `mypy --strict` and `pyright 1.1.411` with `0 errors, 0 warnings`. Note: field aliases must be used because `Settings` does not set `populate_by_name=True`; `Settings(log_level=...)` fails validation.)*

### 9.2 Exact `print_banner()` Bytes (Finding 5)

- **Reproducible Probe 9B**:
  ```bash
  uv run python -c "
  import io, contextlib
  from polymarket_insider_tracker.__main__ import print_banner
  buf = io.StringIO()
  with contextlib.redirect_stdout(buf):
      print_banner()
  s = buf.getvalue()
  print('bytes:', len(s.encode('utf-8')), 'lines:', len(s.splitlines(True)), 'trailing_lfs:', len(s) - len(s.rstrip('\n')), 'leading_lfs:', len(s) - len(s.lstrip('\n')))
  "
  ```
  Captured output:
  ```text
  bytes: 664 lines: 8 trailing_lfs: 2 leading_lfs: 1
  ```
  (`src/polymarket_insider_tracker/__main__.py:159-170`: the triple-quoted string begins with `\n` and ends with `\n`, and `print(banner)` appends a second `\n`, producing 8 LF-terminated lines and 664 UTF-8 bytes at `APP_VERSION == "0.1.0"`.)

### 9.3 `stdin` Usage & `BrokenPipeError` Flush Hygiene (Finding 7)

- Verified zero references to `stdin` or `input(` across the entire `src/polymarket_insider_tracker/` tree (`grep -rn "stdin\|\binput(" src/polymarket_insider_tracker/` returns zero matches at `4380f24`).
- Per CPython's documented `SIGPIPE` / `BrokenPipeError` guidance, catching `BrokenPipeError` only around `write()` is insufficient because Python flushes buffered `sys.stdout` again at interpreter shutdown, emitting `Exception ignored in: ... BrokenPipeError` to `stderr`. Calling `sys.stdout.flush()` inside the `try` block and, on `BrokenPipeError`, redirecting fd `1` to `os.devnull` (when `sys.stdout` has an OS file descriptor) before calling `sys.exit(141)` (`128 + signal.SIGPIPE.value`) guarantees zero shutdown-flush warnings and deterministic exit status `141`.

---

## 10. Research Notes for Non-CLI Open Rows

### 10.1 `FR-021` Custom HTTP(S) Proxy v2 Envelope
- **Checked**: `src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87,227-294,349-378`, `src/polymarket_insider_tracker/ingestor/v2_smoke.py:25,94-135`, `src/polymarket_insider_tracker/endpoints.py:15-68`, `tests/test_trades_v2_config.py:99-118`, `tests/ingestor/test_v2_smoke.py:49-54`, `tests/ingestor/test_trades_source.py`.
- **Result**: `V2TradesSource` and `V2SmokeSource` already map non-`{data, pagination}` JSON (including a v1 JSON array) to `TradesTerminalError(..., reason="incompatible-schema")`, which `TradePoller` transitions into `IngestionState.FAILED` without advancing the durable Redis boundary. Removing the `path == "/v2/trades"` gate in `make_trades_source` and `make_smoke_source` leaves `TradesSourceClient` still live as `V2SmokeSource`'s base class (no Vulture dead code); `V2_TRADES_PATH` in `acquisition.py:76` must be removed if no longer referenced so Vulture stays green.

### 10.2 `FR-060` & `FR-049` Alert Disclaimer vs `PROHIBITED_TERMS`
- **Checked**: `src/polymarket_insider_tracker/alerter/formatter.py:96-135,150-185,213-269,285-351,361-393`, `tests/test_readme_sample.py:25-131`, `tests/detector/test_capability_consistency.py:63-69,770-832`.
- **Result**: `tests/detector/test_capability_consistency.py:63-69,817-832` checks `PROHIBITED_TERMS = ("insider trading confirmed", "illegal", "guaranteed profit", "financial advice", "buy now")` by naive case-insensitive substring matching across `title`, `body`, `plain_text`, `telegram_markdown`, and `str(discord_embed)`. Because the canonical disclaimer (`README.md:193`, `FR-060`, slice 004 `FR-017`) contains `"not proof of illegal activity or financial advice"`, the test must be **strengthened** (not weakened) during implementation: assert that the exact disclaimer constant is present in every alert format AND assert that zero `PROHIBITED_TERMS` appear anywhere outside the exact disclaimer text.

### 10.3 `NFR-012` Health Server Bind Address & `NFR-014` Local Port Collision
- **Checked**: `src/polymarket_insider_tracker/ingestor/health.py:28,730-750`, `src/polymarket_insider_tracker/pipeline.py:408-419`, `src/polymarket_insider_tracker/config.py:465-471`, `docker-compose.yml:6,25,42,54`, `.env.example:17`, `README.md:103,141,294`, `tests/stories/test_cli_lifecycle.py:230-241`.
- **Result**:
  - `HealthMonitor.start_http_server` binds `"0.0.0.0"` (`health.py:746`), which container probes and `tests/stories/test_cli_lifecycle.py:234` rely on. Adding optional `HEALTH_HOST` (default `"0.0.0.0"`) wired into `start_http_server(port=..., host=...)` plus explicit security documentation in `README.md` (unauthenticated server; binds `0.0.0.0` by default; set `HEALTH_HOST=127.0.0.1` for loopback-only operation) satisfies `NFR-012` with zero breaking change.
  - Keeping `HEALTH_PORT=8080` and changing optional Compose `ADMINER_PORT` default from `8080` to `8081` (`docker-compose.yml:42`, `.env.example:17`, `README.md:294`) resolves `NFR-014` without breaking `HEALTH_PORT=8080` expectations.

### 10.4 `NFR-015` Automated Help / README / Contract Drift Check & `FR-046` Walkthrough Test
- **Checked**: `tests/test_readme_sample.py:14,25-163`, `tests/integration/test_end_to_end.py:67-239,331-510`, `tests/integration/_journey_harness.py:63-115`, `tests/integration/test_v2_default_journey.py:30-62`, `pyproject.toml:37,51` (`hypothesis==6.170.1`, `markdown-it-py==4.2.0`), `scripts/_verify_policy.py:122,160`.
- **Result**:
  - Both `markdown-it-py` and `hypothesis` are already locked dependencies. Implementing drift checks as ordinary pytest tests (`tests/test_cli_contract_drift.py` and `tests/test_cli_properties.py`) requires zero new homemade gate scripts, automatically runs under `scripts/verify.py --profile compatibility` and CI, and compares exact UTF-8 `bytes` extracted from inside the fenced code blocks in `contracts/cli.md` and `README.md`.
  - Existing `tests/integration/test_end_to_end.py` uses `"Test Market"` / wallet `0xbb..` rather than the `README.md` sample fixture (`"Will X announce Y by March 2026?"` / wallet `0x7a3c...f91d` in `tests/test_readme_sample.py:34-92`) and does not combine the `0.80` default disclosure with the `0.40` dry-run sample-alert receipt in one walkthrough test. Therefore Feature 005 adds `tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run` sharing the pinned README fixture (`README_WALKTHROUGH_TRADE` / `README_WALKTHROUGH_MARKET`).
