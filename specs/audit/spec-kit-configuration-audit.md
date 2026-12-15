# Spec Kit Configuration Audit

- **Audit date**: 2026-12-14
- **Audited baseline commit**: `bdae9ef` (`origin/main`)
- **Installed Spec Kit version**: `1.0.4` (per `.specify/integration.json:2` and `.specify/init-options.json:8`)
- **Latest upstream Spec Kit release**: `v1.5.0` (published 2026-12-09)
- **Authorizing decisions**: `PIT-DEC-003` (no bespoke checker/ratchet scripts), `PIT-DEC-004` (GitHub Spec Kit cheat sheet as north star), `PIT-DEC-012` (evaluate/add integrations for agents invoking Spec Kit directly without violating `AGENTS.md`), `PIT-DEC-021` (public repository hygiene) — all in `docs/decisions/README.md`.
- **Scope**: Read-only configuration audit of every checked-in file and option under `.specify/` (20 files) and `.agents/skills/speckit-*` (10 files), SHA-256 verification of all 22 manifest-tracked files plus `.specify/memory/.constitution-template.json`, `.specify/feature.json` selection and guard analysis, `PIT-DEC-012` multi-agent integration evaluation, and feature-artifact completeness across `specs/001` through `specs/005`. No Spec Kit upgrade, no runtime code change, and no custom checker scripts were introduced.

---

## 1. Upstream Sources Read

Every upstream document and release note was fetched directly on 2026-12-14 (HTTP 200; zero offline or unreachable checks).

| Source | Exact URL | Commit / Tag Verified |
| --- | --- | --- |
| Spec Kit Cheat Sheet (north star, `PIT-DEC-004`) | `https://github.com/github/spec-kit/blob/main/docs/cheat-sheet.md` | Commit `b0c1b25acb8cb720c711ffc9deba3086c6b61b59` (unchanged at `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c`) |
| Installed release notes (`v1.0.4`) | `https://github.com/github/spec-kit/releases/tag/v1.0.4` | Tag `v1.0.4` (commit `cb610277fdea781fcfa83d20522c2db37c94068d`, published 2026-09-02) |
| Latest release notes (`v1.5.0`) | `https://github.com/github/spec-kit/releases/tag/v1.5.0` | Tag `v1.5.0` (published 2026-12-09; 35 releases after `v1.0.4`) |
| Core CLI & environment variables reference | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/overview/core.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Environment variables reference | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/env-vars.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Integration CLI reference | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/integrations/cli.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Codex CLI integration guide | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/integrations/codex.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Claude Code integration guide | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/integrations/claude.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Antigravity (`agy`) integration guide | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/integrations/agy.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Gemini CLI integration guide | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/integrations/gemini.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Agentic SDD command reference | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/reference/agentic-sdd.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| Upgrade guide | `https://github.com/github/spec-kit/blob/bc409e192640678d744d52857b557ae1a798b63c/docs/upgrade.md` | `main` HEAD `bc409e192640678d744d52857b557ae1a798b63c` |
| `v1.0.4` integration implementations & installer | `https://github.com/github/spec-kit/tree/v1.0.4/src/specify_cli/integrations` (`codex`, `claude`, `agy`, `gemini`, `_install_commands.py`) | Tag `v1.0.4` (`cb610277fdea781fcfa83d20522c2db37c94068d`) |
| `v1.0.4` and `v1.5.0` bundled workflow | `https://github.com/github/spec-kit/blob/v1.0.4/workflows/speckit/workflow.yml` and `.../v1.5.0/workflows/speckit/workflow.yml` | Tags `v1.0.4` and `v1.5.0` |

---

## 2. Summary Scoreboard

| Verdict | Count | Notes |
| --- | ---: | --- |
| **PASS** | **30** | All 22 manifest hashes + constitution template hash pass `sha256sum -c`; `specify integration status --json` reports `status: "ok"`, 0 missing/modified files; all 10 skills, 5 templates, 5 of 6 scripts, constitution, options, and registry pass. |
| **FAIL** | **5** | (1) Installed version `1.0.4` is 35 releases behind `v1.5.0`; (2) `common.sh:185-208` writes `.specify/feature.json` on read without supporting `SPECIFY_FEATURE_NO_PERSIST`; (3) `.specify/workflows/speckit/workflow.yml` omits cheat-sheet quality gates and carries unused `scope` input; (4) `PIT-DEC-012` `claude` integration conflicts with `AGENTS.md:75-76`; (5) `PIT-DEC-012` `agy` integration is not multi-install safe and collides with `codex` on `.agents/skills/`. |
| **BLOCKED_EXTERNAL** | **0** | All upstream URLs and official `uvx --from git+https://github.com/github/spec-kit.git@v1.0.4 specify ...` diagnostics executed cleanly. |
| **Total checks** | **35** | Covers all 30 checked-in files under `.specify/` and `.agents/skills/speckit-*`, plus options, `feature.json` state, version freshness, and `PIT-DEC-012` multi-agent checks. |

---

## 3. Pass/Fail Audit Table

Every checked-in file and option under `.specify/` and `.agents/skills/speckit-*` is listed below. Local CLI checks were run with `uvx --from git+https://github.com/github/spec-kit.git@v1.0.4 specify ...` (matching installed `1.0.4`).

| # | Item / File / Option | Verdict | Evidence (Command / File:Line) | Upstream / Cheat-Sheet Reference |
| ---: | --- | --- | --- | --- |
| 1 | `.specify/.gitignore` | **PASS** | `.specify/.gitignore:1-9` ignores `feature.json` and `extensions/*/local-config.yml`; `sha256sum -c` matches `speckit.manifest.json:17` (`8c908410...`). | `docs/overview/core.md:91` (managed `.specify/.gitignore` excludes machine-local `feature.json` and `extensions/*/local-config.yml`). |
| 2 | `.specify/init-options.json` (project options: `ai`, `ai_skills`, `feature_numbering`, `here`, `integration`, `script`) | **PASS** | `.specify/init-options.json:1-9`: valid JSON (`ai: "codex"`, `ai_skills: true`, `feature_numbering: "sequential"`, `here: true`, `integration: "codex"`, `script: "sh"`). Absent `allow_symlinks` defaults to deny (`false`). | `docs/overview/core.md:11-20,33-39` (`--integration`, `--here`, `--script sh`, missing `allow_symlinks` means deny). |
| 3 | `.specify/integration.json` (schema & default integration state) | **PASS** | `.specify/integration.json:1-19`: valid JSON (`integration_state_schema: 1`, `default_integration: "codex"`, `integration: "codex"`, `installed_integrations: ["codex"]`, `integration_settings.codex`: `script: "sh"`, `raw_options: "--skills"`, `parsed_options.skills: true`, `invoke_separator: "-"`). `uvx ...@v1.0.4 specify integration status --json` exits 0 with `"status": "ok"`, `"multi_install_safe": true`, `"shared_templates_target_alignment": "codex"`. | `docs/integrations/cli.md:302-321,518` (`.specify/integration.json` schema and `specify integration status --json`); `docs/integrations/codex.md:20-34`. |
| 4 | Installed Spec Kit version freshness (`.specify/integration.json:2`, `.specify/init-options.json:8`) | **FAIL** | Both files record `"1.0.4"` (released 2026-09-02). Latest upstream release is `v1.5.0` (released 2026-12-09) — **35 releases behind**. Missing `SPECIFY_FEATURE_NO_PERSIST` (`v1.0.11`), persisted symlink policy (`v1.2.0`), skill version provenance (`v1.4.2`), checklist spec-existence check (`v1.5.0`), and script fixes. **Not upgraded in this PR** (recommended for owner in Section 5). | `releases/tag/v1.0.4` vs `releases/tag/v1.5.0`; `docs/upgrade.md:100-152`. |
| 5 | `.specify/feature.json` (machine-local pointer absence & fail-closed resolution) | **PASS** | `git ls-files .specify/feature.json` returns empty and `ls .specify/feature.json` returns `No such file or directory`. Running `env -u SPECIFY_FEATURE_DIRECTORY -u SPECIFY_FEATURE .specify/scripts/bash/check-prerequisites.sh --paths-only --json` exits `1` with `ERROR: Feature directory not found`. | `docs/cheat-sheet.md:33`; `docs/overview/core.md:85-91`. |
| 6 | `.specify/integrations/codex.manifest.json` (10/10 SHA-256 hashes) | **PASS** | `jq -r '.files \| to_entries[] \| "\(.value)  \(.key)"' .specify/integrations/codex.manifest.json \| sha256sum -c -` returned `OK` for **10/10** files (Section 4). `specify integration status --json` reports `tracked_files: 10`, `missing_files: []`, `modified_files: []`, `invalid_files: []`. | `docs/integrations/cli.md:190-194,309-316` (manifest SHA-256 tracking and `integration status`). |
| 7 | `.specify/integrations/speckit.manifest.json` (12/12 SHA-256 hashes) | **PASS** | `jq -r '.files \| to_entries[] \| "\(.value)  \(.key)"' .specify/integrations/speckit.manifest.json \| sha256sum -c -` returned `OK` for **12/12** files (Section 4). `specify integration status --json` reports `tracked_files: 12`, `missing_files: []`, `modified_files: []`, `invalid_files: []`. | `docs/integrations/cli.md:309-316`; `docs/overview/core.md:91` (shared-infrastructure manifest tracking). |
| 8 | `.specify/memory/.constitution-template.json` | **PASS** | `.specify/memory/.constitution-template.json:1-4`: valid JSON, `"source": "core"`, `"sha256": "ce7549540fa45543cca797a150201d868e64495fdff39dc38246fb17bd4024b3"`. `echo "$(jq -r '.sha256' .specify/memory/.constitution-template.json)  .specify/templates/constitution-template.md" \| sha256sum -c -` returned `OK`. | `v1.0.4` constitution template tracking (`speckit.manifest.json:12`). |
| 9 | `.specify/memory/constitution.md` | **PASS** | `.specify/memory/constitution.md:1-116`: concrete project principles I–V, Product and Operational Boundaries, Development Workflow and Quality Gates, Governance, `Version: 2.0.0`, `Ratified: 2026-09-06`, `Last Amended: 2026-10-17`, zero unfilled `[PLACEHOLDER]` tokens. (Scheduled v2.1.0 amendment per `PIT-DEC-013` is tracked separately.) | `docs/cheat-sheet.md:28,55`; `docs/reference/agentic-sdd.md:37-49`. |
| 10 | `.specify/scripts/bash/common.sh` | **FAIL** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`fdfebd12...`). However, `get_feature_paths()` (`common.sh:185-208`) persists `SPECIFY_FEATURE_DIRECTORY` to `.specify/feature.json` on every non-`--paths-only` invocation (`common.sh:191-193`) and **does not recognize `SPECIFY_FEATURE_NO_PERSIST`** (added upstream in `v1.0.11`, `#4128`/`#4129`). Stale pointers persist across branch switches and silently select the wrong slice if `SPECIFY_FEATURE_DIRECTORY` is later omitted (Section 6). | `docs/cheat-sheet.md:33`; `docs/overview/core.md:85-87`; `docs/env-vars.md:27-29`. |
| 11 | `.specify/scripts/bash/check-prerequisites.sh` | **PASS** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`13be1755...`). `--paths-only` passes `--no-persist` (`check-prerequisites.sh:102-103`). Verified live: `SPECIFY_FEATURE_DIRECTORY=specs/005-readme-promised-cli .specify/scripts/bash/check-prerequisites.sh --paths-only --json` resolved `FEATURE_DIR` cleanly without writing `.specify/feature.json`. | `docs/overview/core.md:85`; `v1.0.4` `speckit.manifest.json:9`. |
| 12 | `.specify/scripts/bash/create-new-feature.sh` | **PASS** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`fe99ea8d...`). Sequential numbering aligns with `.specify/init-options.json:4`. (Upstream `v1.4.6` `#5608` `[DATE]` fix and Unicode/option-like description improvements noted in Section 5.) | `docs/overview/core.md:99-123`; `v1.0.4` `speckit.manifest.json:11`. |
| 13 | `.specify/scripts/bash/resolve-template.sh` | **PASS** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`829e2270...`). | `v1.0.4` `speckit.manifest.json:10`. |
| 14 | `.specify/scripts/bash/setup-plan.sh` | **PASS** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`f417e1b8...`). (Note: `v1.0.4` emits JSON key `SPECS_DIR` at `setup-plan.sh:75`; renamed to `FEATURE_DIR` in upstream `v1.0.5` `#4397`, tracked in Section 5.) | `v1.0.4` `speckit.manifest.json:7`; `releases/tag/v1.0.5`. |
| 15 | `.specify/scripts/bash/setup-tasks.sh` | **PASS** | Mode `100755`, `bash -n` OK, `sha256sum -c` OK (`0350b2de...`). Validates `plan.md` and `spec.md` exist (`setup-tasks.sh:31-41`). | `v1.0.4` `speckit.manifest.json:8`. |
| 16 | `.specify/templates/checklist-template.md` | **PASS** | `sha256sum -c` OK (`70bbc48e...`). Explicitly states reviewer ownership and `[x]` requirements-quality marker semantics (`checklist-template.md:7-10`) and uses `$speckit-checklist` aligned to `codex`. | `docs/cheat-sheet.md:32,59,65`; `docs/reference/agentic-sdd.md:87-91`. |
| 17 | `.specify/templates/constitution-template.md` | **PASS** | `sha256sum -c` OK against both `speckit.manifest.json:12` and `.specify/memory/.constitution-template.json:2` (`ce754954...`). | `docs/cheat-sheet.md:28,55`; `v1.0.4` `speckit.manifest.json:12`. |
| 18 | `.specify/templates/plan-template.md` | **PASS** | `sha256sum -c` OK (`a828ad62...`). Uses runtime constitution pointer `[Gates determined based on constitution file]` (`plan-template.md:44`) rather than frozen copied gates, and uses `$speckit-plan` / `$speckit-tasks` aligned to `codex`. | `docs/cheat-sheet.md:30,58`; `docs/upgrade.md:231-233,259-265`. |
| 19 | `.specify/templates/spec-template.md` | **PASS** | `sha256sum -c` OK (`3945437f...`). Standard prioritized user-stories and acceptance-scenarios scaffold. | `docs/cheat-sheet.md:29,56`; `v1.0.4` `speckit.manifest.json:15`. |
| 20 | `.specify/templates/tasks-template.md` | **PASS** | `sha256sum -c` OK (`b0f527d4...`). Standard dependency-ordered phase scaffold using `$speckit-tasks`. | `docs/cheat-sheet.md:31,60`; `docs/reference/agentic-sdd.md:105-107`. |
| 21 | `.specify/workflows/speckit/workflow.yml` | **FAIL** | Valid YAML and byte-for-byte identical to upstream `v1.0.4` (`diff -u` empty), but: (a) `workflow.yml:43-78` runs only `specify → plan → tasks → implement`, omitting the `clarify`, `checklist`, `analyze`, and `converge` steps from the cheat sheet and repo workflow (`.specify/memory/constitution.md:82-85`, `specs/README.md:39-54`); (b) `workflow.yml:38-41` defines an unused `scope` input removed upstream in `v1.0.5` (`#4401`) and omits gate `verdict_input` fields added in `workflow.yml` `1.0.2` (`v1.4.1` `#5392`). | `docs/cheat-sheet.md:41,53-64`; `v1.5.0` `workflows/speckit/workflow.yml`; `specs/README.md:53`. |
| 22 | `.specify/workflows/workflow-registry.json` | **PASS** | Valid JSON (`schema_version: "1.0"`, `workflows.speckit.version: "1.0.0"`, `source: "bundled"`). `uvx ...@v1.0.4 specify workflow list` lists `Full SDD Cycle (speckit) v1.0.0` cleanly. | `docs/cheat-sheet.md:41` (`specify workflow list`). |
| 23 | `.agents/skills/speckit-constitution/SKILL.md` | **PASS** | `sha256sum -c` OK (`01074220...`); valid YAML frontmatter (`name: "speckit-constitution"`, `source: "templates/commands/constitution.md"`). | `docs/cheat-sheet.md:55`; `docs/integrations/codex.md:22`. |
| 24 | `.agents/skills/speckit-specify/SKILL.md` | **PASS** | `sha256sum -c` OK (`88d7fab2...`); valid YAML frontmatter (`name: "speckit-specify"`). | `docs/cheat-sheet.md:56`; `docs/integrations/codex.md:22`. |
| 25 | `.agents/skills/speckit-clarify/SKILL.md` | **PASS** | `sha256sum -c` OK (`d3aa120d...`); valid YAML frontmatter (`name: "speckit-clarify"`). | `docs/cheat-sheet.md:57`; `docs/integrations/codex.md:22`. |
| 26 | `.agents/skills/speckit-plan/SKILL.md` | **PASS** | `sha256sum -c` OK (`b3dca1c6...`); valid YAML frontmatter (`name: "speckit-plan"`). | `docs/cheat-sheet.md:58`; `docs/integrations/codex.md:22`. |
| 27 | `.agents/skills/speckit-checklist/SKILL.md` | **PASS** | `sha256sum -c` OK (`6632a53c...`); valid YAML frontmatter (`name: "speckit-checklist"`). | `docs/cheat-sheet.md:59`; `docs/integrations/codex.md:22`. |
| 28 | `.agents/skills/speckit-tasks/SKILL.md` | **PASS** | `sha256sum -c` OK (`1ae03ee3...`); valid YAML frontmatter (`name: "speckit-tasks"`). | `docs/cheat-sheet.md:60`; `docs/integrations/codex.md:22`. |
| 29 | `.agents/skills/speckit-analyze/SKILL.md` | **PASS** | `sha256sum -c` OK (`f9828d73...`); valid YAML frontmatter (`name: "speckit-analyze"`). | `docs/cheat-sheet.md:61`; `docs/integrations/codex.md:22`. |
| 30 | `.agents/skills/speckit-implement/SKILL.md` | **PASS** | `sha256sum -c` OK (`d113f4e0...`); valid YAML frontmatter (`name: "speckit-implement"`). | `docs/cheat-sheet.md:62`; `docs/integrations/codex.md:22`. |
| 31 | `.agents/skills/speckit-converge/SKILL.md` | **PASS** | `sha256sum -c` OK (`36bded5c...`); valid YAML frontmatter (`name: "speckit-converge"`). | `docs/cheat-sheet.md:63`; `docs/integrations/codex.md:22`. |
| 32 | `.agents/skills/speckit-taskstoissues/SKILL.md` | **PASS** | `sha256sum -c` OK (`542bf370...`); valid YAML frontmatter (`name: "speckit-taskstoissues"`). Shipped as 10th core skill by `v1.0.4` `codex` integration. | `docs/integrations/codex.md:22`; `v1.0.4` `codex.manifest.json:15`. |
| 33 | `PIT-DEC-012` — `claude` (Claude Code) integration | **FAIL** | Repository evidence (`AGENTS.md:160-161`, `specs/002-reproducible-runtime/contracts/agent-guidance.md:14`, `specs/audit/independent-review.md:4`) confirms Claude Code works directly in this repository, and upstream supports key `claude` (`specify integration list`). However, official `specify integration install claude` writes `.claude/skills/speckit-<command>/SKILL.md` (`v1.0.4` `src/specify_cli/integrations/claude/__init__.py:42-55`, `docs/integrations/claude.md:22`), which directly conflicts with `AGENTS.md:75-76` (*"Do not reintroduce copied tool-specific skill trees such as `.claude/skills`"*) and `PIT-DEC-012`'s boundary (`docs/decisions/README.md:131`). **Not installed.** See Section 7 & Owner Question 1. | `docs/integrations/claude.md:4,20-25`; `v1.0.4` `claude/__init__.py:42-55`; `AGENTS.md:75-76`; `docs/decisions/README.md:126-134` (`PIT-DEC-012`). |
| 34 | `PIT-DEC-012` — `agy` (Antigravity) integration | **FAIL** | Repository evidence (`AGENTS.md:160-161`, `specs/audit/independent-review.md:4`) confirms Antigravity (Agy) works directly in this repository, and upstream supports key `agy` (`specify integration list`). However, `agy` is declared **not multi-install safe** (`specify integration list`, `docs/integrations/agy.md:9`, `v1.0.4` `_install_commands.py:79-100`) and installs into the **same `.agents/skills/speckit-<command>/SKILL.md` paths** as `codex` while mutating skill content via `_inject_hook_command_note` (`v1.0.4` `agy/__init__.py:31-44,105-128`), which would overwrite `codex`-owned files and break `codex.manifest.json` SHA-256 verification. Official `specify integration install agy` without `--force` refuses to install alongside `codex`. Antigravity already reads the existing `.agents/skills/speckit-*` tree directly. **Not installed.** See Section 7 & Owner Question 2. | `docs/integrations/agy.md:4,9,21-27`; `docs/integrations/cli.md:96-98,514-531`; `v1.0.4` `agy/__init__.py:28-45,105-128` & `_install_commands.py:79-100`; `docs/decisions/README.md:126-134` (`PIT-DEC-012`). |
| 35 | `PIT-DEC-012` — `gemini` (Gemini CLI) applicability | **PASS** | No repository file indicates Gemini CLI invokes Spec Kit directly: `GEMINI.md` and `.gemini/` do not exist, `.github/workflows/` has zero agent Spec Kit calls, and `AGENTS.md:160-161` lists only Agy, Claude Code, and Codex. (`docs/decisions/README.md:60` mentions "Gemini Neon", which is a model selection rather than Gemini CLI.) Upstream key `gemini` (`multi_install_safe: yes`) writes `.gemini/commands/speckit.<command>.toml` (`docs/integrations/gemini.md:22`). Not installed; surfaced in Owner Question 3 for confirmation. | `docs/integrations/gemini.md:4,8,22`; `AGENTS.md:160-161`; `docs/decisions/README.md:126-134` (`PIT-DEC-012`). |

> **Note on optional cheat-sheet extensions**: `docs/cheat-sheet.md:73-101` lists `bug` (`specify extension add bug`) and `assess` (`specify extension add assess`) as **optional**, and `docs/overview/core.md:25` lists `git` as opt-in. `uvx ...@v1.0.4 specify extension list` confirmed zero extensions are installed (`No extensions installed.`), which is consistent with optional status and `PIT-DEC-004` (*"not spec of specs"*).

---

## 4. Manifest SHA-256 Verification (`sha256sum`)

Verified using standard `sha256sum` with no custom verification script (`PIT-DEC-003`):

```bash
jq -r '.files | to_entries[] | "\(.value)  \(.key)"' .specify/integrations/codex.manifest.json | sha256sum -c -
jq -r '.files | to_entries[] | "\(.value)  \(.key)"' .specify/integrations/speckit.manifest.json | sha256sum -c -
echo "$(jq -r '.sha256' .specify/memory/.constitution-template.json)  .specify/templates/constitution-template.md" | sha256sum -c -
```

### 4.1 `.specify/integrations/codex.manifest.json` (10/10 OK)

| File | Recorded & Computed SHA-256 | `sha256sum -c` |
| --- | --- | --- |
| `.agents/skills/speckit-analyze/SKILL.md` | `f9828d73a545500680c4f6f1e1eb8b0f9124578430128045170a8d7e388a944b` | OK |
| `.agents/skills/speckit-checklist/SKILL.md` | `6632a53c5ddbde330c7ca3a8d19459b4de866ea5296028c2178f7b4598243d78` | OK |
| `.agents/skills/speckit-clarify/SKILL.md` | `d3aa120d6b5d7718c4c6d792dd41bee66254bd4bb82f88f3067f1d1c4e9d2dc2` | OK |
| `.agents/skills/speckit-constitution/SKILL.md` | `01074220f2b4bb32a92b8ad23a688358bd5e3828e18871b21a32ff8db6753358` | OK |
| `.agents/skills/speckit-converge/SKILL.md` | `36bded5c2afe14cae77161ac2f1f42e6bedeb5fa2028e06dba541420b4b5508d` | OK |
| `.agents/skills/speckit-implement/SKILL.md` | `d113f4e09878a8a2e7f64b3852d698076a38394b8fc777b7426b1159c28e92fe` | OK |
| `.agents/skills/speckit-plan/SKILL.md` | `b3dca1c679a2452e8e3aa84c96b42fc5cee42e8b0cb3c30fa77a60ff83db6d4d` | OK |
| `.agents/skills/speckit-specify/SKILL.md` | `88d7fab201de66297f16b6c271a418a0f2c198d714456dfd707e623348ec47c1` | OK |
| `.agents/skills/speckit-tasks/SKILL.md` | `1ae03ee3aac56f19cac4cba8d51c672e4f50692f5a179f8fb65a035752e71592` | OK |
| `.agents/skills/speckit-taskstoissues/SKILL.md` | `542bf370046ecc2dbea0a539522e0628bee7a425b47b8afb0bd67ae274c01720` | OK |

### 4.2 `.specify/integrations/speckit.manifest.json` (12/12 OK)

| File | Recorded & Computed SHA-256 | `sha256sum -c` |
| --- | --- | --- |
| `.specify/.gitignore` | `8c908410d177a1ef3d0dee16d7ad55f2ac3333df3104c4d4adee1c9b82f1dbc1` | OK |
| `.specify/scripts/bash/check-prerequisites.sh` | `13be175548848bd84e96a90cf9be87665c2e68603b2eaa3e19187e7ca8b4fcb0` | OK |
| `.specify/scripts/bash/common.sh` | `fdfebd1274594eb3fbfccdf7968d5dd1243aaf244daf262d7c9d0c012c5d21a6` | OK |
| `.specify/scripts/bash/create-new-feature.sh` | `fe99ea8da184380056ce8512ca5d37f67fb499ee4234835c15dcf7c4fb75451c` | OK |
| `.specify/scripts/bash/resolve-template.sh` | `829e227096abc8bf0889889ec9f792f503ca5d395b7836a8a7eb739ee75214e7` | OK |
| `.specify/scripts/bash/setup-plan.sh` | `f417e1b8de7a48fa9d5fea3aabea8fe62149fa11c4b41b3103de06efe73dec8d` | OK |
| `.specify/scripts/bash/setup-tasks.sh` | `0350b2def158c4dc333cd888fc5a3b10785b3d5c2cf936f93e910242ea9d507d` | OK |
| `.specify/templates/checklist-template.md` | `70bbc48e884fab372ffb09e83e78ff983e28b69caebf8cd9964a02b6836683ac` | OK |
| `.specify/templates/constitution-template.md` | `ce7549540fa45543cca797a150201d868e64495fdff39dc38246fb17bd4024b3` | OK |
| `.specify/templates/plan-template.md` | `a828ad6206526574ab3fc99be6d0154588cb1c9774c5919d71b81ab5b2dbffa0` | OK |
| `.specify/templates/spec-template.md` | `3945437fc35cd30a5b2bf7beea680337c3516826d3efa5a6b92c4a7eca1ba28e` | OK |
| `.specify/templates/tasks-template.md` | `b0f527d41e546af0c31903e04f9b20965b6b497b573792198f663a64ce128863` | OK |

### 4.3 `.specify/memory/.constitution-template.json` (1/1 OK)

- `.specify/templates/constitution-template.md`: `ce7549540fa45543cca797a150201d868e64495fdff39dc38246fb17bd4024b3` — **OK**.

---

## 5. Version Gap (`v1.0.4` → `v1.5.0`) and Upgrade Recommendation

**Status**: Installed version `1.0.4` (2026-09-02) is **35 releases behind** latest `v1.5.0` (2026-12-09). **No upgrade is performed in this pull request.**

### What upgrading `v1.0.4` → `v1.5.0` would change

Material upstream changes across `v1.0.5`..`v1.5.0` relevant to this repository (verified from GitHub release notes):

1. **Feature-pointer guard (`v1.0.11`, `#4128`/`#4129`)**: Adds `SPECIFY_FEATURE_NO_PERSIST=1|true` support in `.specify/scripts/bash/common.sh`, preventing core scripts from writing `.specify/feature.json` on read when explicit `SPECIFY_FEATURE_DIRECTORY` is used. Directly addresses Audit Row #10.
2. **Script & template bugfixes**:
   - `v1.0.5` (`#4397`): Renames `setup-plan.sh` JSON feature-directory key from `SPECS_DIR` to `FEATURE_DIR`.
   - `v1.4.0` (`#5245`) & `v1.4.3` (`#5096`/`#5124`): Treats option-like feature descriptions literally in `create-new-feature.sh`.
   - `v1.4.6` (`#5608`): Substitutes `[DATE]` placeholders in `create-new-feature.sh` and `setup-plan.sh`.
   - `v1.4.7` (`#5594`): Emits UTF-8 from bash `feature.json` readers.
   - `v1.5.0` (`#5785`, `#5710`, `#5430`): Requires `spec.md` before generating a checklist, aborts plan setup if staged template cannot be read, and speeds up bash `json_escape`.
3. **Generated skills & governance clarity**:
   - `v1.0.6` (`#4431`/`#4432`): Clarifies `/constitution` Sync Impact Report as temporary review-only material.
   - `v1.0.7` (`#4507`): Bounds `speckit-clarify` planning deferral to implementation details.
   - `v1.0.9` (`#4621`): Clarifies `speckit-converge` assessment of completion claims.
   - `v1.4.2` (`#5456`, `#5458`): Adds version provenance to generated `SKILL.md` files and cites canonical field constraints in `speckit-tasks` / `speckit-analyze`.
4. **Security & filesystem policy (`v1.2.0` `#4934`, `v1.2.6` `#5176`, `v1.4.5` `#5543`)**: Persists `allow_symlinks` in `.specify/init-options.json` (default deny), rejects symlinked integration state, and routes shared-infrastructure writes through `FileHelper`.
5. **Bundled workflow refresh (`v1.0.5` `#4401`, `v1.4.1` `#5392`)**: Updates `.specify/workflows/speckit/workflow.yml` to `1.0.2`, removing unused `scope` input and adding explicit gate `verdict_input` inputs (`speckit_review_spec_verdict`, `speckit_review_plan_verdict`).
6. **Multi-agent dispatch & CLI introspection**:
   - `v1.0.9` (`#4481`) & `v1.0.10` (`#4612`): Improves `agy` CLI flags (`--model`, `--add-dir`, `--output-format json`).
   - `v1.4.0` (`#5249`): Maps `reasoning_effort` / `context_size` for Codex and Claude Code workflow dispatch.
   - `v1.1.1`–`v1.2.5`: Adds experimental read-only `specify mcp` server (`specify_version`, `specify_artifact_list`, `specify_artifact_info`, `specify_workflow_list`).
   - `v1.5.0` (`#5788`): Deprecates Windows PowerShell 5.1 (not used here; this repo uses `script: "sh"`).

### Recommendation for the Owner

Approve a dedicated follow-up PR to upgrade Spec Kit from `v1.0.4` to `v1.5.0` using the official manifest-aware path (`docs/upgrade.md:124-152`):

```bash
uvx --from git+https://github.com/github/spec-kit.git@v1.5.0 specify integration status
uvx --from git+https://github.com/github/spec-kit.git@v1.5.0 specify integration upgrade codex
```

Because all 22 manifest-tracked files are currently unmodified (`0` local edits), the manifest-aware upgrade will refresh `.specify/scripts/bash/`, `.specify/templates/`, `.agents/skills/speckit-*`, and manifests cleanly while leaving `.specify/memory/constitution.md` and `specs/` untouched (`docs/upgrade.md:112-122`).

---

## 6. `.specify/feature.json` Selection Mechanics and Guard

### How `.specify/scripts/bash/common.sh` selects the active feature

In `.specify/scripts/bash/common.sh:163-231`, `get_feature_paths()` resolves the active feature directory in strict priority order (`common.sh:180-208`):

1. **`SPECIFY_FEATURE_DIRECTORY` environment variable** (`common.sh:185-193`): If non-empty, normalized relative to `$repo_root`. **Side effect**: unless `--no-persist` was passed to `get_feature_paths`, line 192 calls `_persist_feature_json "$repo_root" "$SPECIFY_FEATURE_DIRECTORY"`, which writes `{"feature_directory":"..."}` to `.specify/feature.json` (`common.sh:135-161`).
2. **`.specify/feature.json` `"feature_directory"` key** (`common.sh:194-204`): If `SPECIFY_FEATURE_DIRECTORY` is unset and `.specify/feature.json` exists, `read_feature_json_feature_directory()` (`common.sh:95-129`, using `jq` → `python3` → `grep`/`sed`) reads the stored path and resolves it.
3. **Fail-closed error** (`common.sh:205-208`): If neither is present, exits non-zero with `ERROR: Feature directory not found`.

Additionally, `.specify/scripts/bash/create-new-feature.sh:369-370` always calls `_persist_feature_json "$REPO_ROOT" "$FEATURE_DIR"` on non-dry runs, and `check-prerequisites.sh:102-106` passes `--no-persist` **only** when `--paths-only` is specified. Normal runs of `check-prerequisites.sh` (without `--paths-only`), `setup-plan.sh:31`, and `setup-tasks.sh:26` all invoke `get_feature_paths` without `--no-persist`.

### Why a stale `.specify/feature.json` can silently select the wrong slice

- `.specify/.gitignore:6` intentionally ignores `feature.json` as machine-local state (`docs/overview/core.md:91`).
- As `docs/cheat-sheet.md:33` explicitly warns: *`".specify/feature.json — active feature; switching Git branches alone does not change it."`*
- Consequently, if an operator or agent runs `SPECIFY_FEATURE_DIRECTORY=specs/002-reproducible-runtime .specify/scripts/bash/check-prerequisites.sh --json`, `common.sh:192` writes `{"feature_directory":"specs/002-reproducible-runtime"}` to `.specify/feature.json`. If the operator later switches to a branch for slice `005` and invokes any Spec Kit script without `SPECIFY_FEATURE_DIRECTORY` set, `common.sh:194-200` silently reads the stale `specs/002-reproducible-runtime` pointer and operates on the wrong slice.
- Note also that setting `SPECIFY_FEATURE` alone does **not** select the feature directory (`common.sh:79-88`, `docs/overview/core.md:86`); only `SPECIFY_FEATURE_DIRECTORY` overrides `.specify/feature.json`.

### Documented guard using Spec Kit's own mechanisms

1. **On installed `v1.0.4` (today)**:
   - Pass `SPECIFY_FEATURE_DIRECTORY=specs/<slice>` explicitly in the command environment on **every** per-slice invocation (`docs/overview/core.md:85`, `AGENTS.md:44-50`, `.specify/memory/constitution.md:95-97`, `specs/README.md:9-16`).
   - Use `.specify/scripts/bash/check-prerequisites.sh --paths-only --json` for read-only path checks, because `--paths-only` invokes `get_feature_paths --no-persist` (`check-prerequisites.sh:102-103`) and never creates or mutates `.specify/feature.json`.
   - Do not run two feature-writing commands concurrently in the same checkout (`specs/README.md:16`), and remove any local `.specify/feature.json` if you want invocations without `SPECIFY_FEATURE_DIRECTORY` to fail closed.
2. **After upgrading to Spec Kit `>= v1.0.11` (recommended `v1.5.0`)**:
   - Combine `SPECIFY_FEATURE_DIRECTORY=specs/<slice>` with Spec Kit's native `SPECIFY_FEATURE_NO_PERSIST=1` (or `true`) (`docs/overview/core.md:87`, `docs/env-vars.md:29`), which stops every core script from writing `.specify/feature.json` at all.

---

## 7. `PIT-DEC-012` Multi-Agent Integration Analysis

### Repository evidence of agents calling Spec Kit directly

Inspected files:

- `AGENTS.md:75-76`: Prohibits copied tool-specific skill trees (*"Do not reintroduce copied tool-specific skill trees such as `.claude/skills`. Preserve the managed `.agents/skills/speckit-*` integration"*).
- `AGENTS.md:160-161`: Names the three agents in the repository's multi-tool workflow: **Agy** (Antigravity), **Claude Code**, and **Codex**.
- `CLAUDE.md`, `GEMINI.md`, `.claude/`, `.gemini/`, `.codex/`: **Absent** from the repository.
- `.agents/skills/speckit-*`: 10 Spec Kit skills currently managed by the `codex` integration.
- `.github/workflows/` (`ci.yml`, `mutation.yml`, `relentless-ci.yml`): Zero AI-agent Spec Kit invocations.
- `.specify/workflows/speckit/workflow.yml:22-27`: Lists `alquimia`, `claude`, `copilot`, `gemini`, `opencode` strictly as upstream's verbatim advisory `any:` compatibility hint (not repository-specific usage).
- `specs/002-reproducible-runtime/contracts/agent-guidance.md:13-14`, `specs/002-reproducible-runtime/evidence/agent-guidance.md:9,32-35`, `specs/audit/independent-review.md:4,29-35`: Confirm **Codex CLI**, **Claude Code**, and **Antigravity (Agy)** as the three agents invoking or reviewing Spec Kit artifacts in this repository. (`docs/decisions/README.md:60` mentions "Gemini Neon", which is a model name rather than Gemini CLI.)

### Upstream Spec Kit support and conflict matrix (`v1.0.4` and `v1.5.0`)

Verified via `uvx --from git+https://github.com/github/spec-kit.git@v1.0.4 specify integration list` and upstream `v1.0.4` / `main` source & docs:

| Agent | Repo Evidence | Upstream Key | Multi-Install Safe | Target Path Written by `specify integration install` | Audit Disposition |
| --- | --- | --- | --- | --- | --- |
| **Codex CLI** | `AGENTS.md:161`, `.specify/integration.json` | `codex` | `yes` | `.agents/skills/speckit-<cmd>/SKILL.md` | **Already installed (default)** — PASS |
| **Claude Code** | `AGENTS.md:161`, `specs/audit/independent-review.md:4` | `claude` | `yes` | `.claude/skills/speckit-<cmd>/SKILL.md` (`docs/integrations/claude.md:22`, `v1.0.4` `claude/__init__.py:42-55`) | **FAIL — NOT installed**: Directly conflicts with `AGENTS.md:75-76` and `PIT-DEC-012` boundary (`docs/decisions/README.md:131`), which prohibit `.claude/skills` copied skill trees. See Owner Question 1. |
| **Antigravity (Agy)** | `AGENTS.md:160`, `specs/audit/independent-review.md:4` | `agy` | **`no`** | `.agents/skills/speckit-<cmd>/SKILL.md` (`docs/integrations/agy.md:9,23-27`, `v1.0.4` `agy/__init__.py:31-44,105-128`) | **FAIL — NOT installed**: Not multi-install safe (`_install_commands.py:79-100` rejects install alongside `codex` without `--force`); writes the exact same 10 paths as `codex` with modified content (`_inject_hook_command_note`), breaking `codex.manifest.json` SHA-256 verification. Antigravity already loads `.agents/skills/speckit-*` directly. See Owner Question 2. |
| **Gemini CLI** | None (`GEMINI.md` / `.gemini/` absent; not in `AGENTS.md`) | `gemini` | `yes` | `.gemini/commands/speckit.<cmd>.toml` (`docs/integrations/gemini.md:22`) | **Not applicable — NOT installed**: No evidence Gemini CLI invokes Spec Kit directly in this repo. See Owner Question 3. |

Because both directly active additional agents (`claude` and `agy`) hit hard policy or multi-install-safety conflicts, **no new integration was installed** and `.specify/integration.json` remains cleanly at `["codex"]`.

---

## 8. Feature Slice Artifact Completeness (`specs/001` – `specs/005`)

Judged against the cheat-sheet SDD sequence (`docs/cheat-sheet.md:26-33,53-67`: `spec`, `clarifications`, `plan`, `checklists`, `tasks`, `analysis`, plus `implement`/`converge`). Note that `/speckit-analyze` is **read-only** (`docs/cheat-sheet.md:61`, `docs/reference/agentic-sdd.md:115`) and never creates a file by itself; projects optionally retain analysis receipts under `evidence/` or review gates.

| Slice | `spec.md` | Clarifications | `plan.md` (+ design docs) | `checklists/` | `tasks.md` | Analysis (`speckit-analyze`, read-only) | Missing / Open Artifacts |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `001-supported-trade-ingestion` | Present | Present (`spec.md:13`, `## Clarifications`) | Present (`plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/` 4 files) | `requirements.md` (`16/16` checked); `ingestion.md` (`0/39` unchecked, human-owned) | Present (`28/28` checked; convergence recorded in `tasks.md:229-266`) | Receipt present (`evidence/analysis.md`) | None missing; human-owned `checklists/ingestion.md` remains `0/39` unchecked. |
| `002-reproducible-runtime` | Present | Present (`spec.md:11`, `## Clarifications`) | Present (`plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/` 4 files) | `requirements.md` (`16/16` checked); `runtime.md` (`0/35` unchecked); `agent-guidance.md` (`0/4` unchecked) | Present (`113/118` checked; 5 unchecked: `AG006`, `AG007`, `CX004`–`CX006`) | No standalone `evidence/analysis.md`; analysis remediations & approval recorded in `evidence/verification.md:225,295` and `specs/audit/review-gate.md:116-120` | No standalone `evidence/analysis.md` file (recorded inline instead); 5 follow-up checklist tasks (`AG006`–`AG007`, `CX004`–`CX006`) remain unchecked; human-owned checklists `runtime.md` (`0/35`) and `agent-guidance.md` (`0/4`) remain unchecked. |
| `003-safe-observable-operation` | Present | Present (`spec.md:11`, `## Clarifications`) | Present (`plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/` 4 files) | `requirements.md` (`16/16` checked); `operational.md` (`0/21` unchecked, human-owned) | Present (`25/25` checked) | Receipt present (`evidence/analysis.md`) | None missing; human-owned `checklists/operational.md` remains `0/21` unchecked. |
| `004-truthful-detection-contract` | Present | **Missing `## Clarifications` section in `spec.md`**; clarification scan recorded separately in `evidence/clarification.md` (zero questions asked) and owner decisions `D1`–`D4` recorded in `decision-packet.md` | Present (`plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/` 8 files) | `requirements.md` (`16/16` checked); `domain-requirements.md` (`0/23` unchecked, human-owned) | Present (`19/38` checked; `19` unchecked, including gated `T015b`/`T019b`/`T027` and dropped `T030`) | Receipt present inside `evidence/implementation-validation.md:23-60` (no standalone `evidence/analysis.md`) | `spec.md` has no inline `## Clarifications` section (handled via `evidence/clarification.md` + `decision-packet.md`); no standalone `evidence/analysis.md`; `19/38` tasks unchecked; human-owned `checklists/domain-requirements.md` remains `0/23` unchecked. |
| `005-readme-promised-cli` | Present | Present (`spec.md:37`, `## Clarifications`, `PIT-DEC-006`) | **Missing** (`plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/` all absent on `main`; CLI plan is in draft PR `#262` per `PIT-DEC-004`/`PIT-DEC-007`) | `requirements.md` (`12/16` checked, 4 intentionally unchecked); **no custom domain checklist yet** | **Missing** (`tasks.md` absent on `main`) | **Missing** (pre-plan; not yet run) | On `main`: missing `plan.md` (plus design docs), custom domain checklist under `checklists/`, `tasks.md`, and `speckit-analyze` pass. |

*(Note: Ownership and disposition of the 122 unchecked human-owned domain checklist items across slices `001`–`004` — `39 + 35 + 4 + 21 + 23 = 122` — and adding `005-readme-promised-cli` to `specs/README.md` are tracked separately outside this configuration audit.)*

---

## 9. Defects Fixed, Recommendations, and Owner Questions

### Plain Defects Fixed in This PR

**None.** Every verifiable integrity invariant for installed Spec Kit `v1.0.4` passed cleanly:

- `10/10` SHA-256 hashes in `.specify/integrations/codex.manifest.json` matched `sha256sum -c`.
- `12/12` SHA-256 hashes in `.specify/integrations/speckit.manifest.json` matched `sha256sum -c`.
- `1/1` SHA-256 hash in `.specify/memory/.constitution-template.json` matched `.specify/templates/constitution-template.md`.
- `.specify/feature.json` is absent from the Git index and working tree, and `check-prerequisites.sh --paths-only` fails closed when `SPECIFY_FEATURE_DIRECTORY` is unset.
- All 6 scripts under `.specify/scripts/bash/` have mode `100755` and pass `bash -n`; all JSON and YAML files under `.specify/` parse cleanly.

### Recommendations

1. **Upgrade Spec Kit `v1.0.4` → `v1.5.0` in a dedicated PR** (closes Audit Rows #4, #10, and part of #21): gains `SPECIFY_FEATURE_NO_PERSIST=1`, `setup-plan.sh` `FEATURE_DIR` key fix, `[DATE]` substitution, checklist spec-existence validation, skill version provenance, symlink policy persistence, and `workflow.yml` `1.0.2`.
2. **Adopt `SPECIFY_FEATURE_NO_PERSIST=1` alongside `SPECIFY_FEATURE_DIRECTORY=...`** once upgraded to `>= v1.0.11`, eliminating accidental `.specify/feature.json` creation across multi-slice sessions.
3. **Keep prohibiting the bundled `speckit` workflow shortcut** (`specs/README.md:53`) unless replaced by a workflow that includes the mandatory `clarify`, `checklist`, `analyze`, and `converge` gates.

### Owner Questions

1. **Claude Code (`claude`) integration vs. `AGENTS.md` `.claude/skills` prohibition (`PIT-DEC-012`, Audit Row #33)**:
   Official `specify integration install claude` creates 10 managed files under `.claude/skills/speckit-*/SKILL.md`, which conflicts with `AGENTS.md:75-76` (*"Do not reintroduce copied tool-specific skill trees such as `.claude/skills`"*) and `PIT-DEC-012`'s boundary (`docs/decisions/README.md:131`). How should we resolve this conflict?
   - **Option A**: Amend `AGENTS.md` and `PIT-DEC-012` to permit a Spec Kit–managed `.claude/skills/speckit-*` tree (distinct from hand-copied global skills) and install `claude` via `specify integration install claude`.
   - **Option B**: Keep `.claude/skills` prohibited, do **not** install the `claude` integration, and update `PIT-DEC-012` to record that Claude Code consumes `.agents/skills/speckit-*` / `.specify/` directly rather than a separate Spec Kit integration manifest.
   Decided: keep the `.claude/skills` ban and install no `claude` Spec Kit integration (PIT-DEC-025)

2. **Antigravity (`agy`) integration vs. `codex` shared `.agents/skills/` collision (`PIT-DEC-012`, Audit Row #34)**:
   Upstream Spec Kit marks `agy` as **not multi-install safe** because both `codex` and `agy` own `.agents/skills/speckit-*/SKILL.md` with differing file content; installing `agy` alongside `codex` requires `--force` and breaks `codex.manifest.json` SHA-256 verification. Antigravity already discovers the existing `.agents/skills/speckit-*` skills directly. How should we proceed?
   - **Option A**: Keep `codex` as the sole owner of `.agents/skills/speckit-*`, do **not** install `agy`, and update `PIT-DEC-012` to document that Antigravity shares `.agents/skills/speckit-*` without a second manifest.
   - **Option B**: Switch the default integration from `codex` to `agy` (`specify integration switch agy`), accepting that Codex would then read `agy`-rendered skills in `.agents/skills/` rather than `codex`-rendered skills.
   Decided: install no further Spec Kit agent integration; Codex's integration remains the single owner of the shared skill files (PIT-DEC-025)

3. **Gemini CLI (`gemini`) integration (`PIT-DEC-012`, Audit Row #35)**:
   No repository file indicates Gemini CLI invokes Spec Kit directly (unlike Antigravity, which uses Gemini models). Should `gemini` remain uninstalled unless Gemini CLI is explicitly added to the repository workflow?
   - **Option A**: Leave `gemini` uninstalled until Gemini CLI directly invokes Spec Kit in this repository.
   - **Option B**: Install `gemini` (`specify integration install gemini`, `multi_install_safe = true`, writes `.gemini/commands/speckit.<command>.toml`).
   Decided: keep the Gemini CLI integration uninstalled (PIT-DEC-025)

4. **Spec Kit upgrade from `v1.0.4` to `v1.5.0` (Audit Rows #4, #10, #21)**:
   Should we open a separate PR to upgrade the repository's Spec Kit files from `v1.0.4` to `v1.5.0` via `specify integration upgrade codex` (picking up `SPECIFY_FEATURE_NO_PERSIST=1`, script fixes, and `workflow.yml` `1.0.2`)?
   Decided: upgrade Spec Kit from `1.0.4` to `1.5.0` for the existing Codex integration in its own pull request (PIT-DEC-024)

---

## Addendum (2026-12-15): Upgrade to Spec Kit `v1.5.0` (`PIT-DEC-024`, `PIT-DEC-025`, `#283`)

The original audit findings above (`2026-12-14`, baseline `bdae9ef`, installed `v1.0.4`) are preserved verbatim.

### Upgrade Executed

- **Date**: 2026-12-15
- **Authorizing decisions**: `PIT-DEC-024` (upgrade existing `codex` integration from `1.0.4` to `1.5.0` in its own pull request) and `PIT-DEC-025` (keep `.claude/skills` prohibited; install no further Spec Kit agent integration; `codex` remains sole owner of `.agents/skills/speckit-*`).
- **New installed Spec Kit version**: `1.5.0` (`.specify/integration.json`, `.specify/init-options.json`, `.specify/integrations/codex.manifest.json`, `.specify/integrations/speckit.manifest.json`).
- **Official commands run** (zero hand-edited or hand-copied managed files):
  ```bash
  uvx --from git+https://github.com/github/spec-kit.git@v1.5.0 specify integration status
  uvx --from git+https://github.com/github/spec-kit.git@v1.5.0 specify integration upgrade codex
  ```

### Audit Rows Closed and Remaining Open

| Audit Row(s) | Previous Verdict (2026-12-14) | Status After `v1.5.0` Upgrade (2026-12-15) | Evidence |
| --- | --- | --- | --- |
| **#4** (Spec Kit version freshness) | FAIL (`1.0.4`) | **CLOSED (PASS)** | `.specify/integration.json` and `.specify/init-options.json` now record `"1.5.0"`. |
| **#10** (`.specify/scripts/bash/common.sh` `SPECIFY_FEATURE_NO_PERSIST`) | FAIL | **CLOSED (PASS)** | `.specify/scripts/bash/common.sh` and `.specify/scripts/bash/create-new-feature.sh` now honor `SPECIFY_FEATURE_NO_PERSIST=1\|true` (upstream `v1.0.11`, `#4128`/`#4129`); verified live that `SPECIFY_FEATURE_NO_PERSIST=1 SPECIFY_FEATURE_DIRECTORY=specs/002-reproducible-runtime .specify/scripts/bash/check-prerequisites.sh --json` does not create `.specify/feature.json`. Documented in `AGENTS.md` and `specs/README.md`. |
| **#33, #34, #35** (`PIT-DEC-012` multi-agent integrations: `claude`, `agy`, `gemini`) | FAIL (#33, #34) / PASS (#35) | **CLOSED by `PIT-DEC-025`** | `.specify/integration.json` remains `installed_integrations: ["codex"]` only; no `.claude/`, `.gemini/`, or other agent directory was created; `.claude/skills` remains prohibited. |
| **#32** (`.agents/skills/speckit-taskstoissues/SKILL.md`) | PASS (`v1.0.4`) | **SUPERSEDED (Removed Upstream)** | Upstream `v1.3.0` (`#5053`) removed `taskstoissues` from core skills in favor of the optional `github` extension; `specify integration upgrade codex` removed the stale file cleanly (`codex.manifest.json` now tracks 9/9 skills). |
| **#21** (`.specify/workflows/speckit/workflow.yml`) | FAIL (`1.0.0`) | **REMAINS OPEN (Unchanged)** | `specify integration upgrade codex` refreshes only manifest-tracked integration and shared-infrastructure files (`codex.manifest.json`, `speckit.manifest.json`) and leaves bundled `.specify/workflows/speckit/workflow.yml` (`1.0.0`) and `.specify/workflows/workflow-registry.json` untouched. The repository continues to prohibit running the bundled workflow shortcut (`specs/README.md`). |

### Post-Upgrade Verification (2026-12-15)

- `uvx --from git+https://github.com/github/spec-kit.git@v1.5.0 specify integration status --json`: `"status": "ok"`, `default_integration: "codex"`, `installed_integrations: ["codex"]`, `missing_managed_files: 0`, `modified_managed_files: 0`, `invalid_manifest_paths: 0`, `unchecked_manifests: 0`.
- `sha256sum -c` against `.specify/integrations/codex.manifest.json`: **9/9 OK**.
- `sha256sum -c` against `.specify/integrations/speckit.manifest.json`: **13/13 OK** (includes new `.specify/scripts/bash/markdown_sections.py`).
- `sha256sum -c` against `.specify/memory/.constitution-template.json`: **1/1 OK** (`.specify/templates/constitution-template.md` hash `ce7549540fa45543cca797a150201d868e64495fdff39dc38246fb17bd4024b3` unchanged).
- `.specify/memory/constitution.md` (`9c93cf9a07c26913bd640d69dab472b7c3333c33879f179fb3796dc03d9b1705`) and all 106 other files under `specs/` verified byte-identical to pre-upgrade hashes.
- Syntax checks: `bash -n .specify/scripts/bash/*.sh` and `python3 -m py_compile .specify/scripts/bash/markdown_sections.py` passed.
- Gate binding adjustments for upstream `.specify/scripts/bash/markdown_sections.py` (SHA-256 locked in `.specify/integrations/speckit.manifest.json`):
  1. `pyproject.toml` (`[tool.black]`): added `extend-exclude = '''^/\.specify/scripts/bash/markdown_sections\.py$'''` so `black --check .` in `scripts/verify.py --profile static` does not require reformatting the upstream manifest-tracked helper (matching `quality/checks.json` and `.pre-commit-config.yaml`, which already scope Black to repository-owned Python roots).
  2. `tests/tooling/test_verify.py`: updated `_assert_all_tracked_files_covered` (backing `test_all_tracked_python_files_are_covered_by_vulture_scope` and `test_all_tracked_python_files_are_covered_by_complexipy_scope`) to skip only `.py` files whose path and SHA-256 digest match `.specify/integrations/speckit.manifest.json`. Any repository-owned or modified `.py` file outside the canonical Vulture/Complexipy scope continues to fail.

### Managed Files Added, Changed, or Removed (`v1.0.4` → `v1.5.0`)

| Change | File | Upstream Release Note Reason |
| --- | --- | --- |
| **Added** | `.specify/scripts/bash/markdown_sections.py` | Bounded Markdown `replace-section` helper engine for preset template composition (`v1.4.3` `#5462`, updated in `v1.4.6` `#5572`/`#5586`, `v1.4.8` `#5683`, `v1.4.9` `#5693`). |
| **Removed** | `.agents/skills/speckit-taskstoissues/SKILL.md` | Removed `taskstoissues` from core skills in favor of the optional `github` extension (`v1.3.0` `#5053`). |
| **Changed** | `.specify/.gitignore` | Ignores `integrations/packages/` and `integrations/packages.json` for catalog-installed external agent adapters (`v1.1.3` `#4862`). |
| **Changed** | `.specify/init-options.json` | Records upgraded `speckit_version` `"1.5.0"`. |
| **Changed** | `.specify/integration.json` | Records upgraded integration state `version` `"1.5.0"` (still `codex` only). |
| **Changed** | `.specify/integrations/codex.manifest.json` | Updated to `v1.5.0` with SHA-256 hashes for the 9 remaining core Codex skills. |
| **Changed** | `.specify/integrations/speckit.manifest.json` | Updated to `v1.5.0` with SHA-256 hashes for the 13 shared infrastructure files (including `markdown_sections.py`). |
| **Changed** | `.specify/scripts/bash/common.sh` | Adds `SPECIFY_FEATURE_NO_PERSIST` (`v1.0.11` `#4128`), `SPECKIT_PYTHON_EXECUTABLE` override (`v1.0.13` `#4445`), `replace-section` preset support (`v1.4.3` `#5462`), UTF-8 `feature.json` reads (`v1.4.7` `#5594`), and bash `json_escape` fast path (`v1.5.0` `#5430`). |
| **Changed** | `.specify/scripts/bash/check-prerequisites.sh` | Rejects an empty `plan.md` with an explicit error (`v1.2.1` `#4962`). |
| **Changed** | `.specify/scripts/bash/create-new-feature.sh` | Respects `SPECIFY_FEATURE_NO_PERSIST` (`v1.0.11` `#4129`), preserves Unicode feature names (`v1.1.0` `#4780`), keeps option-like descriptions literal (`v1.4.0` `#5245`, `v1.4.3` `#5096`/`#5124`), and substitutes `[DATE]` (`v1.4.6` `#5608`). |
| **Changed** | `.specify/scripts/bash/setup-plan.sh` | Renames JSON output key `SPECS_DIR` to `FEATURE_DIR` (`v1.0.5` `#4397`), rejects missing/empty plan templates (`v1.2.1` `#4962`, `v1.5.0` `#5710`), and substitutes `[DATE]` (`v1.4.6` `#5608`). |
| **Changed** | `.agents/skills/speckit-analyze/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), adds skill version provenance (`v1.4.2` `#5456`), and checks `data-model.md` constrained-field citations (`v1.4.2` `#5458`). |
| **Changed** | `.agents/skills/speckit-checklist/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), adds skill version provenance (`v1.4.2` `#5456`), and passes `--require-spec` before generating a checklist (`v1.5.0` `#5785`). |
| **Changed** | `.agents/skills/speckit-clarify/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), bounds planning deferral to implementation details (`v1.0.7` `#4507`), and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-constitution/SKILL.md` | Clarifies the Sync Impact Report is temporary review-only scratch material (`v1.0.6` `#4431`/`#4432`), reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-converge/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), clarifies that completion claims are not evidence (`v1.0.9` `#4621`), and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-implement/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`) and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-plan/SKILL.md` | Reads `FEATURE_DIR` from `setup-plan.sh --json` (`v1.0.5` `#4397`), reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-specify/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), starts `spec.md` from composed `resolve-template.sh` `TEMPLATE_CONTENT` (`v1.2.6` `#5187`), and adds skill version provenance (`v1.4.2` `#5456`). |
| **Changed** | `.agents/skills/speckit-tasks/SKILL.md` | Reports unreadable `.specify/extensions.yml` (`v1.0.6` `#4456`), adds skill version provenance (`v1.4.2` `#5456`), and requires canonical `data-model.md` `Entity.field` citations (`v1.0.5` `#4430`, `v1.4.2` `#5458`). |
