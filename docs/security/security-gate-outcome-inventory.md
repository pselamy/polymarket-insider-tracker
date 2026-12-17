# Security-gate outcome inventory

Snapshot: current `main` at `fc348132791501cb9dca47d7301168144d29fc57`; [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129) head `e677332c4b8e52aef0d77767ce6ead484bc787ae`, [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) head `90cb7b0fd39b0d05f249c388f1b956b6ec2c8145`. Compare the changed-file diffs at those heads, not branch names. #281 says 11 and 55 files; the live diffs contain 11 and **65** respectively. All 76 file entries are below, including the renamed #129 test. Counts are outcome rows, not files: one file can carry several outcomes; overlapping implementations are counted separately as independently reviewable proposals.

Categories: **D** = delivered on main (citation is to the current file and line, not a claim of identical implementation); **N** = retained by [#249](https://github.com/pselamy/polymarket-insider-tracker/issues/249); **R** = retired within the exact decision boundary; **O** = needs owner decision. O is not approval for closure. Historical review/receipt artifacts are evidence of proposed work, not new approvals or proof of current operation. Existing main functionality does not prove a stronger proposal.

[PIT-DEC-010](../decisions/README.md#pit-dec-010--retire-246250-git-source-binding-and-native-report-recovery-outcomes) says: “explicitly retire the undelivered Git object/blob source-binding and native report-recovery outcomes” and “Retires only the Git source-binding and native report-recovery outcomes of `#246`/`#250`”. Those outcomes and their supporting tests/evidence remain retired under PIT-DEC-010. [PIT-DEC-031](../decisions/README.md#pit-dec-031--retire-the-remaining-security-gate-inventory-decisions) retires the 33 previously owner-decision rows. [PIT-DEC-011](../decisions/README.md#pit-dec-011--close-obsolete-pr-129-and-pr-137-after-completing-their-outcome-inventory) requires accounting before closure.

## PR #129

| Changed file | Distinct outcome | Mapping |
| --- | --- | --- |
| `.github/workflows/ci.yml` | Blocking hosted secret scan and full Git checkout | D: `.github/workflows/relentless-ci.yml:38`, `:55`, `:60` |
| `.gitleaks.toml` | Namespaced credentials and benign hash/path controls | N: #249 |
| `.gitleaks.toml` | Probe-only span redaction, same-line preservation and placeholder-specific exceptions | R: PIT-DEC-031 |
| `scripts/secret_scan.py` | Tree and post-cutover history secret scan with failure on findings | D: `quality/security_gate.py:29`, `:38`; earlier history is deliberately outside this gate |
| `scripts/secret_scan.py` | Fallback probe without installed gitleaks, including whole available history and exit contract | R: PIT-DEC-031 |
| `scripts/verify.py` | Expose a secret scan in local verification | D: `quality/checks.json:84`, `quality/security_main.py:8` (Relentless profile, not the static profile) |
| `tests/tooling/test_ci_workflow.py` | Verify required blocking CI job wiring | D: `.github/workflows/relentless-ci.yml:60` |
| `tests/tooling/test_gate_negatives.py → tests/tooling/test_gate_probes.py` | Seeded secret negative probe and clean control | D: `tests/quality/test_security_gate.py:232` |
| `tests/tooling/test_policy_snapshot.py` | Track blocking secret job in CI policy snapshot | R: PIT-DEC-031 |
| `tests/tooling/test_secret_branches.py` | Native and fallback scanner branches, errors and report handling | R: PIT-DEC-031 |
| `tests/tooling/test_secret_branches.py` | Missing or malformed native report fails | D: `quality/security_reports.py:13` |
| `tests/tooling/test_secret_fallback.py` | Fallback seeded findings, clean controls, error propagation, history and credential patterns | R: PIT-DEC-031 |
| `tests/tooling/test_secret_redaction.py` | Namespaced credential and benign hash/path controls | N: #249 |
| `tests/tooling/test_secret_redaction.py` | Span redaction, same-line credentials and placeholder/production URL controls | R: PIT-DEC-031 |
| `tests/tooling/test_verify.py` | Verification profile membership, command and help for secret scan | R: PIT-DEC-031 |

## PR #137

`specs/002-reproducible-runtime/` is abbreviated below as `slice/`. Documentation rows refer to their added outcomes, not existing unrelated content.

| Changed file | Distinct outcome | Mapping |
| --- | --- | --- |
| `scripts/__init__.py` | Package initialization without execution or service side effects | R: PIT-DEC-031 |
| `scripts/_secret_git.py` | Direct native types and complete commit/tree/blob OIDs are all verified. | R: source binding / native report recovery |
| `scripts/_secret_identity.py` | Frozen source declarations and restricted identities confer no approval authority. | R: source binding / native report recovery |
| `scripts/_secret_json.py` | Bounded strict JSON decoding without input excerpts in errors. | R: source binding / native report recovery |
| `scripts/_secret_models.py` | Restricted native metadata. These values confer no scan or approval authority. | R: source binding / native report recovery |
| `scripts/_secret_process.py` | Bounded native Git transport. A chosen executable/store is not authentication. | R: source binding / native report recovery |
| `scripts/_secret_report.py` | Pure report validation only. No filesystem, scanner, policy or approval authority. | R: source binding / native report recovery |
| `scripts/_secret_schema.py` | Qualified native8.30.1 schema. Text remains restricted identity data. | R: source binding / native report recovery |
| `scripts/_secret_source.py` | Join exact native metadata to complete committed bytes, without approving it. | R: source binding / native report recovery |
| `scripts/_secret_tree.py` | Strict parsing of complete, already hashed native SHA1 tree bytes. | R: source binding / native report recovery |
| `slice/checklists/requirements.md` | Author checklist for proposed native policy | R: PIT-DEC-031 |
| `slice/checklists/security-policy.md` | Security policy requirements quality — human reviewer owned | R: PIT-DEC-031 |
| `slice/contracts/native-completion-correction.md` | Native completion correction for review | R: PIT-DEC-031 |
| `slice/contracts/native-secret-policy.md` | Native secret evidence and proposed acceptance contract | R: PIT-DEC-031 |
| `slice/contracts/native-source-binding.md` | Exact committed-source binding (SEC005 preparation) | R: source binding / native report recovery |
| `slice/contracts/native-worker-readiness.md` | Native worker preparation and readiness | R: PIT-DEC-031 |
| `slice/contracts/security-amendment-proposal.md` | Exact governance amendment proposal R1 | R: PIT-DEC-031 |
| `slice/data-model.md` | Proposed native finding and source-binding data models | R: PIT-DEC-031 |
| `slice/evidence/security-policy/README.md` | Security policy intake evidence | R: PIT-DEC-031 |
| `slice/evidence/security-policy/managed-analysis.md` | Specification Analysis Report | R: source binding / native report recovery |
| `slice/evidence/security-policy/native-correction-plan-analysis.md` | Specification Analysis Report — native completion correction | R: source binding / native report recovery |
| `slice/evidence/security-policy/native-files-review.md` | Independent adversarial review — NC003 native file/detector completion | R: source binding / native report recovery |
| `slice/evidence/security-policy/parser-correction-review.md` | Independent parser correction review | R: source binding / native report recovery |
| `slice/evidence/security-policy/parser-preparation.md` | Pure parser preparation checkpoint | R: source binding / native report recovery |
| `slice/evidence/security-policy/polymarket-secrets-adjudication.json` | Historical proposed finding adjudications | R: PIT-DEC-031 |
| `slice/evidence/security-policy/polymarket-secrets-scan-receipt.json` | Historical scan receipt and findings | R: PIT-DEC-031 |
| `slice/evidence/security-policy/polymarket-security-direction-approval.json` | Historical preparation-direction receipt | R: PIT-DEC-031 |
| `slice/evidence/security-policy/polymarket-security-exit-qualification.json` | Scanner exit qualification evidence | R: source binding / native report recovery |
| `slice/evidence/security-policy/polymarket-security-policy-decision.md` | Secret scanner: policy decision for preserved history | R: PIT-DEC-031 |
| `slice/evidence/security-policy/polymarket-security-policy-review.md` | Independent security decision review | R: PIT-DEC-031 |
| `slice/evidence/security-policy/research/security-donor-research.md` | PR129 donor reconciliation — managed Phase0 research | R: PIT-DEC-031 |
| `slice/evidence/security-policy/research/security-native-coordinate-controls.json` | Synthetic native-coordinate controls | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/security-native-coordinate-edge-controls.json` | Synthetic coordinate edge controls | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/security-native-multiline-order-control.json` | Synthetic multiline coordinate order controls | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/security-native-research.md` | Native Gitleaks report and disposition boundary | R: PIT-DEC-031 |
| `slice/evidence/security-policy/research/security-trust-research.md` | Trusted historical-finding approval boundary — Phase 0 research | R: PIT-DEC-031 |
| `slice/evidence/security-policy/research/source-binding/bounds-results.json` | Source resolution bounds measurements | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/source-binding/native-hash-results.json` | Native Git object hash measurements | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/source-binding/probe-results.json` | Source resolution probe results | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/source-binding/research.md` | SEC005 source-resolution Phase0 research | R: source binding / native report recovery |
| `slice/evidence/security-policy/research/worker/research.md` | SEC006 native-worker Phase0 research | R: PIT-DEC-031 |
| `slice/evidence/security-policy/research/worker/root-asset-measurements.json` | Worker release asset measurements | R: PIT-DEC-031 |
| `slice/evidence/security-policy/source-binding-preparation.md` | SEC005 initial source-binding preparation | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-final-review.md` | SEC005 exact-artifact byte-guard re-review | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-first-correction-review.md` | SEC005 first correction adversarial review | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-initial-review.md` | SEC005 initial exact-source adversarial review | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-plan-analysis.md` | Specification Analysis Report | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-second-correction-review.md` | SEC005 second correction adversarial review | R: source binding / native report recovery |
| `slice/evidence/security-policy/source-verification.md` | Source-binding and parser correction checkpoint | R: source binding / native report recovery |
| `slice/evidence/security-policy/worker-readiness-analysis.md` | Specification Analysis Report — SEC006 native-worker readiness | R: PIT-DEC-031 |
| `slice/plan.md` | Native policy preparation and implementation plan | R: PIT-DEC-031 |
| `slice/quickstart.md` | Native parser and source-binding validation instructions | R: PIT-DEC-031 |
| `slice/research.md` | Native security research references | R: PIT-DEC-031 |
| `slice/spec.md` | Proposed native security story and requirements | R: PIT-DEC-031 |
| `slice/tasks.md` | Native security preparation and worker tasks | R: PIT-DEC-031 |
| `specs/audit/gap-register.md` | Proposed native secret policy gap | R: PIT-DEC-031 |
| `tests/tooling/secret_source_fixtures.py` | Owned, disposable native Git objects; no network, hooks or user configuration. | R: source binding / native report recovery |
| `tests/tooling/test_secret_git.py` | The intentionally unguarded positive control fetches from an owned local bare repository. | R: source binding / native report recovery |
| `tests/tooling/test_secret_identity.py` | Restricted canonical identity is exact data, not an approval decision. | R: source binding / native report recovery |
| `tests/tooling/test_secret_process.py` | Real child processes exercise caps, deadlines, exits and environment isolation. | R: source binding / native report recovery |
| `tests/tooling/test_secret_report.py` | Pure native evidence parsing; no finding acceptance or authenticated scan claim. | R: source binding / native report recovery |
| `tests/tooling/test_secret_schema.py` | Deliberately hostile runtime input; production callers use the enum. | R: source binding / native report recovery |
| `tests/tooling/test_secret_source.py` | A finding binds only to its complete exact committed regular-file bytes. | R: source binding / native report recovery |
| `tests/tooling/test_secret_source_boundaries.py` | Adversarial nominal models and primitive subclasses cannot change source meaning. | R: source binding / native report recovery |
| `tests/tooling/test_secret_tree.py` | Canonical raw trees are parsed completely, without native normalization. | R: source binding / native report recovery |

## Counts and disposition

Outcome rows: delivered **6**, retained **2**, retired **72**, needs owner decision **0** (total **80**). These are inventory units, not evidence that all proposed controls are already satisfied. PIT-DEC-031 retires the 33 previously unresolved rows; tracker cleanup and closure of PRs #129 and #137 remain deferred to the supervisor under PIT-DEC-011.

The retained #249 negative controls were delivered in PR #357 (`5d2944b`); see `tests/quality/test_security_gate.py`.
