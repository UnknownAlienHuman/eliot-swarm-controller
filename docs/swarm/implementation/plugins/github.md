# GitHub forge adapter

**Зачем.** Дать интегратору ограниченный API для Git refs, pull requests, внешних CI результатов. Swarm сам выполняет forge-вызовы в отдельном процессе; это уменьшает случайную передачу credential, но не изолирует от hostile same-user кода в локальном профиле.

**Владеет.** GitHub CLI operations and exact PR and CI readback. The CheckRun owner persists CI evidence.

**Вход.** A scoped integration request with immutable repository/ref/OID and nonsecret credential selection. PR mutations also carry a committed operation marker, frozen Candidate snapshot, and complete frozen title and description derived from the outgoing commit.

**Выход.** Remote ref, PR or CI evidence, or a structured failure with effect = none | applied | unknown.

**Evidence.** Reviewed the GitHub.com REST API `2026-03-10` documentation on 2026-12-03. GitHub dates the API version to 2026-03-10. Live write permissions and lost replies still require qualification. [API versions](https://docs.github.com/en/rest/about-the-rest-api/api-versions#supported-api-versions).

Task publication uses the owner's Git login. PR and external CI use the configured GitHub CLI.

## Схемы методов

- push_ref {repository, ref, expected_old_oid, new_oid} → {remote_oid}. Перед каждым retry сначала читается текущий remote OID.
- push_main {repository, expected_old_oid, new_oid} → {remote_oid}. Допускается только fast-forward к проверенному IntegrationStep.new_oid, построенному из принятого Candidate.
- Before a sender starts, bind a unique open PR to the Task (`pr_action = adopt`) when both native repository IDs, the owned head ref from the published branch receipt, its exact outgoing OID and the configured base match. Preserve a known PR ID and number. Store the observed text digest and native identity without POST or PATCH. A PR from an earlier release may have no marker. Its receipt leaves the marker and snapshot fields empty. A recorded managed predecessor still follows the update contract.
- ensure_pr (`pr_action = create`) {repository_id, head_repo_id, head_ref, head_oid, base_ref, operation_marker, candidate_snapshot={task_id, rev, gen, base, tree, commit}, title, body} → PR receipt {repository_id, pr_id, number, head_repo_id, head_ref, observed_head_oid, base_repo_id, base_ref, observed_operation_marker, observed_snapshot_digest, text_digest}. Before the API call, IntegrationStep stores the marker, Candidate digest, exact outgoing OID, title and description. The body contains the description and the machine-readable `swarm-pr` marker with Candidate digest. Readback compares repository, head and base refs, exact head OID, marker, Candidate digest, title and complete body. The text digest binds the observed title and body into the receipt. Exactly one matching PR confirms the operation. Multiple exact matches remain ambiguous/unknown. A same-head PR with another snapshot or text is not treated as success and does not trigger a duplicate create.
- update_pr (`pr_action = update`) {repository_id, pr_id, head_repo_id, head_ref, head_oid, base_ref, expected_operation_marker, expected_snapshot_digest, operation_marker, candidate_snapshot={task_id, rev, gen, base, tree, commit}, title, body} → PR receipt of the same form. This is a separately journaled update of the located PR. The adapter checks its identity, repository/head/base, and expected marker/snapshot before writing. It sends the complete new title and body, then verifies their exact values, new marker/snapshot, and native PR id by readback. GitHub does not provide conditional-write/CAS semantics for this operation.
- Both operations recover PR text from the frozen squash commit or the ordered train ending at `IntegrationStep.new_oid`. The outgoing text and patch share the Betterleaks gate and receipt defined in [integrator.md](../integrator.md).
- Read [Check Runs](https://docs.github.com/en/rest/checks/runs?apiVersion=2026-03-10#list-check-runs-for-a-git-reference) or [commit statuses](https://docs.github.com/en/rest/commits/statuses?apiVersion=2026-03-10#list-commit-statuses-for-a-reference) for the exact prepared outgoing OID in the configured repository. Follow pagination as needed to resolve the required name/context and configured producer. Persist the matched result through the CheckRun owner. Pending, missing, ambiguous and unreadable results keep the Gate closed.

## Инварианты и границы

- The selected GitHub CLI repository and host are verified before PR operations.
- Push в ветку использует expected_old_oid lease. Push main — только fast-forward на проверенный OID. Swarm не делает force-push/delete main; для собственной рабочей ветки допустим только явно записанный force-with-lease на expected_old_oid по контракту интегратора.
- Подтверждение merge — достижимость IntegrationStep.new_oid из целевого remote ref. После squash исходный Candidate.commit может не быть достижим. Результат CI применяется только к фактически проверенному OID и версии workflow; зелёный статус исходного коммита не доказывает успешность другого слитого дерева.
- Для API без idempotency key marker/readback обязателен и относится к exact operation input; marker в теле объекта не становится native idempotency key. Нельзя повторять внешний эффект при unknown без чтения remote state. Readback also compares the complete frozen title/body. A current receipt retains a digest of that text so a later update can verify the exact prior state. Older journal receipts without that digest keep the legacy comparison against their prior marker-only managed body.

## Отказы

- A confirmed lease mismatch triggers ref readback and the Stage 4 rebuild path. The main sender always uses the ancestry proof and expected-old update.
- Потерянный ответ на push или PR create/update → effect unknown. Push сверяется по ожидаемому ref/OID; PR — по repository/head/base, outgoing OID, marker, frozen Candidate snapshot, exact title/body and native PR identity. An update also compares the previous receipt's text digest. A same-head PR with different marker, snapshot or text does not prove this operation. Legacy prior receipts without a text digest use the previous marker-only body comparison during recovery. Absence from search does not prove the effect did not happen while the request may still apply or readback is not authoritative. A process exit code alone is not a receipt.
- Недостаточная авторизация, rate limit и серверная ошибка возвращаются как структурированный класс/retry_after, если присутствует. Неизвестный текст не переводится в quota Hold.
- Ошибка чтения check runs — error, не passed; внешний CI status не заменяет обязательные локальные проверки.

## Внешние факты и статус

Схема [GitHub REST Pull Requests](https://docs.github.com/en/rest/pulls/pulls?apiVersion=2026-03-10) сверена 01.12.2026: create/update принимают body, read возвращает head/base и PR identity; expected marker/digest — проверки Swarm, не нативные CAS-поля GitHub.

Use the versioned [Pull Requests API](https://docs.github.com/en/rest/pulls/pulls?apiVersion=2026-03-10) for journaled adoption, create, update and readback. After a sender starts, only the exact mutation receipt can confirm publication.

## Приёмка

- Push после потерянного ответа завершается сверкой OID без второго эффекта. Потерянный ответ PR create/update закрывается только точным readback по repository/head/base/operation marker/frozen candidate snapshot и сохранением native PR identity; same-head PR с другим snapshot не считается успехом и не создаёт дубликат.
- The required CI receipt names the exact prepared outgoing OID and configured producer. Missing evidence keeps the Gate closed.

**Зависит от.** [integrator.md](../integrator.md), [security.md](../security.md), [checks.md](checks.md), [cloud-agents.md](cloud-agents.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** The [Task sender](../../../../crates/eliot-daemon/src/git_actions/task_publication.rs#L116) creates publication text, [frozen_publication_text](../../../../crates/eliot-daemon/src/git_actions/task_publication/stack.rs#L88) reads the frozen squash messages, [read_task_pr](../../../../crates/eliot-daemon/src/git_actions/task_publication/forge.rs#L327) checks exact PR text and [send_task_pr](../../../../crates/eliot-daemon/src/git_actions/task_publication/forge.rs#L594) sends title and body. [integration_pr_plan](../../../../crates/eliot-store/src/task_integration/forge.rs#L110) freezes the text and [begin_integration_forge](../../../../crates/eliot-store/src/task_integration/forge.rs#L143) journals it before the effect. [scan_integration_range](../../../../crates/eliot-daemon/src/router/task_publication.rs#L1016) and [with_publication_text](../../../../crates/eliot-daemon/src/git_integration/secret_scan.rs#L125) bind publication text to the outgoing scan. The existing Task sender uses expected-old Git updates and the Task worker owns network readback. Adoption admission and receipt checks: `crates/eliot-daemon/src/router/task_publication/forge.rs:643`, `crates/eliot-store/src/task_integration/forge.rs:675`. Reviewed PR #2483 on 2026-12-14. Its head had advanced since the incident.
