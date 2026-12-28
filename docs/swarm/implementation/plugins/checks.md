# Проверки кандидата

**Зачем.** Выполнять workflow checks в общем runner как команды, а не как отдельные vendor plugins. Демон сам собирает доказательство результата Candidate и не принимает сообщение исполнителя «готово» за успех проверки.

**Владеет.** Runner исполняет отдельный процесс проверки и собирает evidence. The check runner owns CheckRun writes through Store. Task verification uses that writer from Stage 3, and the Stage 4 integrator uses it for integration checks. Task controller/reducer применяет результат к Task и Gate по [automata.md](../automata.md). Config API принимает и ревизует workflow schema; runner получает только уже принятую конфигурацию. Уровень изоляции процесса выбирается профилем запуска; локальный режим не обещает изоляцию от кода кандидата.

**Вход.** Существующий `check_run_id` и неизменный `subject_key` {task, rev, gen, kind, base, tree, commit, payload_digest?}: Candidate для change либо замороженная база и объяснение no_change; принятая workflow revision из main/work-truth; список команд и project resource policy.

**Выход.** Результат исполнения с теми же `check_run_id` и `subject_key`, persisted by the check runner against the existing CheckRun {check_run_id, subject_key, check_id, attempt_n, status, exit_code, output_digest, reason, started_at, finished_at}; статусы queued, running, passed, failed, error, superseded.

**Статус проверки.** Target CheckRun schema. Локальный runner на Windows не требует отдельной учётной записи или сетевого jail; это выполняемый владельцем локальный процесс с доступом к обычному toolchain и сети. Hardened runner — отдельный профиль, его механизмы на Windows и других ОС ещё не квалифицированы. Приёмка runner — этап 5.

## Workflow schema и сообщения

Обязательная запись проверки задаёт полную команду, gate и artifact; если gate/artifact отсутствует, config API отвергает конфигурацию при её принятии. Runner не принимает и не меняет workflow schema, а исполняет только команду из принятой ревизии. Подстановок, в том числе `{crate}`, нет. Форма совпадает с [config.md](../config.md):

```toml
[checks.rust]
run = "cargo clippy -p eliot-core -- -D warnings"
gate = "merge"
artifact = "subject.commit"
```

- Команда и её версия читаются из workflow, зафиксированного не в ветке исполнителя.
- For a reviewed change, freeze and pass the `accept_review` commands before review. Defer `merge` commands to integration, even for a single change on current main. A prepared train runs the full required set once on its frozen range. No-change and unreviewed submissions keep the full initial set. Retain previously frozen runs. Never treat an empty initial set as a passed merge check.
- Commands run directly, with double quotes for argument grouping and no wall-clock TTL. For the same exclusive `cargo` target, waiting integration checks precede initial checks without interrupting a writer or its recovery. A missing accepted revision, missing required CheckRun, or unsupported gate, shell syntax or exclusive resource blocks admission.
- Исполнение всегда привязано к неизменному `subject.commit`: для change это Candidate.commit, для no_change — зафиксированный base_oid из Task.result. Объяснение/evidence no_change сохраняется неизменяемым вместе с его digest и намерением проверки. CheckRun.subject_key — значение этих полей, а не ссылка на ReviewSubject. После обязательных проверок controller строит ReviewSubject с конкретными итоговыми CheckRun refs и назначает независимое review. Инфраструктурный повтор получает собственный `check_run_id` на том же subject_key и не меняет исходное объяснение. Candidate и merge для no_change не создаются.
- Если workflow не задаёт ни одной обязательной check-команды, в evidence явно сохраняется этот пустой набор и его revision; синтетический passed CheckRun не создаётся. Такой change/no_change обязательно проходит review. Если команда задана, её отсутствие, пропуск или нулевой набор ожидаемых тестов остаются ошибкой, а не «пустым набором» workflow.
- Task verification and rebuild derive the required set from the accepted workflow revision. The current selector enumerates its checks and refuses unsupported commands. A new selector needs an accepted workflow contract before it can change that set.
- Каждая проверка запускается отдельным check runner процессом над неизменным snapshot `subject.commit` (для no_change — frozen base_oid). В локальном режиме процесс работает под текущим пользователем владельца; сборка и тесты могут запускать код кандидата с правами этого пользователя.
- CheckRun действителен только для ключа {base, tree, workflow_revision, command_revision, environment}. Новый candidate/revision/gen делает старый результат superseded.
- The runner hashes the same allowlisted environment snapshot it gives the local process. The Store
  records that binding before execution. A project check may be named `secret_scan`. Its derived ID and decoded policy command distinguish it from a scanner.
- The first Task scan records the original operation, frozen range and process receipt before launch. Publication text gets a fresh process receipt on that CheckRun only after the range scanner drains. Journal framing is unchanged.
- Recovery reads the original CheckRun. Unknown custody keeps the block and the Owner wait. Proven exit without a result leaves the local Candidate in `infra:secret_scan`. Only an explicit `task.infra_fixed` (scanner unavailable) or `task.resume` (finding) reserves a retry for the exact local result. Replaying the Owner operation reuses that reservation. A clean retry resumes checking. Forge and legacy scans without process proof remain fenced.
- An accepted `[checks.<id>]` can set `evidence = "cargo_tests"`. Both Task check phases then require exit code zero and a plain libtest summary on stdout with at least one passed test and zero failures. A compile-only, all-zero or missing summary leaves the Gate closed. The run receipt retains the positive count with its output digest. Use the standard libtest output, for example `cargo test -p eliot-core -- --color never`. With no evidence selector, the check uses its exit status and complete output.
- Both Task phases use a disposable checkout of the frozen commit and a per-run temporary directory. The daemon commits the worker birth before releasing the command. Bootstrap I/O never holds Task control admission. The worker owns the Windows Job or leads the Linux process group and seals the verified exit and output evidence for that run, subject and job. A finite deadline already bound to the run stays with the worker; restart does not reset it.
- The five-second cleanup grace starts at command exit, never while the command is running. It covers both output drainage and remaining descendants, even if a descendant holds stdout or stderr open. At expiry the worker stops the remaining processes through the Job or process group and finishes draining the pipes within the cleanup bound. Cleanup does not replace the command’s exit code or output. The worker must confirm family closure before sealing the result, and the exclusive Cargo slot stays reserved until closure is proven.
- Recovery waits for family closure before accepting the result once. Missing, incomplete or foreign evidence enters infrastructure recovery on the same frozen subject after cleanup. Retain passing evidence and prior receipts. Uncertain custody permits readback only. Stop, Cancel and supersession terminate the recorded family; stale evidence cannot advance the Task. Older inline receipts still use interrupted-check recovery. Before rolling back to a daemon without detached checks on this platform, settle every armed check in Store.
- A CI CheckRun binds the repository, exact prepared outgoing OID, required check or status identity, accepted workflow revision and configured producer. The check writer records the evidence for the current subject. Local checks remain independently required.

## Инварианты и пределы

- passed выдаётся только после исполнения команды с выходом 0 и реальным выполнением требуемой проверки.
- skipped, 0 собранных тестов, пропуск из-за отсутствующей зависимости/ключа, таймаут, отсутствующий CheckRun (MISSING) и потерянный результат (UNKNOWN) — error, не passed; gate остаётся закрытым.
- Новая ревизия Candidate/Workflow отменяет ненужный runner. Результат принимается только для уже существующего `check_run_id` с совпадающим `subject_key`; поздний или superseded ответ записывается как Event и не меняет CheckRun status, Task или Gate чужой ревизии.
- Изменения, ослабляющие тесты/CI/конфиг линтера вне разрешённого scope, отклоняются интегратором.
- A check with `exclusive = "cargo"` uses one Cargo target under the data directory, keyed by the repository's canonical Git common directory. Both phases serialize use and cleanup of that target. A retained CheckRun writer keeps the cache reserved through restart. Cleanup evicts a quiescent target above 24 GiB of logical size before reuse or at settlement. Other checks use a per-run Cargo target. Диапазон портов SWARM_PORT_BASE и временная тестовая база изолированы по Workspace.
- В локальном режиме env runner явно собирается из разрешённых owner/toolchain значений, нужных для сборки и package restore; он не наследует ambient env демона и не получает forge credentials или Attempt credential. Процесс всё равно работает под текущим пользователем владельца, с доступом этого пользователя к файлам и native credentials; сетевой доступ не ограничивается. Поэтому проверка может обратиться в сеть и к ресурсам владельца, а same-user доступ не является песочницей от кода кандидата.
- Hardened-профиль может задать очищенное окружение, отдельного низкопривилегированного пользователя и сетевую политику. Если такой профиль включён, но ОС не может применить его, check получает error и не считается passed. Сами команды, запускаемые агентом внутри harness, check runner не контролирует.
- Каждая команда журналит исход и работает без wall-clock TTL: процесс идёт до выхода, отмены или потери authority. Прогресс (CPU/IO и рост вывода) наблюдает детектор stall; тишина дольше 30 минут один раз отражается в ожидании владельца, процесс продолжает работать. Суммарный очищенный stdout+stderr ограничен check_output_max_mib (по умолчанию 64 МиБ): поток пишется в ограниченный артефакт с digest, в оперативной памяти остаётся хвост до 16 КиБ на поток. При превышении runner завершает семейство процессов и выдаёт error/output_limit; усечённый вывод не становится полным доказательством. Потеря/ошибка записи артефакта тоже error, а не passed. Это явный предел первой реализации, его можно изменить в workflow.

## Отказы

- Команда отсутствует, gate/artifact невалидны или workflow неподдержан: конфигурация отвергается до запуска.
- Ошибка запуска или пропуск: CheckRun error; обязательный gate не открывается.
- Изменился Candidate пока runner работает: runner отменяется и получает superseded; его поздний exit code не переиспользуется.
- Недостаточно места/прав/ресурсов либо потерян output digest: error, причина сохраняется в Event.
- Hardened-профиль или его обязательная сетевая политика недоступны на ОС: CheckRun error. Локальный профиль продолжает работать с сетью и правами владельца, явно показывая этот уровень доверия.

## Приёмка

- The accepted workflow supplies the required checks. A missing or unknown required run keeps the Gate closed.
- Один runner-процесс выполняет команду на immutable `subject.commit` с отдельными временными ресурсами; внешняя настройка не влияет на workflow branch candidate. Его результат связан с существующими `check_run_id` и `subject_key`; поздний ответ не меняет CheckRun, Task или Gate чужой ревизии. Для локального профиля показаны явно собранный env без ambient daemon/forge/Attempt credentials, права текущего владельца и доступная ему сеть.
- Новая ревизия/gen supersedes выполняющуюся проверку, а её поздний ответ не открывает gate.
- Если выбран hardened-профиль, сетевой периметр квалифицирован отдельно на каждой поддерживаемой ОС; check output bounded и отсутствие/обрезка нужных доказательств остаётся ошибкой. Локальный профиль не заявляет сетевую изоляцию.

**Зависит от.** [integrator.md](../integrator.md), [config.md](../config.md), [security.md](../security.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** [Task verification](../../../../crates/eliot-daemon/src/router/task_records.rs) and [integration rebuild](../../../../crates/eliot-daemon/src/router/task_publication.rs) share the [frozen checkout and CheckRun adapter](../../../../crates/eliot-daemon/src/router/task_checks.rs) and [CheckRun writer](../../../../crates/eliot-store/src/check_runs.rs). The [scanner driver](../../../../crates/eliot-daemon/src/router/task_records/secret_scan.rs) uses the [first-start receipt](../../../../crates/eliot-store/src/check_runs.rs#L1302) and the [rollback reader check](../../../../crates/eliot-daemon/src/update_backup.rs#L2145) protects retained writers. The [local check process runner](../../../../crates/eliot-daemon/src/scripts/process.rs) also executes Task checks and [local integration policy checks](../../../../crates/eliot-daemon/src/git_integration.rs). Local integration retains its private index and command receipt.
