# Проверки кандидата

**Зачем.** Выполнять workflow checks в общем runner как команды, а не как отдельные vendor plugins. Демон сам собирает доказательство результата Candidate и не принимает сообщение исполнителя «готово» за успех проверки.

**Владеет.** Демон запускает команду и записывает CheckRun в Store. Контроллер применяет результат к Task и Gate по [automata.md](../automata.md). Config API отвечает за workflow.

**Вход.** Существующий `check_run_id` и неизменный `subject_key` {task, rev, gen, kind, base, tree, commit, payload_digest?}: Candidate для change либо замороженная база и объяснение no_change; принятая workflow revision из main/work-truth; список команд и project resource policy.

**Выход.** Результат исполнения с теми же `check_run_id` и `subject_key`, persisted by the check runner against the existing CheckRun {check_run_id, subject_key, check_id, attempt_n, status, exit_code, output_digest, reason, started_at, finished_at}; статусы queued, running, passed, failed, error, superseded.

**Статус проверки.** Target CheckRun schema. Локальный runner на Windows не требует отдельной учётной записи или сетевого jail; это выполняемый владельцем локальный процесс с доступом к обычному toolchain и сети. Приёмка runner — этап 5.

## Workflow schema и сообщения

Обязательная запись проверки задаёт полную команду, gate и artifact; если gate/artifact отсутствует, config API отвергает конфигурацию при её принятии. Runner не принимает и не меняет workflow schema, а исполняет только команду из принятой ревизии. Подстановок, в том числе `{crate}`, нет. Форма совпадает с [config.md](../config.md):

```toml
[checks.rust]
run = "cargo clippy -p eliot-core -- -D warnings"
gate = "merge"
artifact = "subject.commit"
exclusive = "cargo"
```

- Команда и её версия читаются из workflow, зафиксированного не в ветке исполнителя.
- Перед ревью изменения запускают только `accept_review`. Проверки `merge` обязательны и для одной Task на свежем main. На пакет назначают один набор проверок. При провале прогон прекращают: [пакет делят пополам, одиночную Task возвращают на доработку](../integrator.md#журнал-шагов). Для no_change и без ревью исходный набор полный. Ранее закреплённые проверки сохраняются.
- Commands run directly, with double quotes for argument grouping and no wall-clock TTL. For the same exclusive `cargo` target, waiting integration checks precede initial checks without interrupting a writer. A missing accepted revision, missing required CheckRun, or unsupported gate, shell syntax or exclusive resource blocks admission.
- Проверка привязана к неизменному `subject.commit`: для исходного изменения это коммит кандидата, для пакета — его подготовленная вершина, для no_change — зафиксированная база. Инфраструктурный повтор получает собственный CheckRun на том же диапазоне. Он не меняет объяснение no_change и его digest. Candidate и merge для no_change не создаются.
- Если workflow не задаёт ни одной обязательной check-команды, в evidence явно сохраняется этот пустой набор и его revision; синтетический passed CheckRun не создаётся. Такой change/no_change обязательно проходит review. Если команда задана, её отсутствие, пропуск или нулевой набор ожидаемых тестов остаются ошибкой, а не «пустым набором» workflow.
- Task verification and rebuild derive the required set from the accepted workflow revision. The current selector enumerates its checks and refuses unsupported commands. A new selector needs an accepted workflow contract before it can change that set.
- CheckRun действителен только для ключа {base, tree, workflow_revision, command_revision, environment}. Новый candidate/revision/gen делает старый результат superseded.
- До запуска Store связывает команду и диапазон с дайджестом окружения, включая временный каталог задания.
- An accepted `[checks.<id>]` can set `evidence = "cargo_tests"`. Both Task check phases then require exit code zero and a plain libtest summary on stdout with at least one passed test and zero failures. A compile-only, all-zero or missing summary leaves the Gate closed. The run receipt retains the positive count with its output digest. Use the standard libtest output, for example `cargo test -p eliot-core -- --color never`. With no evidence selector, the check uses its exit status and complete output.
- Перед ревью и при интеграции демон сам запускает команду в отдельном checkout замороженного коммита. Как и другие дочерние процессы, на Windows она работает в Job с завершением при закрытии, на Linux — в группе процессов. Stop, отмена и смена ревизии останавливают всё семейство.
- После выхода команды демон даёт потомкам и чтению вывода пять секунд, затем останавливает оставшиеся процессы. Сохраняет код выхода команды и очищенный вывод в `task-check-output/<job>.stdout` и `.stderr`.
- При перезапуске демон дочищает временный каталог и применяет уже записанный результат. Если результата нет, актуальная проверка возвращается в очередь на том же коммите, без ошибки Task, новой Attempt или повтора завершённых проверок.
- A CI CheckRun binds the repository, exact prepared outgoing OID, required check or status identity, accepted workflow revision and configured producer. The check writer records the evidence for the current subject. Local checks remain independently required.

## Инварианты и пределы

- passed выдаётся только после исполнения команды с выходом 0 и реальным выполнением требуемой проверки.
- skipped, 0 собранных тестов, пропуск из-за отсутствующей зависимости/ключа, таймаут, отсутствующий CheckRun (MISSING) и неполный вывод — error, не passed; gate остаётся закрытым.
- Новая ревизия Candidate/Workflow отменяет ненужный runner. Результат принимается только для уже существующего `check_run_id` с совпадающим `subject_key`; поздний или superseded ответ записывается как Event и не меняет CheckRun status, Task или Gate чужой ревизии.
- Изменения, ослабляющие тесты/CI/конфиг линтера вне разрешённого scope, отклоняются интегратором.
- При `exclusive = "cargo"` обе фазы используют общий target в каталоге данных, один на Git common-dir. Проверки и очистка берут одну блокировку. Пока проверка пишет в target, он занят. Плановая очистка выбирает свободные каталоги по возрасту (`auto_cleanup_after`). Без `exclusive` у каждого запуска свой target.
- В локальном режиме env runner явно собирается из разрешённых owner/toolchain значений, нужных для сборки и package restore; он не наследует ambient env демона и не получает forge credentials или Attempt credential. Процесс всё равно работает под текущим пользователем владельца, с доступом этого пользователя к файлам и native credentials; сетевой доступ не ограничивается. Поэтому проверка может обратиться в сеть и к ресурсам владельца, а same-user доступ не является песочницей от кода кандидата.
- У команды нет общего лимита времени. Если CPU, I/O и объём вывода не растут 30 минут, владелец получает одно уведомление; команда продолжает работать. Если stdout и stderr вместе превышают `check_output_max_mib` (по умолчанию 64 МиБ), демон останавливает семейство и сообщает об ошибке. Неполный вывод не даёт passed.

## Отказы

- Команда отсутствует, gate/artifact невалидны или workflow неподдержан: конфигурация отвергается до запуска.
- Ошибка запуска или пропуск: CheckRun error; обязательный gate не открывается.
- Изменился Candidate пока runner работает: runner отменяется и получает superseded; его поздний exit code не переиспользуется.
- Недостаточно места/прав/ресурсов либо потерян output digest: error, причина сохраняется в Event.

## Приёмка

- The accepted workflow supplies the required checks. A missing or unknown required run keeps the Gate closed.
- При замене демона во время проверки прежнее семейство завершается, проверка запускается повторно, а изменение вливается один раз.
- Новая ревизия/gen supersedes выполняющуюся проверку, а её поздний ответ не открывает gate.

**Зависит от.** [integrator.md](../integrator.md), [config.md](../config.md), [security.md](../security.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).
