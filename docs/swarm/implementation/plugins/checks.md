# Проверки кандидата

**Зачем.** Выполнять workflow checks в общем runner как команды, а не как отдельные vendor plugins. Демон сам собирает доказательство результата Candidate и не принимает сообщение исполнителя «готово» за успех проверки.

**Владеет.** Workflow check schema, выводом обязательных проверок из Candidate, CheckRun lifecycle, изоляцией check process и результатом gate.

**Вход.** Зафиксированный Candidate {task, rev, gen, base, tree, commit, source}; workflow revision из main/work-truth; список команд и project resource policy.

**Выход.** CheckRun {candidate_key, check_id, attempt_n, status, exit_code, output_digest, reason, started_at, finished_at}; статусы queued, running, passed, failed, error, superseded.

**Статус проверки.** Target CheckRun schema; bounded output и сетевая изоляция вне Linux не квалифицированы. Приёмка runner — этап 5.

## Workflow schema и сообщения

Обязательная запись проверки задаёт команду, gate и artifact; если gate/artifact отсутствует, схема workflow отвергает конфигурацию. Пример целевого синтаксиса:

    [checks.rust]
    run = "cargo clippy -p {crate} -- -D warnings && cargo test -p {crate}"
    gate = "merge"
    artifact = "candidate"

- Команда и её версия читаются из workflow, зафиксированного не в ветке исполнителя.
- Интегратор вычисляет required checks из изменённых путей и правил workflow; список от агента может быть дополнительным входом, но не уменьшает обязательный набор.
- Каждая проверка запускается отдельным check runner процессом над неизменным snapshot Candidate.
- CheckRun действителен только для ключа {base, tree, workflow_revision, command_revision, environment}. Новый candidate/revision/gen делает старый результат superseded.
- CheckRun с source = ci относится к внешнему CI и candidate_oid; он не подменяет локальный обязательный CheckRun.

## Инварианты и пределы

- passed выдаётся только после исполнения команды с выходом 0 и реальным выполнением требуемой проверки.
- skipped, 0 собранных тестов, пропуск из-за отсутствующей зависимости/ключа, таймаут, отсутствующий CheckRun (MISSING) и потерянный результат (UNKNOWN) — error, не passed; gate остаётся закрытым.
- Новая ревизия Candidate/Workflow отменяет ненужный runner; запоздалый результат записывается как событие, но не меняет Task.
- Изменения, ослабляющие тесты/CI/конфиг линтера вне разрешённого scope, отклоняются интегратором.
- Mutable resources разных Workspaces изолированы: отдельный CARGO_TARGET_DIR, диапазон портов SWARM_PORT_BASE, временная тестовая база. Ресурс, который нельзя разделить, объявляется exclusive и проверяется по одному.
- Окружение runner очищается и получает только allowlist. Сетевой доступ ограничивается согласно ОС; пока вне Linux механизм не квалифицирован. Сами команды, запускаемые агентом внутри harness, этим runner не контролируются.
- Каждая команда имеет check_ttl и журналит исход. Численный предел stdout/stderr не определён этим контрактом; runner обязан иметь bounded output до включения в production, при превышении результат не может считаться passed без полного доказательства.

## Отказы

- Команда отсутствует, gate/artifact невалидны или workflow неподдержан: конфигурация отвергается до запуска.
- Ошибка запуска, пропуск или deadline: CheckRun error; обязательный gate не открывается.
- Изменился Candidate пока runner работает: runner отменяется и получает superseded; его поздний exit code не переиспользуется.
- Недостаточно места/прав/ресурсов либо потерян output digest: error, причина сохраняется в Event.
- Сетевой sandbox недоступен на ОС: check runner не выдаёт заявленную изоляцию; политика маршрута должна заблокировать выполнение либо явно ограничить риск, не включать сеть молча.

## Приёмка

- Required checks выводятся из изменений Candidate и workflow, а не из заявлений агента; пропущенная обязательная проверка даёт MISSING/UNKNOWN error.
- Один runner-процесс выполняет команду на frozen tree с отдельными временными ресурсами; внешняя настройка не влияет на workflow branch candidate.
- Новая ревизия/gen supersedes выполняющуюся проверку, а её поздний ответ не открывает gate.
- Сетевой периметр квалифицирован отдельно на каждой поддерживаемой ОС; check output bounded и отсутствие/обрезка нужных доказательств остаётся ошибкой.

**Зависит от.** [integrator.md](../integrator.md), [config.md](../config.md), [security.md](../security.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** сверить замороженную интеграцию, общий process runner, подготовку scratch worktree, git-write guard и resource isolation перед переносом: crates/eliot-daemon/src/{git_integration.rs,project_checks.rs,scripts/process.rs}; crates/eliot-store/src/lib.rs:5169. Эти вызовы — источники для извлечения, не обязательные целевые имена модулей.
