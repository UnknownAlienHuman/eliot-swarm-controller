# GitHub forge adapter

**Зачем.** Дать интегратору ограниченный API для Git refs, pull requests, rulesets и внешних CI результатов. Ни CLI агента, ни runtime исполнителя forge credentials не получают.

**Владеет.** GitHub App installation token на один repository, взаимодействием с GitHub REST/Git transport, ruleset admission и переводом CI check runs в CheckRun с source = ci.

**Вход.** Только команда интегратора: repository, ref, ожидаемый OID, новый OID или данные PR/check run. Запрос не содержит token/private key.

**Выход.** Подтверждённый remote OID/PR/CheckRun или структурированная ошибка с effect = none | applied | unknown.

**Статус проверки.** Документация token сверена 2026-12-01; App token issuance, live ruleset и push поведение ещё не квалифицированы.

## Схемы методов

- read_ruleset {repository, branch} → {bypass_actors, force_push, deletion, required_checks, observed_at}. Для main приемлем только ruleset, где обход разрешён App Swarm, а force-push и deletion запрещены всем.
- push_ref {repository, ref, expected_old_oid, new_oid} → {remote_oid}. Перед каждым retry сначала читается текущий remote OID.
- push_main {repository, expected_old_oid, new_oid} → {remote_oid}. Допускается только fast-forward к уже принятому Candidate OID.
- ensure_pr {repository, head_ref, base_ref, candidate_oid, title, body} → существующий или созданный PR. Перед созданием ищется открытый PR по head branch, чтобы не создавать второй после потерянного ответа.
- read_check_runs {repository, candidate_oid} → CheckRun list, привязанный к этому OID, а не mutable branch name.
- issue_token {repository, requested_permissions} выполняется отдельным forge-push процессом. Private key читается только им; token не возвращается в daemon Store, output, agent env или logs.

## Инварианты и границы

- Installation token ограничен одним App installation/repository и живёт не более часа по документации GitHub. Настройка прав меньше минимального требуемого набора.
- Только отдельная ОС учётная запись forge-push читает private key и держит краткоживущий token. Интегратор отправляет OID/ref как запрос и токен не получает.
- Push в ветку использует expected_old_oid lease. Push main — fast-forward на проверенный OID; direct push агента, force-push и удаление main запрещены ruleset.
- Подтверждение merge — достижимость Candidate OID из origin/main. Результат CI применяется только к тому же candidate_oid и версии workflow.
- Для API без idempotency key маркер/поиск перед повтором обязателен. Нельзя повторять внешний эффект при unknown без чтения remote state.
- Для cloud agent route правила main перепроверяются при включении адаптера и ежедневно. Отсутствующий/нечитаемый ruleset выключает cloud route ([cloud-agents.md](cloud-agents.md)).

## Отказы

- Условия ruleset слабее требуемых или ответ GitHub неполон: forge configuration unsupported; cloud route disabled; merge не запускается.
- Lease mismatch означает remote ref изменился: состояние перечитывается, Candidate/review обновляются; force push не применяется автоматически.
- Потерянный ответ на push или PR create → effect unknown; адаптер сначала читает ref/PR по head branch. Ответ не принимается по exit code одного процесса.
- Недостаточная авторизация, rate limit и серверная ошибка возвращаются как структурированный класс/retry_after, если присутствует. Неизвестный текст не переводится в quota Hold.
- Ошибка чтения check runs — error, не passed; внешний CI status не заменяет обязательные локальные проверки.

## Внешние факты и статус

Документация GitHub указывает installation access token с ограничением на installation/repository и максимальным сроком один час: https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app, сверено 2026-12-01; token issuance и реальный repository ruleset ещё не квалифицированы запуском.

GitHub API для PR/check runs/rulesets — внешние changing APIs. Точные endpoint/schema version должны фиксироваться и сверяться при открытии этапа 5; поиск PR по head branch и поведение при нагрузке пока не проверены.

## Приёмка

- На настоящем GitHub token можно выдать только forge-push процессу; агентский token не проходит push в main.
- Ruleset readback доказывает App Swarm как единственного bypass actor и запрет force-push/delete.
- Push после потерянного ответа завершается сверкой OID без второго эффекта; PR повторно использует PR по head branch.
- CheckRun source = ci сопоставлен с неизменным candidate_oid; отсутствие обязательного статуса не становится зелёным.

**Зависит от.** [integrator.md](../integrator.md), [security.md](../security.md), [checks.md](checks.md), [cloud-agents.md](cloud-agents.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** проверить текущую логику publication/remote lookup перед переносом, особенно поиск существующего PR и условный push: crates/eliot-daemon/src/publication.rs:826,1455; целевая схема выше определяет ожидаемый эффект, а не текущую реализацию.
