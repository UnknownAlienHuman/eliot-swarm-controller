# GitHub forge adapter

**Зачем.** Дать интегратору ограниченный API для Git refs, pull requests, необязательных rulesets и внешних CI результатов. Swarm сам выполняет forge-вызовы в отдельном процессе; это уменьшает случайную передачу credential, но не изолирует от hostile same-user кода в локальном профиле.

**Владеет.** Выбранным способом GitHub-аутентификации в forge process, взаимодействием с GitHub REST/Git transport, опциональной ruleset admission и переводом CI check runs в CheckRun с source = ci.

**Вход.** Только команда интегратора: immutable repository/ref/OID scope, IntegrationStep operation marker и frozen Candidate snapshot для PR/check run. Запрос не содержит token/private key.

**Выход.** Подтверждённый remote OID/PR/CheckRun или структурированная ошибка с effect = none | applied | unknown.

**Статус проверки.** Официальная документация GitHub по installation token и REST rulesets сверена 2026-12-01; App token issuance, live ruleset и push поведение ещё не квалифицированы.

Локальная интеграция на одной машине по умолчанию не требует GitHub App или remote ruleset. При отсутствии ruleset Swarm всё ещё выполняет локальные проверки и fast-forward push с выбранной аутентификацией владельца; doctor явно сообщает, что защита remote `main` серверной политикой не доказана. Hardened deployment может потребовать App и проверенный ruleset.

## Схемы методов

- read_ruleset {repository, branch} → {bypass_actors, force_push, deletion, required_checks, observed_at}. Если выбран hardened-профиль с обязательным ruleset, readback проверяет все применимые правила и каждого bypass actor вместе с его режимом; правила с некорректным/неизвестным actor или ослаблением main не проходят. В локальном профиле отсутствие такого ruleset не блокирует публикацию и не считается доказательством серверной защиты.
- push_ref {repository, ref, expected_old_oid, new_oid} → {remote_oid}. Перед каждым retry сначала читается текущий remote OID.
- push_main {repository, expected_old_oid, new_oid} → {remote_oid}. Допускается только fast-forward к проверенному IntegrationStep.new_oid, построенному из принятого Candidate.
- ensure_pr (`pr_action = create`) {repository_id, head_repo_id, head_ref, head_oid, base_ref, operation_marker, candidate_snapshot={task_id, rev, gen, base, tree, commit}, title, body} → PR receipt {repository_id, pr_id, number, head_repo_id, head_ref, observed_head_oid, base_repo_id, base_ref, observed_operation_marker, observed_snapshot_digest}. До вызова IntegrationStep сохраняет marker и snapshot digest; marker вместе с digest включается в machine-readable участок body. Readback сопоставляет exact repository id, head repository/ref/OID, base repository/ref, marker и snapshot digest. Ровно один совпавший PR подтверждает эту операцию; несколько точных совпадений дают ambiguous/unknown. PR с тем же head/base, но другим marker/snapshot, не считается её результатом и не приводит к созданию второго PR.
- update_pr (`pr_action = update`) {repository_id, pr_id, head_repo_id, head_ref, head_oid, base_ref, expected_operation_marker, expected_snapshot_digest, operation_marker, candidate_snapshot={task_id, rev, gen, base, tree, commit}, title, body} → PR receipt той же формы. Это отдельный явно записанный шаг для обновления найденного PR, не побочный результат ensure_pr. Adapter до вызова сверяет заданный PR, repository/head/base и expected_operation_marker/expected_snapshot_digest; несовпадение даёт отказ без записи. После вызова он подтверждает новый marker/snapshot и native PR id чтением; GitHub API не объявляется условной записью или CAS.
- read_check_runs {repository, candidate_oid} → CheckRun list, привязанный к этому OID, а не mutable branch name.
- issue_token {repository, requested_permissions} доступен только если владелец настроил GitHub App; вызывается из отдельного forge process. Private key и installation token не возвращаются в daemon Store, output, agent env или logs.

## Инварианты и границы

- GitHub installation token действует от имени выбранной App installation. API позволяет ограничить его repositories и permissions в запросе; если эти поля пропущены, token получает все соответствующие App installation repositories/permissions. Документация указывает срок действия в один час. Источник: [Generating an installation access token](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app).
- В локальном профиле forge process работает под учётной записью владельца. Если настроен App, private key/token использует только этот process и код агента не загружается в него; same-user OS principal всё ещё не является надёжной границей от hostile process. В hardened профиле forge process может работать под отдельной ОС-учёткой.
- Все Git-операции Swarm выполняются с собственным Git config; произвольные пользовательские/system hooks, filters, includes или credential helpers не наследуются. Источник credential выбирается явно; им может быть штатный credential manager владельца. Это правило для Git, который запускает Swarm, и не мешает агенту с shell-доступом вызвать свой Git или native credential manager.
- Push в ветку использует expected_old_oid lease. Push main — только fast-forward на проверенный OID. Swarm не делает force-push/delete main; для собственной рабочей ветки допустим только явно записанный force-with-lease на expected_old_oid по контракту интегратора; если remote ruleset не включён, другие процессы с полномочиями владельца могут нарушить это ограничение.
- Подтверждение merge — достижимость IntegrationStep.new_oid из целевого remote ref. После squash исходный Candidate.commit может не быть достижим. Результат CI применяется только к фактически проверенному OID и версии workflow; зелёный статус исходного коммита не доказывает успешность другого слитого дерева.
- Для API без idempotency key marker/readback обязателен и относится к exact operation input; marker в теле объекта не становится native idempotency key. Нельзя повторять внешний эффект при unknown без чтения remote state.
- Если выбран deployment, требующий remote ruleset (например, hardened/cloud policy), его readback перепроверяется при включении и по расписанию; отсутствующий/нечитаемый ruleset отключает только этот route. Это не условие для локальной Task или локальной интеграции.

## Отказы

- В hardened-профиле условия ruleset слабее требуемых или ответ GitHub неполон: forge configuration unsupported; соответствующий route disabled; merge не запускается. В локальном профиле пустой ruleset — информативное отсутствие remote защиты, а не общий отказ публикации.
- Lease mismatch означает remote ref изменился: состояние перечитывается, Candidate/review обновляются; force push не применяется автоматически.
- Потерянный ответ на push или PR create/update → effect unknown. Push сверяется по ожидаемому ref/OID; PR — по repository/head/base и marker плюс frozen candidate snapshot, а receipt сохраняет native PR identity. Один и тот же head branch недостаточен: существующий PR с другой marker/snapshot не доказывает эту операцию. Отсутствие результата поиска не доказывает отсутствие эффекта, пока исходный запрос может выполняться или поиск не даёт авторитетного readback. Ответ не принимается по exit code одного процесса.
- Недостаточная авторизация, rate limit и серверная ошибка возвращаются как структурированный класс/retry_after, если присутствует. Неизвестный текст не переводится в quota Hold.
- Ошибка чтения check runs — error, не passed; внешний CI status не заменяет обязательные локальные проверки.

## Внешние факты и статус

Официальная документация GitHub указывает, что installation token действует не более часа и может быть ограничен repositories/permissions в запросе ([token endpoint](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)). REST ruleset schema задаёт actor types и `bypass_mode` (`always`, `pull_request`, `exempt`) ([REST Rules API](https://docs.github.com/en/rest/repos/rules?apiVersion=2026-03-10)); `exempt` исключает actor из правил и не создаёт bypass audit entry. Сверено 2026-12-01; token issuance и реальный ruleset ещё не квалифицированы запуском.

Схема [GitHub REST Pull Requests](https://docs.github.com/en/rest/pulls/pulls?apiVersion=2026-03-10) сверена 01.12.2026: create/update принимают body, read возвращает head/base и PR identity; expected marker/digest — проверки Swarm, не нативные CAS-поля GitHub.

GitHub API для PR/check runs/rulesets — внешние changing APIs. Точные endpoint/schema version должны фиксироваться и сверяться при открытии этапа 5; exact lookup по repository/head/base/marker/snapshot, readback create/update и их поведение при нагрузке ещё не квалифицированы.

## Приёмка

- Локальный путь публикации проходит с обычной аутентификацией владельца без GitHub App и ruleset; doctor показывает, если remote `main` не защищён подтверждённой политикой.
- Если включён hardened-профиль, реальный App token ограничен ожидаемыми repositories/permissions и используется только forge process; readback показывает применимые bypass actor/mode и запрет force-push/delete. Утверждение о защите от same-user code допускается только после отдельной ОС-изоляции.
- Push после потерянного ответа завершается сверкой OID без второго эффекта. Потерянный ответ PR create/update закрывается только точным readback по repository/head/base/operation marker/frozen candidate snapshot и сохранением native PR identity; same-head PR с другим snapshot не считается успехом и не создаёт дубликат.
- CheckRun source = ci сопоставлен с неизменным candidate_oid; отсутствие обязательного статуса не становится зелёным.

**Зависит от.** [integrator.md](../integrator.md), [security.md](../security.md), [checks.md](checks.md), [cloud-agents.md](cloud-agents.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** проверить текущую логику publication/remote lookup перед переносом, особенно поиск существующего PR и условный push: crates/eliot-daemon/src/publication.rs:826,1455; целевая схема выше определяет ожидаемый эффект, а не текущую реализацию.
