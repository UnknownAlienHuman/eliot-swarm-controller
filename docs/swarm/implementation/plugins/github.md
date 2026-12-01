# GitHub forge adapter

**Зачем.** Дать интегратору ограниченный API для Git refs, pull requests, необязательных rulesets и внешних CI результатов. Swarm сам выполняет forge-вызовы в отдельном процессе; это уменьшает случайную передачу credential, но не изолирует от hostile same-user кода в локальном профиле.

**Владеет.** Выбранным способом GitHub-аутентификации в forge process, взаимодействием с GitHub REST/Git transport, опциональной ruleset admission и переводом CI check runs в CheckRun с source = ci.

**Вход.** Только команда интегратора: repository, ref, ожидаемый OID, новый OID или данные PR/check run. Запрос не содержит token/private key.

**Выход.** Подтверждённый remote OID/PR/CheckRun или структурированная ошибка с effect = none | applied | unknown.

**Статус проверки.** Официальная документация GitHub по installation token и REST rulesets сверена 2026-12-01; App token issuance, live ruleset и push поведение ещё не квалифицированы.

Локальная интеграция на одной машине по умолчанию не требует GitHub App или remote ruleset. При отсутствии ruleset Swarm всё ещё выполняет локальные проверки и fast-forward push с выбранной аутентификацией владельца; doctor явно сообщает, что защита remote `main` серверной политикой не доказана. Hardened deployment может потребовать App и проверенный ruleset.

## Схемы методов

- read_ruleset {repository, branch} → {bypass_actors, force_push, deletion, required_checks, observed_at}. Если выбран hardened-профиль с обязательным ruleset, readback проверяет все применимые правила и каждого bypass actor вместе с его режимом; правила с некорректным/неизвестным actor или ослаблением main не проходят. В локальном профиле отсутствие такого ruleset не блокирует публикацию и не считается доказательством серверной защиты.
- push_ref {repository, ref, expected_old_oid, new_oid} → {remote_oid}. Перед каждым retry сначала читается текущий remote OID.
- push_main {repository, expected_old_oid, new_oid} → {remote_oid}. Допускается только fast-forward к проверенному IntegrationStep.new_oid, построенному из принятого Candidate.
- ensure_pr {repository, head_ref, base_ref, candidate_oid, title, body} → существующий или созданный PR. Перед созданием ищется открытый PR по head branch, чтобы не создавать второй после потерянного ответа.
- read_check_runs {repository, candidate_oid} → CheckRun list, привязанный к этому OID, а не mutable branch name.
- issue_token {repository, requested_permissions} доступен только если владелец настроил GitHub App; вызывается из отдельного forge process. Private key и installation token не возвращаются в daemon Store, output, agent env или logs.

## Инварианты и границы

- GitHub installation token действует от имени выбранной App installation. API позволяет ограничить его repositories и permissions в запросе; если эти поля пропущены, token получает все соответствующие App installation repositories/permissions. Документация указывает срок действия в один час. Источник: [Generating an installation access token](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app).
- В локальном профиле forge process работает под учётной записью владельца. Если настроен App, private key/token использует только этот process и код агента не загружается в него; same-user OS principal всё ещё не является надёжной границей от hostile process. В hardened профиле forge process может работать под отдельной ОС-учёткой.
- Все Git-операции Swarm выполняются с собственным Git config; произвольные пользовательские/system hooks, filters, includes или credential helpers не наследуются. Источник credential выбирается явно; им может быть штатный credential manager владельца. Это правило для Git, который запускает Swarm, и не мешает агенту с shell-доступом вызвать свой Git или native credential manager.
- Push в ветку использует expected_old_oid lease. Push main — только fast-forward на проверенный OID. Swarm не делает force-push/delete; если remote ruleset не включён, другие процессы с полномочиями владельца могут нарушить это ограничение.
- Подтверждение merge — достижимость IntegrationStep.new_oid из целевого remote ref. После squash исходный Candidate.commit может не быть достижим. Результат CI применяется только к фактически проверенному OID и версии workflow; зелёный статус исходного коммита не доказывает успешность другого слитого дерева.
- Для API без idempotency key маркер/поиск перед повтором обязателен. Нельзя повторять внешний эффект при unknown без чтения remote state.
- Если выбран deployment, требующий remote ruleset (например, hardened/cloud policy), его readback перепроверяется при включении и по расписанию; отсутствующий/нечитаемый ruleset отключает только этот route. Это не условие для локальной Task или локальной интеграции.

## Отказы

- В hardened-профиле условия ruleset слабее требуемых или ответ GitHub неполон: forge configuration unsupported; соответствующий route disabled; merge не запускается. В локальном профиле пустой ruleset — информативное отсутствие remote защиты, а не общий отказ публикации.
- Lease mismatch означает remote ref изменился: состояние перечитывается, Candidate/review обновляются; force push не применяется автоматически.
- Потерянный ответ на push или PR create → effect unknown; адаптер сначала читает ref/PR по head branch. Ответ не принимается по exit code одного процесса.
- Недостаточная авторизация, rate limit и серверная ошибка возвращаются как структурированный класс/retry_after, если присутствует. Неизвестный текст не переводится в quota Hold.
- Ошибка чтения check runs — error, не passed; внешний CI status не заменяет обязательные локальные проверки.

## Внешние факты и статус

Официальная документация GitHub указывает, что installation token действует не более часа и может быть ограничен repositories/permissions в запросе ([token endpoint](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app)). REST ruleset schema задаёт actor types и `bypass_mode` (`always`, `pull_request`, `exempt`) ([REST Rules API](https://docs.github.com/en/rest/repos/rules?apiVersion=2026-03-10)); `exempt` исключает actor из правил и не создаёт bypass audit entry. Сверено 2026-12-01; token issuance и реальный ruleset ещё не квалифицированы запуском.

GitHub API для PR/check runs/rulesets — внешние changing APIs. Точные endpoint/schema version должны фиксироваться и сверяться при открытии этапа 5; поиск PR по head branch и поведение при нагрузке пока не проверены.

## Приёмка

- Локальный путь публикации проходит с обычной аутентификацией владельца без GitHub App и ruleset; doctor показывает, если remote `main` не защищён подтверждённой политикой.
- Если включён hardened-профиль, реальный App token ограничен ожидаемыми repositories/permissions и используется только forge process; readback показывает применимые bypass actor/mode и запрет force-push/delete. Утверждение о защите от same-user code допускается только после отдельной ОС-изоляции.
- Push после потерянного ответа завершается сверкой OID без второго эффекта; PR повторно использует PR по head branch.
- CheckRun source = ci сопоставлен с неизменным candidate_oid; отсутствие обязательного статуса не становится зелёным.

**Зависит от.** [integrator.md](../integrator.md), [security.md](../security.md), [checks.md](checks.md), [cloud-agents.md](cloud-agents.md), [automata.md](../automata.md).

**Этап.** [Этап 5: публикация и проверки](../../backlog.md#этап-5-публикация-и-проверки).

**Донор:** проверить текущую логику publication/remote lookup перед переносом, особенно поиск существующего PR и условный push: crates/eliot-daemon/src/publication.rs:826,1455; целевая схема выше определяет ожидаемый эффект, а не текущую реализацию.
