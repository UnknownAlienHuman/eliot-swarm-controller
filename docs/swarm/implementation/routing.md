# Маршруты, провайдеры, квоты и Hold

> Целевой контракт v2.6, уточнён 01.12.2026. [Конфигурация](config.md), [runtime](runtime.md), [автоматы](automata.md).

**Зачем.** Отказ провайдера имеет один путь обработки без тихой смены аккаунта или повторного неизвестного эффекта.

**Владеет.** Scheduler выбирает Route; harness supervisor пишет Hold; общая таблица eliot-core классифицирует ошибки. Route — (харнесс, модель, аккаунт), не отдельная сущность жизненного цикла.

**Вход.** error {class, retry_after, structured, effect}, структурированные события лимитов, результаты проб, конфигурация маршрутов и ёмкости аккаунтов.

**Выход.** Hold и события provider_hold/hold_lifted; выбранный разрешённый маршрут либо отказ claim с причиной.

**Инварианты.** Текстовая ошибка даёт provider_hint, не Hold; effect=unknown сначала сверяется; fallback только из списка, явно разрешённого владельцем; квота unknown не равна нулю или отсутствию ограничений.

**Зависит от.** [runtime.md](runtime.md), [config.md](config.md), [task-controller.md](task-controller.md), контракты [плагинов](plugins/README.md).

**Статус.** Нативные возможности сверяются по версии плагина. Текстовые шаблоны хрупки; пределы и частота проб — стартовая политика.

Донор: `crates/eliot-core/src/routing.rs`, `crates/eliot-store/src/provider_holds.rs`, классификаторы адаптеров; текущие зависимости — [code-map.toml](../code-map.toml).

## Ошибка и исход эффекта

| Причина | Реакция |
| --- | --- |
| Структурированный лимит, 5xx, временная сеть | Ограниченный backoff на том же route; разрешённый fallback только после установления исхода эффекта |
| Авторизация или неверный запрос | Явный Hold/предусловие; смена провайдера не маскирует ошибку |
| process_died | Supervisor проверяет смерть и возможность resume того же Attempt |
| Низкое качество результата | Детектор и разбор задачи, не автоматический provider fallback |
| Только текстовый намёк на лимит | Stop provider_hint/Event с источником; без автоматического Hold, смены route или остановки Task |

Классы причины и effect (none, applied, unknown) независимы. Никакой retry_after не делает unknown безопасным для повтора. Structured=true означает код/поле нативного протокола, а не распознанную фразу. Повтор и счётчик попыток принадлежат routing; SDK и runtime не создают независимые циклы retry. Backoff использует исходный Retry-After и jitter в пределах бюджета.

## Ёмкость и выбор

Лимит задаётся **на аккаунт**, общий для всех его routes: max_live и reserve владельца. Claim атомарно резервирует слот из max_live − reserve. Два route одного account не удваивают лимит; конфликтующие значения конфигурации отклоняются. В лимит входят starting/running и не подтверждённые как завершённые remote-сессии; квота процесса и квота сессии провайдера не смешиваются.

При разрешении Route Store выдаёт `route_binding = {route_id, routes_rev, harness, verified_version, model, account_id, process_profile_id, process_profile_rev}`. `routes_rev` — provenance принятой ревизии routes.toml, а не глобальная проверка на равенство: binding остаётся действительным после правки другого Route, если выбранные route/profile identity и разрешение fallback сохранились. Account capacity и Hold — живая политика, они повторно проверяются перед запуском или resume. Attempt сохраняет binding при создании; route-bound Gate `claim`/`replace_executor` сохраняет тот же binding. Artifact/review/merge Gate не зависят от routes_rev.

Local parked освобождает слот процесса после подтверждённой остановки. Remote parked/waiting_input/orphan учитывается, пока провайдер реально держит сессию. Отзыв gen или отмена Task сами по себе слот не освобождают. Reserve не используется автоматическим fallback.

Fallback задаётся списком route id, без циклов и неизвестных id. Указание владельцем route другого account в этом списке уже разрешает его использование; повторного ручного вопроса нет, если gate replace_executor=auto. Необъявленные аккаунты и их credentials не перебираются. Проверенный структурированный Hold и доступный fallback дают `fallback_available`: controller сохраняет Stop route_unavailable и пакет передачи, подтверждает остановку прежнего писателя, сверяет route_binding с текущими routes и повторно проверяет явное членство fallback. Несвязанное изменение routes.toml не требует нового owner approval; если выбранный route/profile identity изменён/удалён или fallback отозван, старый binding/Gate не даёт права на запуск и выбор пересчитывается до эффекта. Инфраструктурный отказ не требует платного LLM-разбора. Низкое качество и ложное «готово» требуют analysis Verdict по [automata.md](automata.md).

Resume того же Attempt разрешён лишь для той же совместимой native session и неизменного `route_binding`, включая harness/version, model, account и ProcessProfile. Уже running Attempt продолжает на закреплённой identity; само изменение конфигурации его не отменяет. Перед новым launch или resume текущая конфигурация должна разрешать тот же binding, а live Hold, account capacity/reserve, бюджет, scope и owner stop проверяются заново. Если тот же route id теперь указывает на иной account, harness/version, model или ProcessProfile, не перепривязывать старый Attempt: resume/launch отклоняется с причиной конфигурации маршрута, а продолжение требует нового bounded Attempt по текущему разрешённому маршруту. Unknown внешнего эффекта или неподтверждённый старый писатель запрещают fallback до сверки.

Классификация native/external route — самостоятельная capability, не поле результата квот. Настроенный API key/proxy должен продолжать работать при quota.read=unsupported; native auth Hold применяется только к действительно native login. Переход этапа 0 и конкретные маркеры — [backlog.md](../backlog.md).

## Hold и квота

Hold имеет route, reason (quota, cooldown, breaker, auth, version), until при наличии, исходный сигнал и версию харнесса. Структурированный сигнал провайдера меняет Hold в Store; текст не создаёт ложного значения квоты. Swarm не читает токены из файлов входа или keyring для квотного HTTP-запроса. Неподдерживаемый quota.read возвращает unsupported/unknown.

До квалификации событий адаптера отсутствие значения квоты не блокирует обычную работу и не означает бесконечную ёмкость: max_live и наблюдаемые ошибки продолжают действовать. Пробы Hold без until используют тот же харнесс не чаще probe_min; успех снимает только проверенную причину. Auth требует исправленного входа, version — квалифицированной версии; эти причины не снимаются общим ping. Если безопасной дешёвой пробы нет, Hold ждёт владельца.

Модель и effort меняются только разрешённой командой/workflow с записью в Attempt. Local-модель — обычный route с account=local и подтверждённой doctor доступностью.

## Приёмка

Сценарии [5, 11, 18, 20](scenarios.md): текст «429» не создаёт Hold; структурированный лимит создаёт; unknown не отправляется на другой маршрут; два маршрута одного аккаунта соблюдают общий предел; orphan продолжает занимать фактический слот; повтор resume не списывает новый Attempt.
