# Маршруты, провайдеры, квоты и Hold

> Целевой контракт v2.6, уточнён 01.12.2026. [Конфигурация](config.md), [runtime](runtime.md), [автоматы](automata.md).

**Зачем.** Отказ провайдера имеет один путь обработки без тихой смены аккаунта или повторного неизвестного эффекта.

**Владеет.** Scheduler выбирает Route; harness supervisor пишет Hold; общая таблица eliot-core классифицирует ошибки. Route — (харнесс, модель, аккаунт), не отдельная сущность жизненного цикла.

**Вход.** error {class, retry_after, structured, effect}, структурированные события лимитов, результаты проб, конфигурация маршрутов и ёмкости аккаунтов.

**Выход.** Hold и события provider_hold/hold_lifted; выбранный разрешённый маршрут либо отказ claim с причиной.

**Инварианты.** Текстовая ошибка даёт provider_hint, не Hold; Hold, который может снять проба, не ждёт владельца; effect=unknown сначала сверяется; fallback только из списка, явно разрешённого владельцем; квота unknown не равна нулю или отсутствию ограничений.

**Зависит от.** [runtime.md](runtime.md), [config.md](config.md), [task-controller.md](task-controller.md), контракты [плагинов](plugins/README.md).

**Статус.** Нативные возможности сверяются по версии плагина. Текстовые шаблоны хрупки; пределы и частота проб — стартовая политика.

Донор: `crates/eliot-core/src/routing.rs` и `api/harness.rs` (ConfigureSupport); `crates/eliot-store/src/capacity.rs`, `provider_holds.rs`, `admission.rs`, `config_overlay.rs`, `dispatch.rs`, `resolution.rs`; `crates/eliot-daemon/src/router/command_verbs.rs` и `resolution.rs`; configure/proof в `plugins/codex/src/host.rs`, `plugins/muse/src/host.rs`, `plugins/opencode/src/host.rs`, `plugins/antigravity/src/session.rs`. Точные символы и вызывающие — [code-map.toml](../code-map.toml).

## Ошибка и исход эффекта

| Причина | Реакция |
| --- | --- |
| Квота, 429, сбой провайдера, недоступная модель | Сохранить причину и область Hold. После сверки исхода и custody проверить следующий разрешённый route. |
| auth_required | Проверить разрешённый fallback. Если подходящих routes нет, назвать провайдера и действие для входа. |
| Неверный запрос | Явный отказ с предусловием для исправления запроса. |
| process_died | Supervisor проверяет смерть и возможность resume того же Attempt |
| Низкое качество результата | Детектор и разбор задачи, не автоматический provider fallback |
| Только текстовый намёк на лимит | Stop provider_hint/Event с источником; сам текст не создаёт Hold и не меняет route |
| Ходы route подряд завершаются ошибкой без структурного класса | Предохранитель маршрута: Hold breaker этого route и пробный ход (ниже) |

Классы причины и effect (none, applied, unknown) независимы. Неизвестный исход сверяется даже при наличии retry_after. Адаптер подтверждает отказ кодом или полем протокола либо точным нативным свидетельством withheld на завершённом ходе. Повтор и счётчик ошибок маршрута принадлежат routing. Backoff использует исходный Retry-After и jitter.

Информационный характер provider_hint не превращает неудавшийся нативный ход в success. Адаптер сохраняет Failure и обычную диагностику хода; hint сам не меняет Task, Hold или route. Последующие пользовательские команды и события обрабатывают их обычные владельцы, без скрытой квотной политики в текстовом matcher.

## Ёмкость и выбор

Лимит задаётся **на аккаунт**, общий для всех его routes: max_live и reserve владельца. Claim атомарно резервирует слот из max_live − reserve. Два route одного account не удваивают лимит; конфликтующие значения конфигурации отклоняются. В лимит входят starting с уже принятым capacity reservation, running и не подтверждённые как завершённые remote-сессии; квота процесса и квота сессии провайдера не смешиваются.

Занятость Account — объединение зарезервированных исполнений и исполнений с неосвобождённым Runtime/remote session; Task-путь объединяется по `attempt_id`. Сохранённый обычный чат без Task ([migration.md](migration.md)) учитывается по типизированному ключу Agent id/generation в той же проекции; он не получает фиктивную Task/Attempt и не совпадает с Attempt по случайному строковому id. Запись Attempt и его Runtime не считаются двумя слотами. Каждый запущенный или зарезервированный executor/reviewer/analyst занимает свой слот; ожидающий ёмкости start intent роли без reservation и Runtime пока слот не занимает; отозванный Attempt/orphan остаётся в объединении до доказанного освобождения. Start того же Attempt использует его существующий резерв и не требует второго свободного места; повтор start/reserve идемпотентен. Подтверждённый запуск меняет основание учёта, не увеличивает занятость. Отдельной сущности Slot, второго счётчика или очереди аккаунта нет.

Новый автоматический резерв допускается при `occupied + 1 <= max_live - reserve` в той же Store-транзакции; occupied включает и Task, и обычный чат. Явный интерактивный запуск владельца может использовать свободный reserve, пока `occupied + 1 <= max_live`; сам owner principal или owner-approved Gate автоматической Task не делает её интерактивным запуском. Снижение max_live или увеличение reserve применяется к новым резервам: уже принятые не отзываются, работающие процессы не останавливаются, а новые назначения ждут, пока занятость снова позволит допуск. Это относится и к уже зарезервированному, ещё не отправленному start в пределах исходного claim deadline. Владелец отзывает конкретное исполнение обычным stop/cancel; изменение лимита не подменяет эту команду. После освобождения слота parked Attempt обязан получить новый резерв по текущему лимиту до resume; сохранившая слот remote session использует свой прежний резерв.

При разрешении Route Store выдаёт `route_binding = {route_id, routes_rev, harness, verified_version, model, account_id, process_profile_id, process_profile_rev}`. `routes_rev` — provenance принятой ревизии routes.toml, а не глобальная проверка на равенство: binding остаётся действительным после правки другого Route, если выбранные route/profile identity и разрешение fallback сохранились. Account capacity и применимые Hold повторно проверяются перед запуском или resume; capacity-проверка учитывает собственный сохранённый резерв по правилу выше. Attempt сохраняет binding при создании; route-bound Gate `claim`/`replace_executor` сохраняет тот же binding. Artifact/review/merge Gate не зависят от routes_rev.

Project `profiles` допускает существующие native profile names и явные `cloud:<route-id>` selectors. Native names обязаны ссылаться на реальные глобальные профили. Cloud selector принимает только bounded route ID из RouteDefinition и выбирает точное совпадение `route.id` только для Copilot executor; он не выбирает Agent/native profile, reviewer или analyst. Пустой allowlist сохраняет прежнее поведение. Выбор всё равно проходит существующую Owner route qualification и остальные admission gates.

Local parked освобождает слот процесса после подтверждённой остановки. Remote parked/waiting_input/orphan учитывается, пока провайдер реально держит сессию. Отзыв gen или отмена Task сами по себе слот не освобождают. Reserve не используется автоматическим fallback.

Fallback задаётся списком route id, без циклов и неизвестных id. Указание владельцем route другого account в этом списке уже разрешает его использование; повторного ручного вопроса нет, если gate replace_executor=auto. Scheduler проверяет fallback в порядке политики, учитывая квалификацию, применимые Holds и ёмкость. Проверенный отказ и доступный fallback дают `fallback_available`: controller сохраняет Stop route_unavailable и пакет передачи, подтверждает остановку прежнего писателя, сверяет route_binding с текущими routes и повторно проверяет явное членство fallback. Несвязанное изменение routes.toml не требует нового owner approval; если выбранный route/profile identity изменён/удалён или fallback отозван, старый binding/Gate не даёт права на запуск и выбор пересчитывается до эффекта. Инфраструктурный отказ не требует платного LLM-разбора. Низкое качество и ложное «готово» требуют analysis Verdict по [automata.md](automata.md).

Resume того же Attempt разрешён лишь для той же совместимой native session и неизменного `route_binding`: harness, model, account и ProcessProfile. `verified_version` в binding — версия запуска; новая версия харнесса, прошедшая автоматическую переквалификацию ([hooks.md](hooks.md#socket-сроки-и-отказы)), resume не запрещает и нового Attempt не требует. Уже running Attempt продолжает на закреплённой identity; само изменение конфигурации его не отменяет. Перед новым launch или resume текущая конфигурация должна разрешать тот же binding, а live Hold, account capacity/reserve, scope и owner stop проверяются заново. Если тот же route id теперь указывает на иной account, harness, model или ProcessProfile, не перепривязывать старый Attempt: resume/launch отклоняется с причиной конфигурации маршрута, а продолжение требует нового bounded Attempt по текущему разрешённому маршруту. An unknown effect is reconciled under its original operation id. Replacement requires settled prior writer custody or a quarantine that keeps the old Workspace and account reservation. Quarantine permits only a separate Workspace.

When an ordinary Agent's route ID disappears, a single current route with the same harness, verified version, model, Account and effective ProcessProfile can authorize start or resume. The Agent keeps its original binding and native session. Holds on either route apply. Dispatch records the compatible replacement as a warning on the start command. A legacy Agent with a missing binding records its resolved binding and a warning with the next successful start admission, using the retained profile and any recorded Account. Missing or ambiguous matches require owner correction.

Классификация native/external route — самостоятельная capability, не поле результата квот. Настроенный API key/proxy должен продолжать работать при quota.read=unsupported; native auth Hold применяется только к действительно native login. Переход этапа 0 и конкретные маркеры — [backlog.md](../backlog.md).

### Маршрут ревьюера и разборщика

У Route есть `family` — семья модели. Маршрут reviewer и analyst выбирает scheduler в транзакции назначения, сравнивая с route_binding автора (executor для кандидата, автор плана для цели): сначала доступный сейчас route другой семьи, затем другой модели той же семьи, затем та же модель в новой сессии. Доступный сейчас — без применимого Hold и со свободной ёмкостью: назначение не ждёт занятый или удержанный маршрут. Если свободного маршрута нет вовсе, назначение ждёт ёмкость как обычный claim. Выбранный уровень записывается в Attempt и Verdict как `independence = other_family | other_model | same_model`. При same_model владелец получает уведомление, что независимой модели сейчас нет; `[review] independence = "require"` вместо этого оставляет Task ждать маршрут другой модели с названной причиной. Агент на выбор не влияет.

После отказа провайдера проверяется custody текущего Attempt роли. Manager перебирает разрешённый fallback, reviewer и analyst повторяют назначение на тот же subject через список независимых routes. Для ожидания из-за Holds используется существующий Owner Envelope соответствующего route. Ожидающий subject остаётся связан со своей стадией review, analysis или children.

## Hold и квота

Hold имеет `scope`, reason (quota, cooldown, breaker, auth, version), until при наличии, исходный сигнал и версию харнесса. `scope = account(account_id)` означает доказанное ограничение всего Account; `scope = route(route_binding)` — ограничение выбранной привязки, где routes_rev служит provenance и не отличает тот же route после несвязанной правки. Scope входит в идентичность Hold, отдельного AccountHold нет. Адаптер квалифицирует область структурированного сигнала: общий лимит аккаунта закрывает все его routes, в том числе через другой harness; отказ конкретной модели/маршрута остаётся route-scoped. Сам код 429 или слово quota не доказывает account scope. Если общий охват не установлен, сохраняется узкая область наблюдавшегося route; текст по-прежнему даёт только provider_hint.

Claim, start, resume и fallback учитывают все применимые Hold: Account и выбранной route binding. Ограниченная проба проверяет конкретный Hold: он разрешает только это действие проверки, не обычную работу; другие применимые причины Hold по-прежнему учитываются. Переключение на другой route того же Account не обходит account-scoped Hold; явно разрешённый другой Account остаётся доступным после установления исхода предыдущего эффекта и остановки писателя. Успех/clear снимает только подтверждённую причину в том же scope; успешный ping иного route не доказывает восстановление всего Account. Структурированный сигнал провайдера меняет Hold через supervisor/Store. Swarm не читает токены из файлов входа или keyring для квотного HTTP-запроса. Неподдерживаемый quota.read возвращает unsupported/unknown.

При миграции legacy `account:<name>.<harness>` задаётся явное соответствие `(harness, legacy account) → Account.id`. Удалять суффикс harness и автоматически сливать одинаковые имена нельзя: это могут быть разные учётные записи. Владелец объединяет их только при общем quota/billing principal. Сохраняются алгоритмы durable reservation, Hold и readback, а не старое строковое представление идентичности. Without an owner-provided mapping, each (harness, legacy account) gets its own Account id; accounts are merged only by the owner. The mapping, retained reservations and Holds with their `until` move to the mapped Account or route scope in one migration transaction. An unresolved probe keeps its original scope and command fence until it settles; its Hold is projected onto the mapped Account or route only where the evidence supports that scope.

Общий capacity API вводится уже с первым Account claim на этапе 2. Он учитывает действующие reservations прежних Agent по закреплённому поколению и frozen account mapping. Новые Task и оставшиеся Agent launch/resume обращаются к одному Store API; нельзя независимо разрешить по max_live и старому, и новому пути. При переносе конкретного исполнения связь с новым attempt_id заменяет прежний ключ атомарно, поэтому один процесс не считается дважды; неизвестная custody сохраняет резерв. На этапе 7 уходят старые назначения мигрированных поручений; обычный чат остаётся отдельным входом в тот же capacity API, как предусмотрено migration.md. Общий Account mapping не расширяет область старого Hold без подтверждающего сигнала.

До квалификации событий адаптера отсутствие значения квоты не блокирует обычную работу и не означает бесконечную ёмкость: max_live и наблюдаемые ошибки продолжают действовать.

**Предохранитель маршрута.** `breaker_turns` подряд ходов одного route, завершившихся ошибкой без структурного класса (в том числе с текстовым provider_hint), дают Hold reason = breaker в области этого route. Controller проверяет разрешённые fallback. Успешный ход обнуляет счёт.

**Снятие Hold без владельца.** Hold с until снимается по сроку. Hold без until (quota, cooldown, breaker) снимает проба: дешёвый запрос того же харнесса, а если такого нет — пробный ход: одной ожидающей Task этого route разрешён один ход. Успех снимает только проверенную причину и возвращает остальные Task (hold_lifted), неуспех продлевает Hold. Интервал проб растёт вдвое от probe_min до probe_max_min. Когда ни один квалифицированный route не доступен, Task остаётся в held(provider) с одним Owner Envelope на эпизод ожидания. В нём названы провайдер, причина, следующая проба и действие: войти, восстановить квоту или добавить route. После восстановления причины действует прежний протокол hold_lifted. Hold version снимает успешная переквалификация, которая повторяется с тем же растущим интервалом; о провале владелец уведомлён сразу с причиной и версией, остальные харнессы продолжают.

При отказе запуска или завершении процесса пробного хода область Hold сохраняется в транзакции, переводящей Attempt в `parked`. При запуске демон восстанавливает пропущенную область по сохранённой пробе или подходящему Hold маршрута либо Account. Если Hold снят, обычный запуск того же Attempt проходит проверки владения и допуска.

Модель закреплена в `route_binding` всего Attempt; смена модели требует нового bounded Attempt с новым binding и обычного допуска маршрута. Наличие у harness native `configure` для model не отменяет это правило. Local-модель — обычный route с account=local и подтверждённой doctor доступностью.

### Параметры следующего хода

Начальный `effort` берётся из принятого profile/workflow snapshot и проверяется по launch capability выбранного адаптера. Значение либо отсутствие override закрепляется в Attempt до start с `config_revision = 0`; отсутствие override сохраняет native default, неизвестное effective значение не выдумывается. Start передаёт requested effort и config_revision; фактическое значение записывается только при наличии native evidence. Launch-only effort (например, Claude) не запрещается из-за отсутствия mid-session configure.

Владелец меняет effort существующей командой `configure` с `op_id` в `CommandScope {task, rev, gen, attempt_id}`. Capability настройки во время сессии определяет поддержку изменения, а значение проверяется по принятым profile/workflow ограничениям и квалифицированному словарю адаптера; unknown capability не разрешает произвольный effort. Store сохраняет requested/effective значения и монотонную `config_revision` в существующем overlay; в целевой модели этот overlay принадлежит Attempt, без новой сущности или реестра. Один op_id создаёт не больше одной ревизии. Применение — `next_turn`: каждый send фиксирует свою config_revision и ждёт более раннюю принятую configure-команду; уже начатый turn сохраняет прежнюю ревизию. Model не принимается в configure мигрированного Attempt: смена модели проходит правило route_binding выше.

Для Store-only harnesses (Codex per-turn override, Muse effort-only) configure фиксирует overlay в Store. Harness с квалифицированным native setter применяет effort только на безопасной границе хода и возвращает проверенное значение; capability harness не даёт права менять закреплённую model. Если ответ native setter потерян, следующий send/resume ждёт exact readback для исходных `op_id`, Attempt/gen, `native_ref` и запрошенного effort. Без доказательства исход остаётся `unknown`, setter не повторяется; пока configure не разрешён, новый send/resume не начинается. `unsupported` отклоняет только configure-команду: текущая конфигурация и обычная работа продолжаются без Hold.


## Приёмка

Сценарии [5, 11, 18, 20, 38, 41](scenarios.md): текст «429» не создаёт Hold; квалифицированный account-scoped лимит блокирует все routes Account, а узкий отказ не блокирует чужие маршруты; unknown не отправляется на другой маршрут; при max_live=1 единственный резерв доходит до start без второго слота; два маршрута одного аккаунта соблюдают общий предел; orphan продолжает занимать фактический слот; повтор resume не списывает новый Attempt. Снижение max_live сохраняет принятый резерв, но после освобождения local slot resume получает новый по текущей политике.
