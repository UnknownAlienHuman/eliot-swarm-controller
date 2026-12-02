# CLI, реестр METHODS, MCP и eliot-client

> Целевой контракт v2.6, уточнён 01.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [удалённый вход](remote-mcp.md).

**Зачем.** Операция объявляется один раз и одинаково проверяется при вызове из CLI, MCP и desktop.

**Владеет.** Контрактом METHODS/Checked/ErrorCode в eliot-core; диспетчеризацией и правами на стороне демона; клиентским протоколом, подключением и запуском демона в eliot-client. CLI-грамматика и Fluent UX остаются отдельными потребителями реестра.

**Вход.** Команда CLI, MCP tool call или действие desktop; типизированные аргументы и аутентифицированная identity.

**Выход.** RPC через eliot-client с устойчивым id, структурированный результат или отказ. Сигналы агента при недоступном демоне — долговечный приём своим runtime, явно отличный от применения в Store.

**Инварианты.** Проверка principal до обработчика; remote-метод дополнительно требует Grant; реестр не исполняет присланный код; deadline не отменяет принятый эффект; desktop не линкует демон и не открывает Store.

**Зависит от.** [core.md](core.md), [store.md](store.md), [daemon.md](daemon.md), [runtime.md](runtime.md).

**Статус.** Целевой контракт этапа 1; количество методов прежнего кода не является требованием нового API. [STATUS.md](../STATUS.md) хранит границы проверенного.

Донор: `crates/eliot-daemon/src/router/discovery.rs` (METHODS и is_mutation_id_method), `daemon.rs`, `startup.rs`, `platform/data_dir.rs`, `platform/windows.rs`, `platform/unix.rs`; `crates/eliot-core/src/api/harness.rs`, `instructions.rs`, `agent_requests.rs`, `observe.rs`; `apps/swarm-desktop/src/client.rs`, `profiles.rs`, `vendor_sign_in.rs`; root registration в `crates/eliot/src/lib.rs`. Детали выноса и вызывающие — [code-map.toml](../code-map.toml).

## Запись реестра

| Поле | Обязательство |
| --- | --- |
| name | Уникальное стабильное имя метода |
| request / response | Типы и JSON-схемы; Checked проверяет предметные ограничения |
| mutates | Чтение либо мутация; используется для admission и прав |
| principals | Непустой разрешённый набор: owner, remote_manager, swarm, memory_inference, agent, project_rule, run |
| remote | false по умолчанию; true разрешает рассмотрение удалённого вызова, но не заменяет Grant |
| deadline_s | По умолчанию 30 секунд; больший срок только у явно объявленной операции |
| handler | Связь с типизированным обработчиком, проверяемая сборкой |
| docs / examples | Краткий смысл, форма аргументов, возможные отказы |

Из одного объявления получаются METHODS, матч диспетчера, проверка principal и каталог MCP. Checked и реализации для общих DTO принадлежат eliot-core; проверка с UI-зависимостью остаётся у клиента. Макрос/derive не обязателен: требуется единый источник, а не отдельный framework.

Признак «метод является мутацией с caller-retained id» выводится в core из METHODS: mutation flag плюс наличие `id` в JSON Schema DTO. MCP/CLI используют этот общий query; отдельного вручную поддерживаемого списка методов с id нет.

Поле handler в core — типизированная связь/идентификатор, не указатель на функцию из daemon: обратного crate dependency нет. Из объявления выводится интерфейс обработчиков; daemon реализует его, а сборка проверяет наличие и request/response типы каждого метода. Реализации handler остаются в daemon, второй вручную поддерживаемый каталог metadata там не создаётся.

ErrorCode имеет стабильные строки на проводе. Миграция не переименовывает существующие ошибки молча. Новое поле входа описывается в схеме и передаётся всеми нужными мостами; неизвестные поля и методы дают явный отказ. Удалённому клиенту не показываются скрытые методы через help/search.

Поле code сериализуется одной JSON-строкой для известного и неизвестного варианта. Внешняя схема ответа и сохранённые строки ошибок сохраняются при переходе на Rust enum.

На этапе 1 собственные коды ошибок становятся именованными вариантами ErrorCode с прежними wire strings. Для совместимого чтения старого Store/ответа более новой стороны нужен `Unrecognized(bounded_string)`: он сохраняет неизвестную wire-строку до 128 Unicode scalar values (существующий предел собственных code), не классифицирует её как quota/auth и не выбирает переход Task. Более длинное поле — повреждённый/неподдержанный ответ протокола; его не обрезают до похожего известного кода и не превращают в успешный decode. Этот вариант используется при декодировании/пересылке, а не как новый общий конструктор собственных ошибок. Динамические вызовы конструктора инвентаризируются по источнику: конечный набор собственного кода переводится в варианты enum; уже полученная wire-ошибка сохраняется как тот же ErrorCode. Произвольная строка провайдера остаётся ограниченным evidence с typed class unknown. Поля message/details/where/origin и их redaction не теряются при замене типа code; количества старых вызовов не определяют число вариантов.

Клиентские Checked и общие DTO validators проверяют форму провода и чистые ограничения без глобальной регистрации адаптеров. В core остаются проверки путей, статусов, размеров и digest. Принадлежность инструкции adapter inventory, доступность workspace preview, словарь настройки и классификация профиля проверяются daemon handler по зарегистрированному объявлению либо чистой функции над явно переданной data-only проекцией. Ни прямой, ни транзитивный вызов из desktop/client не требует регистрации plugin callbacks. Общий чистый разбор границ TOML-секций сохраняется в core для daemon и desktop; перенос UI не создаёт вторую копию парсера. Чтение файлов, принятие конфигурации и её policy/redaction остаются у серверного владельца.

## Проекция возможностей desktop и native auth

Корневой executable `swarm` регистрирует собранные плагины. Каждое объявление адаптера дополняет существующий `harness.list` сериализуемой UI-проекцией: profile fields `key/label/values`, native-subagent policy, provider-label strategy, наличие login и signed-in probe. Это единственный источник словаря UI, без callback/fn pointer и второй vendor table. Core владеет DTO и чистыми функциями над ним, daemon формирует ответ, eliot-client кеширует его по `(canonical_data_dir, daemon.boot_id, daemon.pid, daemon.process_birth, protocol_version)`. Boot id относится к ОС; pid/birth отличают перезапуски демона внутри одной загрузки. Смена identity/protocol сбрасывает кеш. Отсутствующая/несовместимая проекция делает недоступным только зависимый control, без permissive default и без отказа остальных функций проекта. Desktop использует её для профилей, launch effort choices, model/provider labels, usage и native auth; сам UI не регистрирует и не линкует плагины.

Vendor-specific разрешение команды входа и классификация ответа native probe остаются в plugin declarations корневого `swarm`. Desktop запускает точный соседний executable как `swarm native-auth-helper --stdio` в текущем Owner environment и интерактивном сеансе. Этот hidden entrypoint читает один bounded JSON request, пишет один typed reply и завершается; daemon auto-start отключён. Core DTO: `NativeAuthHelperRequest { protocol_version, harness, operation: ResolveLogin | Probe }`; reply — `ResolveLogin { protocol_version, invocation: Option<NativeAuthInvocationData> }`, `Probe { protocol_version, state }` либо структурированная ошибка. Несовместимая версия отклоняется до callback/процесса; успешный ответ использует версию запроса. `NativeAuthInvocationData { executable, args }` содержит абсолютный путь и argv с lossless platform-native кодированием, без shell text. Probe вызывает adapter resolve/classify через общий bounded spawn/output/deadline helper eliot-client; ResolveLogin только возвращает команду.

После существующего `auth.desktop.poll` UI вызывает Probe для запрошенной проверки. Вход сохраняет порядок `auth.desktop.claim` → ResolveLogin → generic prepared-console helper → `auth.desktop.report(Prepared)` с точной identity консоли → start. Подготовленный процесс принадлежит Desktop в текущем сеансе владельца; generic helper eliot-client принимает resolved executable/argv, login revision и start deadline. Без подтверждённого Prepared receipt процесс не возобновляется; unknown исход не запускает второй login. Существующие poll/claim/report и attempt/revision binding сохраняются. Sibling helper не вводит второй daemon RPC и не меняет Owner environment на окружение серверного демона.

## Клиент и запуск демона

eliot-client зависит из внутренних крейтов только от eliot-core. Он владеет кодированием RPC, дедлайном, ожиданием результата по id, подключением к Unix socket/Windows pipe, клиентской проверкой data-dir и запуском отдельного процесса демона. Он не содержит SQL, harness SDK или серверной проверки peer.

Открытие существующего data-dir проверяет владельца/права и читает daemon-info и owner token только для владельческого клиента. Создание приватного каталога, ACL, daemon lock, listener и проверка peer принадлежат демону. Общие безопасные операции чтения не дублируются: демон может использовать eliot-client, обратной зависимости нет.

CLI передаёт точный путь собственного исполняемого файла; desktop — путь swarm рядом со своим бинарником. Неявного поиска другого swarm через PATH нет. Запуск: `swarm --data-dir <каталог> daemon --foreground`, остановка: `swarm --data-dir <каталог> daemon stop`. Desktop ожидает готовность до deadline, закрытие окна не останавливает демон.

Два клиента при первом запуске могут одновременно породить демон; эксклюзивная блокировка одного data-dir оставляет один живой процесс. Клиенты ждут его готовности и не захватывают серверную блокировку. Перезапуск из UI остаётся явной операцией stop → start; desktop не выполняет серверный цикл в своём процессе.

Операции, которые должны работать при недоступном демоне (help, настройка, foreground daemon, диагностика запуска), не вызывают рекурсивный автостарт. Политика старта объявлена явно; она не генерируется из mutates.

## CLI и MCP

CLI вручную разбирает грамматику и вызывает запись METHODS. MCP предоставляет ровно два инструмента:

- `swarm_search(query)` — разрешённые методы, краткое описание и схема аргументов;
- `swarm_run(command, args)` — проверка схемы/полномочий и вызов того же диспетчера.

Это вызов зарегистрированных методов, не исполнение присланного JavaScript/Rust. Для remote_manager одновременно нужны principals, remote=true и действующий Grant для метода/проекта. SWARM_TASK, SWARM_GEN и SWARM_RUNTIME_SOCK — метки/адреса; полномочия выводятся из handshake с credential данного Attempt по [runtime.md](runtime.md), включая attempt_id. Одного peer UID или знания адреса недостаточно; агентский клиент не читает owner token.

| Действие | Целевое поведение |
| --- | --- |
| send / note / done / blocked | Команда агента с id; done запускает проверку, не ставит Task done |
| check / merge | Проверка кандидата либо постановка в очередь; не обходят gate |
| console / bg | Сессия и фоновые процессы через свой runtime/custody |
| inbox / approve | Решение конкретного Gate с актуальными rev/candidate |
| stop / resume | Долговечный owner_stop и явное разрешение продолжить |
| interrupt / steer | Текущий ход или следующий, если нативный steer недоступен |
| configure effort | Owner override следующего хода того же Attempt по [routing.md](routing.md#параметры-следующего-хода); закреплённая model не меняется |
| cancel | Отмена Task и протокол остановки её Attempt |
| workflow edit | Проверка и запись новой ревизии; не непосредственная правка Git-файла |
| why / diagnose / who / doctor | Цепочка фактов, состояние, атрибуция и квалификация окружения |
| upgrade / rollback | Контракт дренажа и восстановления из [operations.md](operations.md) |

Stop отличается от cancel: held(blocked:owner_stop) сохраняет задачу; после рестарта она не возобновляется без resume. В случае принятого RPC timeout клиент сохраняет id и читает исход, не отправляет второй эффект под новым id.

### Управление Task и вердикты ролей

Все мутации несут устойчивый `id` и ожидаемую ревизию изменяемого объекта. Команды Task добавляют `task_id`; owner-команды Task — `expected_rev`, команды роли также `gen`, `attempt_id` и subject. Config/routes/workflow edit используют expected_rev своего определения и не требуют фиктивной Task. Principal и назначенная роль берутся из соединения. CLI лишь отображает эти поля; MCP не получает расширенный путь.

| Метод | Допуск и аргументы | Результат |
| --- | --- | --- |
| task.edit | owner либо назначенный manager в пределах parent scope/бюджета; expected_rev, полная проверенная definition | Применённая rev+1 либо accepted_pending с pending_edit_id; при уже ожидающей иной правке — edit_pending; её тело не перезаписывается |
| task.cancel | owner; expected_rev, reason | Принятый cancel либо pending cancel во время уже отправленного эффекта; done-публикация не откатывается |
| task.stop | owner; expected_rev, reason | Owner-пауза или pending owner_stop; сохраняет исходную причину hold |
| task.resume | owner; expected_rev | Снимает только owner_stop, затем перепроверяет исходный hold/этап; не обещает немедленный запуск |
| task.unblock | owner либо зарегистрированная проверка инфраструктуры; expected_rev, reason, evidence | `infra_fixed`, `hold_lifted` или снятие соответствующего blocked; произвольное «разрешить всё» запрещено |
| task.verdict | назначенный reviewer или analyst; kind=review/analysis, exact subject, verdict, note/evidence | Сохранённый Verdict и переход либо Gate analysis_verdict/accept_review; executor не подтверждает свою работу |
| config.edit / routes.edit / workflow.edit | owner; expected_rev, проверенное целое определение | Новая ревизия и export_pending; старое определение остаётся при отказе |

Review допускает accept/reject; требование доработки — reject с конкретными замечаниями. Analysis допускает только решения для данного AnalysisSubject из [automata.md](automata.md). Verdict по integration_unknown может предложить сверку, но не объявить push успешным. Неверная роль, kind или subject возвращает соответственно `not_allowed`, `invalid` или `stale_subject` до reducer без изменения счётчиков. Повтор того же id возвращает прежний ответ; changed id digest — id_conflict; expected_rev не совпал — stale_revision. В ответе принятой команды есть текущие task/rev/state и pending, поэтому «записан stop» не путается с «процесс уже остановлен».

Отложенный edit хранит полное тело в существующей admission-записи; Task ссылается на неё через pending_edit_id. Read result по исходному id различает accepted_pending, applied_revision, follow_up_task_id и suppressed_by_cancel. Конфликт второго edit не увеличивает rev и не теряет первую правку. Правила выбора исхода, бюджета follow-up и приоритета cancel — [automata.md](automata.md#отложенная-правка-определения).

Owner cancel/stop/resume/unblock используют резерв admission из [store.md](store.md). При полном диске `task.stop` может сообщить best-effort физическую остановку отдельно, но durable-результат остаётся unavailable/unknown до сверки id. Доступ к локальному проекту не требует remote Grant, Cloudflare или GitHub App.

## Приёмка

Одна новая запись видна в RPC и обоих MCP-инструментах; запрещённый principal не вызывает handler; скрытый remote-метод недоступен через поиск и вызов. CLI/MCP/desktop используют один клиент; desktop не зависит от eliot-daemon/бинарного крейта. Любой desktop `Checked` reply validator работает без регистрации plugin declarations; проверка adapter-specific inventory остаётся daemon-side. `harness.list` отдаёт UI projection из тех же зарегистрированных declarations, кеш ограничен data-dir/daemon boot/protocol, а local native-auth helper не содержит callback и сохраняет Owner session и receipt-before-start. Явный и автоматический запуск демона, операторские команды и CLI startup diagnostics используют клиентские helpers. Два первых запуска дают один демон, перезапуск и закрытие UI проверяются на реальном desktop. Порядок появления команд — [backlog.md](../backlog.md), сценарии [12, 17, 21](scenarios.md).
