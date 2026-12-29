# CLI, реестр METHODS, MCP и eliot-client

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [удалённый вход](remote-mcp.md).

**Зачем.** Операция объявляется один раз и одинаково проверяется при вызове из CLI, MCP и desktop.

**Владеет.** Контрактом METHODS/Checked/ErrorCode в eliot-core; диспетчеризацией и правами на стороне демона; клиентским протоколом, подключением и запуском демона в eliot-client. CLI-грамматика и Fluent UX остаются отдельными потребителями реестра.

**Вход.** Команда CLI, MCP tool call или действие desktop; типизированные аргументы и аутентифицированная identity.

**Выход.** RPC через eliot-client с устойчивым id, структурированный результат или отказ. Сигналы агента при недоступном демоне — долговечный приём своим runtime, явно отличный от применения в Store.

**Инварианты.** Проверка principal до обработчика; remote-метод дополнительно требует Grant; реестр не исполняет присланный код; deadline не отменяет принятый эффект; desktop не линкует демон и не открывает Store.

**Зависит от.** [core.md](core.md), [store.md](store.md), [daemon.md](daemon.md), [runtime.md](runtime.md).

**Статус.** Целевой контракт этапа 1; количество методов прежнего кода не является требованием нового API. [STATUS.md](../STATUS.md) хранит границы проверенного.

Донор: `crates/eliot-daemon/src/store_task_controls.rs:106`, `crates/eliot-daemon/src/router/task_records.rs:890`, `crates/eliot-daemon/src/router/discovery.rs` (METHODS и is_mutation_id_method), `daemon.rs`, `crates/eliot-client/src/startup.rs`, `platform/data_dir.rs`, `platform/windows.rs`, `platform/unix.rs`; `crates/eliot-core/src/api/harness.rs`, `instructions.rs`, `agent_requests.rs`, `observe.rs`; `apps/swarm-desktop/src/client.rs`, `profiles.rs`, `vendor_sign_in.rs`; root registration в `crates/eliot/src/lib.rs`. CLI на базе `8e3502d5`: `crates/eliot/src/cli/args.rs:37–64,583–645` (clap, flags, exit codes, текстовый ввод), `support.rs:259–295,346–375,423–521` (id, submit, wait, вывод), `waits.rs:184–245`, `reads.rs:1383–1552` (bounded read retry и watch), `update.rs:835–840` (служебный код 130), `crates/eliot/src/main.rs:16–26,79–180,269–278` (порядок старта, выбор runtime и ошибки). Identity/env: `crates/eliot-daemon/src/daemon.rs:2700–2825` (проверки роли и owner fallback), `config.rs:3239` (резервные имена env), `scripts.rs:251` и `plugin_host/host.rs:4016` (очистка роли и запрет fallback). Пределы: `crates/eliot-daemon/src/daemon.rs:42` (локальный RPC 4 МиБ), `crates/eliot-core/src/diagnostics.rs:58` (diagnostics 16 КиБ), `crates/eliot-core/src/limits.rs:5–12` (другие transport/text budgets). Детали выноса и вызывающие — [code-map.toml](../code-map.toml). Stage 7 source anchors: committed wait projection at `crates/eliot-store/src/owner_inbox.rs:2778`, and scoped detector steer at `crates/eliot-daemon/src/router/command/task_execution.rs:497`. Canonical CLI forms quoted here because bare `save`, `remove`, `close` and `models` collide with old-code guard symbols: `swarm settings save <FILE>` persists daemon settings from a bounded JSON file; `swarm worktree remove <AGENT>` deletes a terminal Agent's clean worktree while retaining its branch; `swarm models` reads a harness native model catalogue through its own read-only method. Agent Goal history: `crates/eliot-core/src/api/discovery.rs:1059`, `apps/swarm-desktop/src/ui/goal_ui.rs:372,424`. Owner decision recovery and expiry — `crates/eliot-daemon/src/router/recovery.rs:189`, `crates/eliot-daemon/src/router/owner_inbox_bulk.rs:20`, `crates/eliot-store/src/owner_decisions.rs:683,695,710,722`, `crates/eliot-store/src/retention.rs:1262`.

## Запись реестра

| Поле | Обязательство |
| --- | --- |
| name | Уникальное стабильное имя метода |
| request / response | Типы и JSON-схемы; Checked проверяет предметные ограничения |
| mutates | Чтение либо мутация; используется для admission и прав |
| principals | Непустой разрешённый набор: owner, remote_manager, swarm, memory_inference, agent, project_rule, run, attempt |
| remote | false по умолчанию; true разрешает рассмотрение удалённого вызова, но не заменяет Grant |
| deadline_s | По умолчанию 30 секунд; больший срок только у явно объявленной операции |
| handler | Связь с типизированным обработчиком, проверяемая сборкой |
| docs / examples | Краткий смысл, форма аргументов, возможные отказы |

Из одного объявления получаются METHODS, матч диспетчера, проверка principal и каталог MCP. Checked и реализации для общих DTO принадлежат eliot-core; проверка с UI-зависимостью остаётся у клиента. Макрос/derive не обязателен: требуется единый источник, а не отдельный framework.

Признак «метод является мутацией с caller-retained id» выводится в core из METHODS: mutation flag плюс наличие `id` в JSON Schema DTO. MCP/CLI используют этот общий query; отдельного вручную поддерживаемого списка методов с id нет.


Поле handler в core — типизированная связь/идентификатор, не указатель на функцию из daemon: обратного crate dependency нет. Из объявления выводится интерфейс обработчиков; daemon реализует его, а сборка проверяет наличие и request/response типы каждого метода. Реализации handler остаются в daemon, второй вручную поддерживаемый каталог metadata там не создаётся.

ErrorCode имеет стабильные строки на проводе. Миграция не переименовывает существующие ошибки молча. Новое поле входа описывается в схеме и передаётся всеми нужными мостами; неизвестные поля и методы дают явный отказ. Удалённому клиенту не показываются скрытые методы через help/search.

Within one daemon RPC protocol version, replies may add object fields without changing the meaning or type of existing fields. Typed desktop reads, subscriptions and mutation readback ignore additional fields in known reply objects, including nested objects, and keep the existing DTO and request-relative checks for the remaining fields. Opaque payloads and ambiguous variants retain their original decode behavior. This applies only at the client reply boundary. Request admission, Store records, retained receipts and their replay digests use their existing contracts. Update desktop clients before deploying a daemon that emits fields an older desktop would refuse.

Поле code сериализуется одной JSON-строкой для известного и неизвестного варианта. Внешняя схема ответа и сохранённые строки ошибок сохраняются при переходе на Rust enum.

На этапе 1 собственные коды ошибок становятся именованными вариантами ErrorCode с прежними wire strings. Для совместимого чтения старого Store/ответа более новой стороны нужен `Unrecognized(bounded_string)`: он сохраняет неизвестную wire-строку до 128 Unicode scalar values (существующий предел собственных code), не классифицирует её как quota/auth и не выбирает переход Task. Более длинное поле — повреждённый/неподдержанный ответ протокола; его не обрезают до похожего известного кода и не превращают в успешный decode. Этот вариант используется при декодировании/пересылке, а не как новый общий конструктор собственных ошибок. Динамические вызовы конструктора инвентаризируются по источнику: конечный набор собственного кода переводится в варианты enum; уже полученная wire-ошибка сохраняется как тот же ErrorCode. Произвольная строка провайдера остаётся ограниченным evidence с typed class unknown. Поля message/details/where/origin и их redaction не теряются при замене типа code; количества старых вызовов не определяют число вариантов.

Клиентские Checked и общие DTO validators проверяют форму провода и чистые ограничения без глобальной регистрации адаптеров. В core остаются проверки путей, статусов, размеров и digest. Принадлежность инструкции adapter inventory, доступность workspace preview, словарь настройки и классификация профиля проверяются daemon handler по зарегистрированному объявлению либо чистой функции над явно переданной data-only проекцией. Ни прямой, ни транзитивный вызов из desktop/client не требует регистрации plugin callbacks. Общий чистый разбор границ TOML-секций сохраняется в core для daemon и desktop; перенос UI не создаёт вторую копию парсера. Чтение файлов, принятие конфигурации и её policy/redaction остаются у серверного владельца.

## Проекция возможностей desktop и native auth

Корневой executable `swarm` регистрирует собранные плагины. Каждое объявление адаптера дополняет существующий `harness.list` сериализуемой UI-проекцией: profile fields `key/label/values`, native-subagent policy, provider-label strategy, наличие login и signed-in probe. Это единственный источник словаря UI, без callback/fn pointer и второй vendor table. Core владеет DTO и чистыми функциями над ним, daemon формирует ответ, eliot-client кеширует его по `(canonical_data_dir, daemon.boot_id, daemon.pid, daemon.process_birth, protocol_version)`. Boot id относится к ОС; pid/birth отличают перезапуски демона внутри одной загрузки. Смена identity/protocol сбрасывает кеш. Отсутствующая/несовместимая проекция делает недоступным только зависимый control, без permissive default и без отказа остальных функций проекта. Desktop использует её для профилей, launch effort choices, model/provider labels, usage и native auth; сам UI не регистрирует и не линкует плагины.

Vendor-specific разрешение команды входа и классификация ответа native probe остаются в plugin declarations корневого `swarm`. Desktop запускает точный соседний executable как `swarm native-auth-helper --stdio` в текущем Owner environment и интерактивном сеансе. Этот hidden entrypoint читает один bounded JSON request, пишет один typed reply и завершается; daemon auto-start отключён. `NativeAuthHelperRequest { protocol_version, harness, operation: ResolveLogin | Probe, data_dir }` передаёт абсолютный путь выбранного daemon, чтобы OpenCode использовал его базу входа. Ответ содержит `ResolveLogin { protocol_version, invocation: Option<NativeAuthInvocationData> }`, `Probe { protocol_version, state }` либо структурированную ошибку. Несовместимая версия отклоняется до callback или процесса. `NativeAuthInvocationData { executable, args, environment }` содержит абсолютный путь, argv и platform-native переопределения переменных окружения без shell text. Probe запускает native команду через bounded helper `eliot-client`. ResolveLogin возвращает команду для отдельного запуска интерактивным Desktop.

После существующего `auth.desktop.poll` UI вызывает Probe для запрошенной проверки. Вход сохраняет порядок `auth.desktop.claim` → ResolveLogin → generic prepared-console helper → `auth.desktop.report(Prepared)` с точной identity консоли → start. Подготовленный процесс принадлежит Desktop в текущем сеансе владельца; generic helper eliot-client принимает resolved executable/argv, login revision и start deadline. Без подтверждённого Prepared receipt процесс не возобновляется; unknown исход не запускает второй login. Существующие poll/claim/report и attempt/revision binding сохраняются. Sibling helper не вводит второй daemon RPC и не меняет Owner environment на окружение серверного демона.

## Клиент и запуск демона

eliot-client зависит из внутренних крейтов только от eliot-core. Он владеет кодированием RPC, дедлайном, ожиданием результата по id, подключением к Unix socket/Windows pipe, клиентской проверкой data-dir и запуском отдельного процесса демона. Он не содержит SQL, harness SDK или серверной проверки peer.

Открытие существующего data-dir проверяет владельца/права и читает daemon-info и owner token только для владельческого клиента. Создание приватного каталога, ACL, daemon lock, listener и проверка peer принадлежат демону. Общие безопасные операции чтения не дублируются: демон может использовать eliot-client, обратной зависимости нет.

Daemon discovery advertises the major RPC protocol version. The client checks it before sending a request and declares its version in the authenticated envelope. The daemon checks that version before dispatch. Unversioned peers use protocol 1. Releases on the same major may add optional status fields. Required shape or semantic changes need a new major or an explicitly versioned method.

CLI передаёт точный путь собственного исполняемого файла; desktop — путь swarm рядом со своим бинарником. Неявного поиска другого swarm через PATH нет. Запуск: `swarm --data-dir <каталог> daemon --foreground`, остановка: `swarm --data-dir <каталог> daemon stop`. Desktop ожидает готовность до deadline, закрытие окна не останавливает демон.

Два клиента при первом запуске могут одновременно породить демон; эксклюзивная блокировка одного data-dir оставляет один живой процесс. Клиенты ждут его готовности и не захватывают серверную блокировку. Перезапуск из UI остаётся явной операцией stop → start; desktop не выполняет серверный цикл в своём процессе.

Операции, которые должны работать при недоступном демоне (help, настройка, foreground daemon, диагностика запуска), не вызывают рекурсивный автостарт. Политика старта объявлена явно; она не генерируется из mutates.

## CLI для консоли и автоматизации

Это требования к переносу CLI на этапе 1, а не утверждение о готовом поведении. В базе `8e3502d5` уже есть clap, `--json`, caller-retained id, bounded read retry и коды 0–7. Не хватает общего машинного renderer ошибок, file/stdin ввода для сообщений и согласованного поведения при ошибках вывода. Явный `--help` уже завершается до Tokio/демона; пустой вызов ещё разрешает data-dir перед help. Эти различия сохраняются как основание правки, а не как новый список статуса.

### Грамматика и ввод

- Использовать существующий Rust/clap: ручное дерево подкоманд переводит типизированные аргументы в DTO из METHODS. Новые команды группируются как `swarm <объект> <действие>`; существующие имена и короткие формы не переименовываются молча. Подсказка при опечатке предлагает допустимую команду, но не исполняет исправление; неизвестный метод, флаг, неоднозначный селектор и конфликт аргументов отклоняются до эффекта.
- `--help`, `-h`, `--version`, `swarm help <команда>` и пустой `swarm` работают локально. Help содержит смысл результата, обязательные аргументы, пример, режим ожидания и exit codes; показывает только подключённые команды. Help/version остаются текстовыми запросами с кодом 0, в том числе рядом с `--json`. `--` завершает разбор опций. Внешнему процессу передаются отдельные native argv; shell-строка из пользовательского текста не собирается.
- Для команд с телом сообщения поддержать взаимоисключающие позиционный текст, `--text-file PATH`, `--text-file -` (stdin). У команды с обязательным телом выбран ровно один источник; у команды с необязательным телом отсутствие сохраняет прежний смысл. Stdin читается только по явному `-`, до RPC, с пределом размера и обработкой EOF/ошибки; буквальный файл `-` указывается как `./-` или `.\-`. Тело — UTF-8, максимум существующих 512 КиБ; проверка считает байты после кодирования, не символы. Начальный UTF-8 BOM file/stdin считается маркером кодировки и снимается один раз до проверки тела; чтение ограничено лимитом тела, тремя байтами возможного BOM и одним байтом для обнаружения превышения. Невалидный UTF-8, включая UTF-16 с BOM, отклоняется; угадывания кодировки или автоматической перекодировки нет. Завершающие переводы строк сохраняются, CRLF не нормализуется; семантическая валидация одинакова для argv/file/stdin. Path/argv сохраняют native представление и не проходят через lossy UTF-8; `--source` остаётся ссылкой на материал, не источником текста.
- Клиентские опции с несколькими источниками явно описывают приоритет: флаг → документированная переменная окружения → клиентская настройка → default. Невалидное явно заданное значение даёт ошибку, не скрытый fallback. Это не меняет владельца серверной конфигурации. Контекст проекта разрешается для каждого вызова из явного селектора или однозначной привязки worktree; глобального «последнего выбранного проекта» нет. Identity/роль Attempt берутся из аутентификации, а не из имени проекта или переменной окружения.
- Completion генерируется из того же clap-дерева; базовая генерация для Bash, Zsh, Fish, PowerShell и Elvish не подключается к демону и не запускает плагины. Динамические подсказки, если понадобятся, ограничены временем и разрешённым read-only каталогом, без auto-start и побочных эффектов. Собственный shell parser, DSL или NLP-диспетчер для базового CLI не нужен.

### Вывод, ошибки и терминал

Правила относятся к обычным CLI-командам. MCP stdio, foreground daemon, native-auth helper и интерактивная console сохраняют собственный протокол потоков; глобальный `--json` не превращает их в обычный RPC-вывод.

| Режим | stdout | stderr |
| --- | --- | --- |
| Обычный | Читаемый результат; таблицы не являются API | Ошибки, id мутации, диагностика и прогресс |
| `--json`, конечная команда | Один compact JSON проверенного результата по существующей response-схеме и перевод строки; если такого DTO нет — пусто | JSONL записей CLI с `version: 1` и `type` |
| `watch --json` и объявленные потоковые команды | Один полный JSON на событие/строку; не бесконечный JSON-массив | Те же структурированные записи CLI |

Форма `--json` сохраняется: новая общая обёртка поверх существующих DTO не вводится. Проверенный response DTO может описывать rejected/failed/pending/unknown и выводиться при ненулевом exit code; пустой stdout означает отсутствие полученного результата, а не любой отказ операции. Watch сохраняет cursor и порядок событий; восстановление соединения не обещает отсутствие повторов, потребитель использует устойчивый event id/cursor. Добавление совместимого поля ответа допускается, изменение смысла/типа или обязательного поля требует явной миграции API/DTO и согласования клиента с сервером; JSON-RPC 2.0 не является версией прикладной схемы. Человеческий текст и порядок полей JSON не используются для автоматизации.

Машинный stderr имеет три вида записей: `{version: 1, type: "mutation_id", id}`, `{version: 1, type: "error", exit_code, error, id?, observed_status?}` и `{version: 1, type: "diagnostic", level, message, data?}`. `error` использует общий wire ErrorCode; клиент сохраняет details/where/origin от decode до renderer без второй классификации предметных отказов. `observed_status` содержит только уже прочитанные state/outcome/pending из проверенного ответа, без тела сообщения и без нового автомата; отсутствие наблюдения не заполняется догадкой. `diagnostic.data` сохраняет существующие структурированные diagnostics, включая source, snapshot и флаги truncation/EOF/read-error. Все записи сохраняют ограничения размера и redaction исходного DTO; JSON/JSONL — UTF-8 без BOM. Запись `mutation_id` выводится и flush-ится после валидации, до первой возможной отправки; она обозначает выбранный id, не ACK. Если сохранить id в stderr не удалось, мутация не отправляется. После отправки error содержит прежний id и доступный observed_status; при отказе самого stderr повторная запись не гарантируется, id уже был выведен до отправки. Human-режим сохраняет `id=...`. Вывод тела сообщения, токенов и полного окружения в диагностике запрещён.

Ошибки clap и предметной проверки проходят через тот же renderer (fallible parsing, затем явное завершение). Для гарантированного машинного формата ошибок разбора автоматизация использует `swarm --json ...`: `--json` — первый аргумент, до подкоманды и её значений. После успешного разбора допустимы все позиции глобального флага, разрешённые clap; при parse error без такого префикса формат — human. Поиск строки `--json` по остальному argv запрещён: она может быть значением аргумента либо частью хвоста после `--`. Невалидный ввод сохраняет код 2. Код процесса отделён от wire ErrorCode; существующая таблица не заменяется общим 0/1:

| Код | Смысл |
| --- | --- |
| 0 | Успех объявленной операции либо принятый/queued запрос; это не обещание завершения Task |
| 1 | Подтверждённая неудача или отсутствие требуемого результата |
| 2 | Ошибка грамматики или входных данных |
| 3 | Отказ до эффекта |
| 4 | Неизвестный исход или невалидный ответ; в том числе неразрешённый эффект к deadline |
| 5 | Истёк срок read-only условия либо явно описанного ожидания; не доказательство отмены эффекта |
| 6 | Операция ещё dispatched/pending |
| 7 | Подтверждённое interruption/cancellation ожидаемой работы либо явно прерванное локальное read-only ожидание; предмет прерывания указан в результате |

Для `send --wait` и запуска с prompt код 0 требует положительно распознанного успешного исхода хода; окончание процесса само по себе успехом не считается. `launch/resume --wait` без prompt подтверждает готовность запуска. Эти значения и смысл каждого ожидания указаны в help; произвольная замена на [BSD sysexits](https://man7.org/linux/man-pages/man3/sysexits.h.3head.html) или 130 не делается. Sysexits не является требованием POSIX. Служебный `daemon update` сохраняет собственный код 130 при прерывании консолью и протокол дренажа из [operations.md](operations.md); это не подтверждение отмены Task и не новая общая семантика RPC.

В `--json` нет prompts, pager, spinner или ANSI. `--no-input` либо отсутствие TTY у stdin/stdout отключают prompts, pager и spinner. Явный `--text-file -` при этом разрешён: чтение тела не является подтверждением. Human-цвет выбирается `--color auto|always|never`; auto учитывает TTY соответствующего потока и `NO_COLOR`, машинный режим всегда бесцветный. Отсутствие нужного решения в noninteractive режиме возвращает явный отказ в выбранном формате.

Human renderer экранирует управляющие символы из внешних имён, сообщений и ошибок, включая ESC/OSC и bidi controls; переводы строк/табуляция допускаются только в явно многострочных полях. Цветовые последовательности добавляет только сам renderer. Экранирование меняет представление в терминале, не сохранённый DTO; JSON/JSONL формируется сериализатором, без вставки необработанных фрагментов текста.

Данные выводятся fallible writer-ом: одна JSON/JSONL-запись вместе с переводом строки ограничена общим пределом локального RPC (4 МиБ), при меньшем пределе DTO действует он; структурированные stderr diagnostics сохраняют существующий предел 16 КиБ. Это клиентский RPC, не отдельные пределы кадров harness-плагина. Пределы переиспользуются из общего контракта, не дублируются вторыми константами CLI. JSONL flush-ится после каждой записи; первая реализация держит не более одной ожидающей записи и не читает следующую страницу при медленном потребителе. Отмена ожидания остаётся доступной при backpressure. При обрыве последний кадр может быть неполным; потребитель не принимает его за квитанцию.

Любая ошибка записи/flush id до отправки мутации, включая `BrokenPipe`, даёт 3 без RPC. После отправки `BrokenPipe` прекращает вывод без panic: сохраняется код уже подтверждённого результата, при неустановленном исходе — 4; у read-only потока обычное закрытие потребителем даёт 0. Иная ошибка записи/flush, включая заполненный диск, даёт 1 для read-only вывода, 4 при ещё неустановленном эффекте. При уже известном результате мутации сохраняется его ненулевой код, а вместо 0 возвращается 1 — не доставлен ответ CLI, эффект не объявляется неудачным или unknown. Если stderr доступен, ошибка явно называет стадию вывода, прежний id и observed_status. Никакая ошибка вывода не разрешает автоматически повторить мутацию.

### Ожидание, повтор и прерывание

Клиент различает неподключение до отправки, возможную отправку и подтверждённый admission. После возможной отправки timeout/обрыв означает unknown до readback по тому же id. `not_found`, пока исходная отправка ещё может быть принята, не доказывает отсутствие эффекта. Клиент не создаёт новый id и не посылает автоматически вторую мутацию; допустимость повтора того же id определяется контрактом операции при прежних principal, method, scope и semantic payload/digest. Формат вывода и клиентский wait timeout не меняют binding. Ошибка вывода после отправки также не доказывает отказ эффекта.

Повторяются только разрешённые transient read-запросы с ограниченной паузой, jitter и общим deadline; постоянный отказ, ошибка схемы или прав не повторяются. Connect/read/readback используют оставшийся бюджет, не начинают его заново после каждого сбоя. Срок ожидания результата отделён от срока выполнения принятой работы. После истечения бюджета клиент возвращает id и последний подтверждённый статус; непроверенное завершение остаётся unknown.

Общий client ограничивает этим deadline весь read-only вызов, включая подключение и получение ответа, а не только серверный wait_ms. Точный command/turn readback и retry pause используют оставшийся срок. Desktop может выбрать более короткий срез для проверки отмены; после общего срока дополнительное чтение с новым RPC-бюджетом не начинается. CLI и Desktop используют одну ограниченную механику ожидания, сохраняя свои способы отображения результата. Закрытие окна останавливает наблюдение, исходный id и работа daemon сохраняются.

Ctrl-C у `watch` прекращает подписку с прежним кодом 0; у другого локального read-only ожидания возвращает 7 с указанием, что прервано ожидание. У ожидания мутации возвращаются прежний id и последний подтверждённый статус: 4 при неустановленном исходе, 6 при подтверждённом admission и ещё pending работе, обычный код результата при уже установленном конечном исходе. Ни один из этих путей не отменяет Task. Явные `interrupt`, `stop`, `cancel` идут через свои методы и fencing context. Завершение CLI не убивает отсоединённый runtime; остановка foreground daemon и владение его процессами описаны в [runtime.md](runtime.md). Shell/OS может отдельно сообщить смерть клиента по сигналу; такой статус не является квитанцией Task.

### Быстрый запуск и переносимость

Help, version, completion и проверка синтаксиса выполняются до async runtime, разрешения data-dir и fallible инициализации/проб адаптеров. Локальная настройка и диагностика старта используют только нужный им ввод-вывод, без неявного inventory/network/update check. Обычный вызов делает нужный RPC; ожидание событий использует bounded long-poll/cursor вместо частого опроса всего состояния. Корневой executable по-прежнему связывает запускаемые роли и встроенные адаптеры; ради быстрого help не вводится второй daemon/параллельный CLI.

Целевые платформы — Windows и Linux; macOS требует отдельной квалификации по архитектуре. Переносимость argv не означает одинакового shell-синтаксиса: Bash/Zsh/Fish, PowerShell 7, Windows PowerShell 5.1 и cmd проверяются отдельно, особенно Unicode, пробелы, пустые аргументы, кавычки, перенаправление и exit status (`$LASTEXITCODE` / `%ERRORLEVEL%`). Длинный/многострочный prompt передаётся файлом/stdin. Shell-строка для `cmd.exe /c`, `sh -c` или Windows batch требует отдельной политики quoting; общий launcher её не собирает. Прямой вызов Unix executable с shebang передаёт argv его интерпретатору без такой конкатенации.

В Windows PowerShell 5.1 `>`/Out-File по умолчанию создают UTF-16LE; текстовый pipe может перекодировать данные до входа в CLI. Для файла подходит `Set-Content -LiteralPath .\prompt.txt -Value 'Текст задания' -Encoding UTF8`, затем `--text-file .\prompt.txt`: начальный BOM снимается по правилу выше, добавленный перевод строки сохраняется. Выбор файла с известной кодировкой не зависит от настроек pipe; одинаковые байты через разные shell не предполагаются автоматически.

Скорость проверяется до/после на одной машине и release-сборках: cold/warm help, разбор неверной команды, первый вызов со стартом демона и RPC к готовому демону измеряются раздельно; фиксируются SHA, ОС, версии Rust, размер бинарника и p50/p95. До замера нет обещания конкретных миллисекунд. Изменения LTO, stripping, allocator, async runtime или набора зависимостей принимаются по измеренному эффекту и сохранению диагностики; отдельный benchmark framework не нужен.

Конкретная гипотеза для этого замера — выбор runtime по роли процесса. Обычная CLI-ветка текущего бинарника создаёт многопоточный Tokio runtime; [Tokio 1.54.1](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Builder.html#method.worker_threads) по умолчанию выбирает число рабочих потоков по доступному параллелизму. Для коротких RPC-команд сравнить current-thread runtime с существующим вариантом, включая время старта, число потоков и пиковую память. Это не решение перевести демон/MCP/плагины на один поток и не обещание ускорения; blocking I/O, сигналы и платформенные helpers должны сохранить поведение. Пул blocking-задач остаётся отдельным даже у current-thread runtime.

### Расширения CLI

Harness/runtime-плагины уже имеют собственный [протокол](plugins/README.md); внешняя CLI-подкоманда его не подменяет. Для будущего CLI extension использовать отдельный executable; [Rust ABI не имеет гарантии стабильности](https://doc.rust-lang.org/stable/reference/items/external-blocks.html#abi). Это дополнительный срез после основного CLI, не условие закрытия этапа 1.

Вызов — `swarm extension run NAME -- ARGS`. Имена в принятом config.toml ссылаются на существующие ProcessProfile: абсолютный executable, argv prefix и cwd/env policy. Единственный владелец — [config API](config.md), регистрация/удаление через owner edit с id и expected_rev; отдельного файла-реестра у CLI нет. Клиент получает разрешённую ему проекцию принятой ревизии через eliot-client и закрепляет её для запуска; проекция не требует фиктивной Task/Attempt и не раскрывает значения SecretRef или Attempt credentials. Без разрешения/при недоступной конфигурации процесс не создаётся. Встроенные команды не перекрываются. Неизвестная команда, help и базовая completion не исполняют файлы из cwd/PATH; `extension run NAME -- --help` является явным вызовом самого расширения.

Первый срез допускает запуск только аутентифицированному локальному owner. Agent/run/remote principals и контекст с запрещённым owner fallback отвергаются до чтения owner credential и создания процесса; identity вызывающего проверяется до изменения среды. Среда ребёнка собирается с нуля из разрешённых профилем значений и необходимого платформенного минимума; произвольное окружение CLI, role tokens и служебные identity-переменные не наследуются, профиль не может подменять зарезервированные имена. Поддержка агентских расширений требует отдельно квалифицированной передачи прежнего auth context; снятие агентских меток не разрешает owner fallback.

`eliot-client` читает принятую ревизию через `config.get` и сверяет её с разрешённым профилем из `config.extension`. Демон отклоняет запрос проекции, если правка уже изменила эту ревизию. Успешная проекция закрепляет профиль для текущего вызова. Запуск использует уже работающий демон и завершается отказом, если локальный RPC недоступен.

Launcher передаёт argv prefix и хвост после `--` отдельными native аргументами; stdin/stdout/stderr наследуются, exit status расширения не переосмысляется таблицей встроенных RPC-команд. Windows `.cmd`/`.bat` в первом срезе явно unsupported, автоматического shell fallback нет. Произвольный stdout расширения не является DTO Swarm, глобальный `--json` для такого запуска отклоняется; флаги Swarm распознаются только до `--`, после него даже `--json` передаётся самому расширению. Дополнительный handshake/manifest-протокол не вводится: расширение, вызывающее Swarm, использует совместимость и полномочия существующего публичного API. Новый Rust ABI или второй каталог METHODS не нужен.

Расширение остаётся foreground-программой. На Linux после закрытия клиентских ресурсов CLI заменяет себя через [exec](https://doc.rust-lang.org/std/os/unix/process/trait.CommandExt.html#tymethod.exec), сохраняя foreground process group, stdio и обычную доставку сигналов; при ошибке exec завершает вызов без fallback. На Windows клиент запускает ребёнка в общей консоли, ждёт его завершения и закрывает process handles; консольный Ctrl-C не посылается повторно вручную. Родитель завершает ожидание после ребёнка, а не бросает его при собственном уведомлении Ctrl-C. Возвращаются все 32 бита Windows exit status через [платформенный путь завершения](https://doc.rust-lang.org/std/process/fn.exit.html#platform-specific-behavior), без усечения до u8; ресурсы освобождаются до final exit. Это не отсоединённый runtime и не гарантия остановки потомков произвольной внешней программы. Профиль с обязательной дополнительной custody запускается только при подтверждённой поддержке этих требований выбранным путём, иначе — явный unsupported. Смерть расширения не отменяет уже принятых им RPC. Права ОС и same-user граница остаются по [security.md](security.md); WASM-host, marketplace и автообновление не требуются.

### Источники решений

Источники ниже служат образцами поведения. Код из них не импортируется. Новая зависимость требует проверки лицензии и совместимости.

| Первоисточник | Применение и предел |
| --- | --- |
| [clap 4.6.7](https://docs.rs/clap/4.6.7/clap/), [Parser](https://docs.rs/clap/4.6.7/clap/trait.Parser.html), [clap_complete 4.6.12](https://docs.rs/clap_complete/4.6.12/clap_complete/) | Типизированная грамматика, fallible parsing, native argv, help и генерация completion. METHODS не генерирует пользовательскую грамматику |
| Cargo, `ad54c705`: [CLI](https://github.com/rust-lang/cargo/blob/ad54c705a391c13228b25c1a78223238024b267d/src/bin/cargo/cli.rs), [адаптер run](https://github.com/rust-lang/cargo/blob/ad54c705a391c13228b25c1a78223238024b267d/src/bin/cargo/commands/run.rs), [external tools](https://doc.rust-lang.org/cargo/reference/external-tools.html) | CLI преобразует аргументы в типизированные параметры библиотечной операции. Для Swarm это существующий путь clap → DTO → eliot-client; конфигурация сборки, aliases и jobserver Cargo не нужны |
| jj, `84d2c253`: [контекст и runner](https://github.com/jj-vcs/jj/blob/84d2c253eb1fd5a3c85be97b4c5ff78746320135/cli/src/cli_util.rs), [custom command](https://github.com/jj-vcs/jj/blob/84d2c253eb1fd5a3c85be97b4c5ff78746320135/cli/examples/custom-command/main.rs) | Явная передача UI/контекста в типизированный handler. Пример расширения компилируется вместе с программой; это не внешний executable и не стабильный Rust ABI. Многоуровневая конфигурация и фабрики VCS целиком не переносятся |
| Git, `566b6997`: [диспетчер команд](https://github.com/git/git/blob/566b6997dd4710b625c0882cf10a7443bf52d183/git.c) | Требования команды определяют подготовку repository/worktree; help допускается без полного рабочего контекста. Применение — инициализировать только нужные команде ресурсы. PATH fallback, shell aliases и правила pager не становятся политикой Swarm автоматически |
| ripgrep, `669cb4c7`: [разбор](https://github.com/BurntSushi/ripgrep/blob/669cb4c755db20b26c3af3d923c042ae224c7496/crates/core/flags/parse.rs), [JSON printer](https://github.com/BurntSushi/ripgrep/blob/669cb4c755db20b26c3af3d923c042ae224c7496/crates/printer/src/json.rs) | Разбор → нормализованные аргументы; help/version выходят до чтения конфигурации. Отдельный fallible writer сериализует JSON-события. Swarm использует свои Checked/DTO и renderer без новой сущности «план команды»; параллельный поиск и буферизация по файлам не нужны |
| FFmpeg, `74e43935`: [группы опций](https://github.com/FFmpeg/FFmpeg/blob/74e4393595cf2b5857f0da925c4e0dd74ea306e5/fftools/ffmpeg_opt.c), [progress](https://github.com/FFmpeg/FFmpeg/blob/74e4393595cf2b5857f0da925c4e0dd74ea306e5/fftools/ffmpeg.c), [FFmpeg](https://ffmpeg.org/ffmpeg.html), [ffprobe](https://ffmpeg.org/ffprobe.html) | Явный неинтерактивный ввод и отдельный progress/output protocol: `-nostdin`, `-progress`, JSON writer ffprobe. `-progress` — `key=value`, не JSON. Группы опций входов/выходов и медиапланировщик решают другую задачу; их сложность и throughput не обосновывают ускорение короткого RPC-клиента |
| kubectl, `444b334f` / v0.37.3: [дерево команд](https://github.com/kubernetes/kubectl/blob/444b334fb5ca689a285710272372effa682e0a95/pkg/cmd/cmd.go), [запуск плагина](https://github.com/kubernetes/kubectl/blob/444b334fb5ca689a285710272372effa682e0a95/pkg/cmd/plugin.go), [completion](https://github.com/kubernetes/kubectl/blob/444b334fb5ca689a285710272372effa682e0a95/pkg/cmd/plugin/plugin_completion.go) | Общие зависимости и IO передаются командам явно; встроенные команды имеют приоритет. Unix exec/Windows child — образец передачи argv/stdio, не готовый launcher Swarm. Поиск в PATH и запуск отдельного executable при completion не переносятся |
| GitHub CLI, `529111a2` / v2.106.0: [extension manager](https://github.com/cli/cli/blob/529111a21612ff1e29dc45e567a157df24e0e243/pkg/cmd/extension/manager.go) | Диспетчер выбирает расширение из управляемого каталога и передаёт argv/stdio. Это пример явного учёта расширений; установщик, обновление и Windows shell fallback не нужны Swarm. Прочитан этот файл, не весь CLI; сигнатуры API фабрики сами по себе не доказывают ленивую инициализацию |
| [Rust Command](https://doc.rust-lang.org/std/process/struct.Command.html), [println](https://doc.rust-lang.org/std/macro.println.html) (прочитана std 1.100.1), [PowerShell 7.5 native parsing](https://learn.microsoft.com/en-us/powershell/module/microsoft.powershell.core/about/about_parsing?view=powershell-7.5), [Windows PowerShell 5.1 encoding](https://learn.microsoft.com/en-us/powershell/module/microsoft.powershell.core/about/about_character_encoding?view=powershell-5.1) | Native argv, особый риск cmd/batch quoting, явная кодировка file/stdin и обработка ошибок записи без panic. Это документация API, не смена toolchain проекта; поведение разных shell квалифицируется, не выводится из одного Unix-прогона |
| [GNU Coding Standards, §4.8](https://www.gnu.org/prep/standards/standards.pdf#page=16) | Проверен индексированный фрагмент PDF редакции 05.07.2025: длинные имена опций, delimiter `--`; размещение опций между operands прямо названо расширением GNU. Полная актуальная редакция недоступна; дата индекса сайта 28.04.2026 не подтверждает обновление прочитанного фрагмента |
| [POSIX Utility Syntax Guidelines, Issue 8](https://pubs.opengroup.org/onlinepubs/9799919799/basedefs/V1_chap12.html#tag_12_02), [CLI Guidelines](https://clig.dev/) | POSIX — нормативный ориентир, CLIG — практические рекомендации, не формальный стандарт. Текст Issue 8 в этой сверке недоступен; совместимость Swarm со всем POSIX и нормативное соответствие не заявляются |

Общий полезный результат — локальная грамматика, проверенный DTO, существующий клиент и отдельное представление результата. Новый command framework, контейнер зависимостей или отдельный планировщик CLI из этого не следуют. Регистрация через ProcessProfile и owner-only запуск расширений — проектные решения первого среза, а не требования доноров или стандарта CLI; их развитие относится к этапу 12 и конкретному сценарию использования.

## CLI и MCP

Грамматика CLI описывается вручную и разбирается clap; команда вызывает запись METHODS. MCP предоставляет три инструмента:

- `swarm_search(query)` — разрешённые методы, краткое описание и схема аргументов за один вызов `api.methods` с `include_schemas: true`;
- `swarm_run(command, args)` — проверка схемы/полномочий и вызов того же диспетчера;
- `swarm_read(command, args)` — только чтение через тот же диспетчер; мутация или неизвестный метод отклоняется структурированным `not_allowed` до вызова.

Локальный Agent HTTP bridge передаёт обязательные Agent identity headers в контекст запроса после проверки их формы. Initialize и tools/list возвращают только статические protocol metadata и определения этих трёх инструментов; успешный handshake не подтверждает credentials. Отдельного api.identity перед каждым POST нет. Каждый предметный tool call, включая api.methods при поиске, передаёт exact Agent/generation/token в обычный Router, который решает доступ на момент вызова; Owner fallback и локальный credential cache отсутствуют. Ошибка доступности daemon остаётся ошибкой доступности вызова, а не отказом credentials. Это контракт private loopback входа; публичный remote MCP по-прежнему использует свою проверенную provenance и Grant.

Страница `api.methods` с `include_schemas: true` включает JSON Schema запроса и ответа каждого метода. При достижении лимита в 256 КиБ возвращается курсор `next`, как при достижении лимита числа методов. `swarm_search` отмечает такую страницу как `truncated`.

`cleanup.plan` сохраняет план, `maintenance.run` применяет retention, а отладочный `daemon.panic_test` останавливает процесс. В реестре все три метода имеют `mutates=true`.

The local daemon endpoint record advertises `supports_rpc_intent`. A bridge
uses `_rpc_intent: "read"` for `swarm_read` and discovery. The authenticated
daemon checks its own method registry before dispatch. Calls to the three
reclassified methods also require explicit write intent, so an older bridge
or CLI must be updated to use them against the new daemon. Current clients
omit the intent field for older daemons and enforce the read restriction locally.

Признак чтения выводится из реестра, отдельного списка нет: чтение — это запись METHODS с `mutates=false`. `task.list` и `task.get` объявлены чтением, как и `api.methods`/`api.help`, поэтому обнаружение работает и через `swarm_read`. Дескриптор `swarm_read` в списке инструментов несёт `readOnlyHint=true, destructiveHint=false, openWorldHint=false`; дескриптор `swarm_run` не менялся (`readOnlyHint=false`). Разрешённые чтения идут через тот же вызов диспетчера, что и `swarm_run`, поэтому principal, Grant, область проекта и аудит одинаковы для обоих инструментов.

Это вызов зарегистрированных методов, не исполнение присланного JavaScript/Rust. Для remote_manager одновременно нужны principals, remote=true и действующий Grant для метода/проекта. SWARM_TASK, SWARM_GEN и SWARM_RUNTIME_SOCK — метки/адреса; полномочия выводятся из handshake с credential данного Attempt по [runtime.md](runtime.md), включая attempt_id. Одного peer UID или знания адреса недостаточно; агентский клиент не читает owner token.

| Действие | Целевое поведение |
| --- | --- |
| send / note / done / blocked | Команда агента с id; done запускает проверку, не ставит Task done |
| check / merge | Проверка кандидата либо постановка в очередь; не обходят gate |
| console / bg | Сессия и фоновые процессы через свой runtime/custody |
| inbox / approve | CLI, MCP and Fluent read the same committed `owner.inbox` page with the reason, next automatic step and owner action. The page and count cover decisions, blocked work and unresolved risks. Routine progress stays in Task detail. A route Hold needs current work to appear, except that an unknown probe outcome stays visible even without a waiting Task or Agent. After proven exit and drain, a failed resume stays in Agent detail only if no work or workspace decision remains. Any undelivered message to the agent since its last successful start keeps the latest failed resume in the Inbox, linked to that resume or not. Doctor reports retained record counts, including archived unknown outcomes, unchecked branches of absent repositories, protected temporary directories and journals waiting for cleanup. A Task has at most one primary wait row. Scoped Envelopes retain their own identity. `owner.decide` with choice `acknowledge` records that the Owner saw the exact Envelope and leaves the blocker visible. Approval or rejection binds the specific Gate and its current subject and revisions. Read the outcome by the original decision id. |
| stop / resume | Долговечный owner_stop и явное разрешение продолжить |
| interrupt / steer | Interrupt targets the exact current turn. Steer targets that turn or queues for the next eligible turn under the same live Attempt scope when native steer is unavailable. |
| configure effort | Owner override следующего хода того же Attempt по [routing.md](routing.md#параметры-следующего-хода); закреплённая model не меняется |
| cancel | Отмена Task и протокол остановки её Attempt |
| workflow edit | Проверка и запись новой ревизии; не непосредственная правка Git-файла |
| why / diagnose / who / doctor | Цепочка фактов, состояние, атрибуция и квалификация окружения |
| upgrade / rollback | Контракт дренажа и восстановления из [operations.md](operations.md) |

Stop отличается от cancel: held(blocked:owner_stop) сохраняет задачу; после рестарта она не возобновляется без resume. В случае принятого RPC timeout клиент сохраняет id и читает исход, не отправляет второй эффект под новым id.

### Управление Task и вердикты ролей

Все мутации несут устойчивый `id` и ожидаемую ревизию изменяемого объекта. Команды Task добавляют `task_id`; owner-команды Task — `expected_rev`, команды роли также `gen`, `attempt_id` и subject. Config/routes/workflow edit используют expected_rev своего определения и не требуют фиктивной Task. Principal и назначенная роль берутся из соединения. CLI лишь отображает эти поля; MCP не получает расширенный путь.

A remote manager calls the Task rows marked remote in METHODS for Tasks of its granted Projects, with delegated Owner authority narrowed by the Grant. For it, `task.gate.decide` covers review, analysis and dependency Gates only. The set and the Owner decision behind it are in [remote-mcp.md](remote-mcp.md#набор-менеджера).

For `task.done`, `task.verdict`, `task.plan` and `task.blocked`, adapters with a verified caller source require the Attempt's main native session. Local stdio takes the ID from the current MCP request, CLI from the calling shell. The bridge replaces any caller ID supplied in tool arguments. The daemon separates this metadata from the request before decoding and replay lookup and compares the ID with the Attempt’s recorded native session. A missing or different ID returns `not_allowed` and directs the caller to its parent. Use matching bridge and daemon releases. This is not isolation from a malicious same-user process. See [Codex](plugins/codex.md) and [OpenCode](plugins/opencode.md) for evidence.

| Метод | Допуск и аргументы | Результат |
| --- | --- | --- |
| task.create | owner, либо допустимый project trigger; устойчивый id, полная definition. `definition.mode` — `direct` по умолчанию или `aggregate`; aggregate имеет `kind=report` и создаётся в `held(children)` с `plan_ready=false` | Созданная Task с rev; повтор id возвращает тот же результат |
| task.done | Current authenticated executor Attempt. `{id, text?}`. CLI `swarm task done`. | A fresh local submission rejects staged or unstaged tracked changes with `invalid` in the same turn; a committed diff against the required base is also mandatory except for explicit `no_change` and reports. During a transient Git outage the submission is admitted instead and the single dispatch-time observation repeats both refusals, surfacing them asynchronously as `task.result_rejected` (`invalid`) with the executor turn kept. Accepted submissions return the scoped Event sequence. Reviewer and analyst Attempts use `task.verdict`. Manager Attempts use `task.plan`. Other roles receive `not_allowed` before a new completion receipt is recorded. Result verification belongs to Stage 3 item 6. |
| task.note | Current authenticated Attempt. `{id, text}`. CLI `swarm task note`. | Records the scoped note submission and returns its Event sequence. |
| task.blocked | Current authenticated Attempt. `{id, text}`. CLI `swarm task blocked`. | Records the scoped blocker submission and returns its Event sequence. On successful executor turn completion, plain text requests Owner input. Optional text prefixes are `access:`, `input:`, `dependency:`, `unclear:` and `cant:`. See [Task controller](task-controller.md#заблокирован). |
| task.manager.start | Явное назначение; по умолчанию менеджера цели назначает controller. Owner либо текущий ProjectAssignment manager для проекта; `{id, task_id, expected_rev}`. Только второй вариант требует действующую project lease | Один bounded manager Attempt для цели; сохраняет источник полномочия, не создаёт analyst split или отдельный child Task |
| task.plan | текущий manager Attempt; `{id, task_id, rev, gen, attempt_id, full_next_child_set}`. Полный набор содержит retained child id/rev и новые definitions, allocations и criteria mapping | `accepted_pending` с `plan_pending_id`; manager останавливается и drain-ится, после чего controller атомарно применяет один edit `rev+1` и создаёт дочерние Task после подтверждения custody и терминальных квитанций. Повтор того же id сохраняет те же child ids |
| task.edit | owner либо назначенный manager в пределах scope; expected_rev, полная проверенная definition. Изменение parent доступно owner, требует expected_rev обоих родителей, quiescent subtree | Применённая rev+1 либо accepted_pending с pending_edit_id; aggregate остаётся aggregate. Reparent и проверка scope/ролей существующих детей атомарны; при уже ожидающей иной правке — edit_pending, без перезаписи тела |
| task.gate.get | Owner, Task id, optional Workspace id | Read the current Gate identity, subject, revisions and decision state. For a terminal Task, supply the Workspace's Attempt id to read that cleanup Gate. With only the Task id, an open cleanup Gate takes precedence over an approved one. |
| task.gate.decide | Owner, operation id, Task id, expected rev, Gate id, optional rejection reason | Admit the decision against the displayed subject and retain its outcome by operation id. The Owner audit and the decision queue separately for the Store writer in the same FIFO order as Stop and Cancel. After a lost reply, repeat the decision with the same id. Claim and executor replacement bind the selected route; merge rechecks the Step before sending and rejection returns the Task to its continuation; cleanup rejection closes that Workspace's Step, keeps the archive and leaves the Task terminal. Review uses the frozen result, analysis the assigned analyst's frozen proposal, and dependency approval applies the admitted definition once or queues it behind in-flight publication. The Task still waits for unfinished dependencies. |
| task.list | Owner, optional `project_id`, cursor and limit | Page committed Tasks. Project pages include the bounded title from each current Task definition. |
| task.get | Owner or authorized manager, Task id and optional revision-bound section. An Attempt may only read a referenced report as the running aggregate reviewer. | With `section=detail`, read the current revision, Attempt, scoped Stop receipt, Attempt usage, Task-wide Gate, Inbox wait guidance and permitted decision groups in one Store snapshot. Workspace cleanup Gates use their scoped Inbox rows. Each group carries the same exact item reference accepted by `owner.decide`. The brief retains its section cursor and digest. The Owner can also read retained plan receipts with the plan section. For `section=report`, supply the child’s `task_id`, `rev` and the referenced payload SHA-256 as `content_digest`; repeat with `next_offset` as `offset`. Each page requires the same live review assignment and returns exact UTF-8 text, never a redacted substitute. |
| task.cancel | owner; expected_rev, reason | Принятый cancel либо pending cancel во время уже отправленного эффекта; done-публикация не откатывается |
| task.stop | Owner, `id`, `task_id`, `expected_rev`, `reason`. CLI `swarm task stop --task-id <TASK_ID> --expected-rev <REV> --reason <REASON> --id <ULID>`. | Record the Owner pause and preserve the earlier Hold. If journal confirmation fails, the outcome is unknown. Retry with the same ID and arguments. A successful reply includes the current `stop_status` when available and a `next_step` while proof is pending. An integration-owned Task records `pending: true` in the admission receipt. |
| task.move | Owner only. `swarm task move --task-id <TASK_ID> --expected-rev <REV> [--route <ID>] --id <ULID>`. The optional RPC field is `route_id`. | Request executor replacement for a running or held executor. The pending receipt acknowledges the request. Track the gate and new Attempt with `task.get`. Reuse the same ID and payload after a lost reply. See [routing](routing.md) for admission and rollback. |
| task.resume | Owner, `id`, `task_id`, `expected_rev`. CLI `swarm task resume --task-id <TASK_ID> --expected-rev <REV> --id <ULID>`. | Resume a parked executor after its blocker is resolved, lift the Owner pause or withdraw its pending entry. Existing Holds keep their own resolution rules. Each resume admission marks every earlier pause on its Stop receipt, and a pausing Stop records its admission event sequence. The current pause is the newest unmarked pausing Stop that is newer than every resume by admission sequence, never by wall-clock time once events are pruned. Upgrades from, and rollbacks to, main builds between 4556d03c1 and this change can misorder pause and resume after pruning; resolve an affected Task with an Owner edit. |
| task.steer | Owner, `id`, `task_id`, `expected_rev`, `gen`, `attempt_id`, `text`. CLI `swarm task steer <TASK_ID> "Focus on the failing check" --expected-rev <REV> --gen <GEN> --attempt-id <ATTEMPT_ID> --id <ULID>`. | Use the captured live turn when native steer is available. A completed captured turn or a verified native refusal to dispatch can queue the correction for the next eligible input at the same revision and Attempt. An admitted queued correction returns `queued` immediately. Read `task.turn_control.get` with the original operation ID for its later outcome. |
| task.interrupt | Owner, `id`, `task_id`, `expected_rev`, `gen`, `attempt_id`. CLI `swarm task interrupt <TASK_ID> --expected-rev <REV> --gen <GEN> --attempt-id <ATTEMPT_ID> --id <ULID>`. | Capture the current turn at admission and settle the interrupt against its terminal evidence. Task pause keeps its separate `task.stop` path. |
| task.turn_control.get | Owner, `task_id`, `op_id`. CLI `swarm task turn-control <TASK_ID> <OP_ID>`. | Read the receipt under the original Attempt, Runtime and turn. An unresolved operation remains `unknown`. |
| task.infra_fixed | Owner; `id`, `task_id`, `expected_rev`. CLI `swarm task infra-fixed --task-id <TASK_ID> --expected-rev <REV> --id <ULID>`. | Confirm repair of the current `held(infra)` cause. The Store rechecks custody and returns the retained response on exact replay. The controller can also clear a legacy Workspace base hold after it verifies the registered checkout and local base. |
| task.verdict | Running assigned reviewer or analyst, exact subject, verdict, and note or evidence. A known Attempt without live verdict authority receives `bad_state` for a new submission. The Owner can inspect the Task, and any new verdict must come from the next assignment. Exact retries can read the original receipt. `analysis/split` requires `split_plan`, the same child array that `task.plan` takes as `full_next_child_set`. Other verdicts reject the field. A CodeCandidate rejection optionally carries `finding: {criterion_id, file, substance}`; it does not replace note/evidence. | Retain the split as `plan_pending_id` bound to the AnalysisSubject and verdict. An Owner Gate displays the frozen plan. After automatic or Owner approval and confirmed Runtime drain and accounting, the existing atomic plan commit applies the children and changes the parent to an aggregate report at the next revision. |
| config.edit / routes.edit / workflow.edit | owner; expected_rev, проверенное целое определение | Новая ревизия и export_pending; старое определение остаётся при отказе |
| routes.get | Owner, no arguments | Accepted routes definition and `routes_rev`. Revision is 0 before first acceptance. |
| workflow.get | Owner, no arguments | Accepted workflow definition and `workflow_rev`. Revision is 0 before first acceptance. |

Use `swarm task gate --task-id <ID>` to read the active Gate. Add `--workspace-id <ATTEMPT_ID>` to select a specific cleanup Gate. Use `swarm task gate-decide --task-id <ID> --expected-rev <REV> --gate-id <GATE_ID> --id <ULID>` to approve it, or supply `--reject <REASON>` to reject it. Repeat the original decision and id to read its admitted outcome. Each cleanup Inbox row shows its retained archive and binds both choices to the current Gate. See the [code map](../code-map.toml) for the Stage 7 implementation anchors.

`task.create` requires `definition.project_id` to name a registered Project. The Project binding is part of the definition digest and exported `task.md`, is visible in `task.get`, and stays immutable through `task.edit`. The CLI takes the registered Project ID from `swarm task create --project`. A Task operation ID (create, edit, cancel, stop, resume, steer, interrupt, gate decision, manager start) stays bound to its admission after retention prunes the shared write binding, so mail, variables and commands refuse it with `id_conflict`.

Use `swarm task get --task-id <TASK_ID> --section plan --json` to list retained proposals. Its JSON section text contains the current reply for each proposal. Use `plan:after:<next_after>` to continue the list. With `--section plan:<PROPOSAL_ID>`, the section contains the initial `accepted_pending` reply, the current reply, and the first observed exact authenticated replay of each distinct reply. Replay evidence includes the Event sequence, timestamp and returned child IDs. A proposal retains at most one pending replay and one terminal replay. Further identical retries return the committed reply through a read-only path and are visible in bounded debug RPC diagnostics. If the Store cannot record a first observation, it still returns the committed reply. The Owner readback can only prove replays whose evidence committed.

`ProjectAssignment` остаётся отдельной project-manager lease/claim; он не является folder assignment и не превращается в Task manager Attempt. Обычный чат без Task сохраняет свои Agent команды, handoff/switch, project transfer и configure API; Task/Gate привилегии применяются только к Task scope.

Review допускает accept/reject; требование доработки — reject с конкретными замечаниями. Analysis допускает только решения для данного AnalysisSubject из [automata.md](automata.md). Verdict по integration_unknown может предложить сверку, но не объявить push успешным. Неверная роль, kind или subject возвращает соответственно `not_allowed`, `invalid` или `stale_subject` до reducer без изменения счётчиков. Повтор того же id возвращает прежний ответ; changed id digest — id_conflict; expected_rev не совпал — stale_revision. В ответе принятой команды есть текущие task/rev/state и pending, поэтому «записан stop» не путается с «процесс уже остановлен».

Отложенные edit и plan хранят полное тело в admission-записях; Task ссылается на них через pending_edit_id/plan_pending_id. Read result по исходному id различает accepted_pending, applied_revision, rejected, superseded, follow_up_task_id и suppressed_by_cancel. Конфликт второго edit/plan не увеличивает rev и не теряет принятую запись. План применяется только после drain manager Attempt; создание детей атомарно с edit. Правила выбора исхода, follow-up и приоритета cancel — [automata.md](automata.md#отложенная-правка-определения).

Replay `task.stop` or `task.resume` with its original ID and arguments to read the retained admission receipt. Read `task.get` section `detail` for current custody. Verify the pause reply while proof is pending, then confirm resume refuses open custody. For a queued steer, verify the reply precedes delivery and read back the same operation after the next input.

Локальный Owner CLI и Owner MCP связывают повтор Task field-edit с исходными полями и явно заданной ревизией, а не с итоговым определением. Новая admission хранит это доказательство в действующей SQLite-квитанции. Обычный полный edit и Agent fallback сохраняют свои прежние правила. Версия control journal не меняется: после восстановления только из журнала или потери старым daemon приватного доказательства при settlement обычное чтение результата доступно, а field-edit не подтверждает равенство и не повторяет мутацию.

Task field-edit readback соблюдает ту же границу control journal, что исходная мутация: существующий, но ещё не подтверждённый журналом receipt возвращает AdmissionUnknown. CLI и Owner MCP сохраняют исходный id/patch и показывают это ожидание; оно не становится отсутствующим receipt, новым редактированием или success. Историческая квитанция stop/resume и текущая проекция Task остаются разными чтениями по правилу выше.

Fluent opens individual Task decisions in the same Task detail from the Project list and the Owner Inbox. Edit goal keeps the rest of the exact Task definition and uses the existing edit admission, including its pending Integration disposition. Cancel and pause use their existing scoped controls. Gate buttons come from committed Inbox choices, whose revision and frozen arguments are rechecked at admission.

`owner.decide.bulk` accepts up to 100 ordered `decisions` or recommended item refs within 16 KiB. Before the first effect, one Store transaction records the immutable batch receipt and an unfinished ID in `owner_decision_batches`. The receipt binds the request digest to each exact revision, choice, input and decision ID. Recommended refs keep their deterministic IDs. An exact full retry can establish a missing binding. Changed payloads conflict.

After endpoint publication and the accepted and automatic Resume inventories, the daemon reads unfinished IDs from projection snapshots. It follows the same `readback: true` path as an Owner requesting results by batch ID. Each retained receipt takes precedence. A missing decision can proceed early only when its Agent generation is known and its custody probe and earlier boot Resumes have settled. Independent members can proceed in the same pass. When a dependency settles, recovery rereads receipts in batch order. The post-boot pass handles incomplete inventories and decisions without a proven single generation, including shared provider Holds. Periodic maintenance continues recovery after boot.

Missing decisions use `owner.decide` with the original IDs. Admission reuses any retained inner ID and rechecks the revision. Changed or removed items are skipped. For admitted `auth.login`, readback observes harness state without starting another sign-in. To reproduce the private Windows Store observation of 2026-12-14 for #2495, hold two generations' custody probes across restart. Release only the second and check that its missing decision commits while the first still waits. A member with an existing receipt must keep its original effect.

The daemon removes the unfinished ID after processing the choices. A transient admission or snapshot failure leaves work for another pass. Pending or unknown command outcomes remain with their own receipts. Normal batch receipt expiry removes any remaining work row. A full readback can still follow a retained receipt after batch expiry. A fenced missing receipt returns `id_expired` with uncertain history. To verify, interrupt a CLI or Fluent batch between decisions or after command admission. Restart only the daemon and check that missing decisions finish, admitted commands keep their IDs, revised items are skipped and the original receipt remains unchanged.

The only Agent Goal method is the Owner read `goal.get`. Desktop uses it for history. The new Task dialog saves a launch draft. Changes to a managed Task use `task.edit` with its current revision.

Ordinary Agent edits and completed turns do not run project checks. On upgrade, Store removes retired check items from saved Owner batches. If this empties a batch, Store removes its ID from the queue. Mixed batches keep their queue status, original request digest and the order and IDs of remaining decisions.

Owner cancel/stop/resume используют резерв admission из [store.md](store.md). While the control journal is pending, a committed Owner cancel or pause can dispatch the scoped Stop of its exact known local Runtime. The RPC reports an unknown admission outcome until the journal records it, and resume and new work wait for durability. Для подтверждённого локального secret-scan hold `task.resume` или `task.infra_fixed` успешный ответ с `status=held` подтверждает допуск повторной проверки, а не восстановление. `task.resume` возвращает `pending=true`; тот же ID команды не создаёт ещё одну проверку. Для чтения результата см. текущий Task/CheckRun. Универсального wire-метода task.unblock сейчас нет; восстановление конкретных причин описано в [task-controller.md](task-controller.md). Доступ к локальному проекту не требует remote Grant, Cloudflare или GitHub App.

## Subcommand index

One-line reference for owner-facing subcommands; purposes and argument shapes follow `<subcommand> --help`. Four canonical forms live in the block Donor note above because their names collide with old-code guard symbols.

**setup**
- `swarm completion <SHELL>` — generate shell completions without connecting to the daemon.
- `swarm mcp` — serve one generic { method, params } MCP tool over stdio (default) or loopback StreamableHTTP.
- `swarm status` — read daemon state without starting a daemon.
- `swarm doctor` — report harness self-checks and missing profile executables.

**cleanup**
- `swarm cleanup plan` — list eligible cleanup candidates with measured bytes.
- `swarm cleanup apply <PLAN_ID>` — apply one saved cleanup plan.
- `swarm cleanup apply-all` — apply cleanup across a scope without a saved plan.
- `swarm cleanup status <ID>` — read a cleanup job admitted by apply or apply-all.

**artifact**
- `swarm artifact reconcile <ARTIFACT>` — re-read an unknown artifact as Owner without performing cleanup.
- For an ended provider check with proven exit and drained readers, ordinary recovery can verify a single session in its original store when the approved deletion had no children. The original cleanup receipt records confirmed absence or returns the still-present session to normal cleanup. Failed readback leaves the outcome unknown; recovery never repeats the uncertain deletion.
- `swarm artifact register --kind <KIND> --purpose <PURPOSE> <PATH>` — register an artifact directory owned by this Agent generation.

**settings**
- `swarm settings read` — read settings sections and bounded author history.
- settings persistence: see the block Donor note for the canonical form.
- `swarm settings claude-cmd <PROFILE>` — replace one missing Claude executable path or restore automatic selection.

**config**
- `swarm config get` — read the accepted definition and revision.
- `swarm config edit --expected-rev <REVISION> <FILE>` — replace the definition from a bounded TOML file.

**extension**
- `swarm extension run <NAME>` — start a configured owner extension and pass arguments after -- to it.

**routes**
- `swarm routes get` — read the accepted definition and revision.
- `swarm routes edit --expected-rev <REVISION> <FILE>` — replace the definition from a bounded TOML file.

**workflow**
- `swarm workflow get` — read the accepted definition and revision.
- `swarm workflow edit --expected-rev <REVISION> <FILE>` — replace the definition from a bounded TOML file.

**triggers**
- `swarm triggers get` — read the accepted trigger definition and firing checkpoints.
- `swarm triggers edit --expected-rev <REVISION> [FILE]` — replace the trigger definition from a bounded TOML file or inline TOML.
- `swarm triggers folder-intake --expected-rev <REVISION> <TRIGGER>` — manually admit the newest supported folder brief for a folder trigger.

**daemon**
- `swarm daemon` — start the local daemon, detached unless --foreground.
- `swarm daemon stop` — shut down the running daemon.
- `swarm daemon install` — install current-user daemon autostart.
- `swarm daemon uninstall` — delete this data directory's verified current-user autostart.
- `swarm daemon update [RELEASE]` — drain admitted work and start a new daemon release.

**auth**
- `swarm auth login --harness <HARNESS>` — queue or reopen the Owner login action for one harness.

**stand**
- `swarm stand up --root <ROOT>` — initialize a fresh private daemon and scratch Git repository.
- `swarm stand down <PATH>` — drain the private daemon and delete this stand's files.
- `swarm stand list` — list registered stands with expiry and liveness status.
- `swarm stand prune` — tear down expired registered stands.

**maintenance**
- `swarm maintenance run` — run one bounded retention pass now and report pruned counts.
- `swarm maintenance compact` — compact an existing Store offline and enable incremental vacuum.

**store**
- `swarm store compact` — rebuild the Store and enable incremental vacuum after a disk-space preflight.
- `swarm store retention-preview` — estimate retention effects from a read-only Store snapshot.

**provider**
- `swarm provider holds` — read one bounded page of durable provider holds.
- `swarm provider clear-hold --corrective-evidence <EVIDENCE> <SCOPE>` — clear a provider hold with exact owner corrective evidence.

**project**
- `swarm project list` — list owner-registered projects and their authority bounds.
- `swarm project show <ID>` — show one owner-registered project readback.
- `swarm project move <ID> <CHECKOUT> --revision <REV> [--dry-run]` — Owner-only `project.move` after the repository moved. [Verify continuity](../../spec/configuration.md#moving-a-registered-project) before changing the registered path; do not move files or retarget historical work.
- `swarm project overview` — read one project team or every team with fleet totals.
- `swarm project assignment` — read or change current project manager assignments.
- `swarm project assignment get <PROJECT>` — read a project's current assignment.
- `swarm project assignment usage <PROJECT>` — read turn usage for an assignment epoch, or the project's unattributed turns.
- `swarm project assignment claim <PROJECT> [AGENT]` — claim as the current Agent, or explicitly name a manager at a revision.
- `swarm project assignment launch --profile <PROFILE> <PROJECT> [--task-authority [--read-decisions]]` — reserve and launch the manager using an approved profile. Reading current decisions requires both flags; Task authority alone does not grant it.
- `swarm project assignment release --epoch <EPOCH> <PROJECT>` — release an assignment using its current epoch.
- `swarm project broadcast <PROJECT> [text]` — queue soonest context for every visible working Agent in a project.
- `swarm project transfer --revision <REVISION> <PROJECT>` — transfer an assignment to another manager.
- `swarm project transfer --revision <REVISION> <PROJECT> begin` — fence the current manager and report drain blockers.
- `swarm project transfer --revision <REVISION> <PROJECT> launch --profile <PROFILE> <INTENT> [--task-authority [--read-decisions]]` — select an eligible idle manager or provision a replacement under policy. Both grants require an explicitly provisioned local successor and take effect only at exact transfer commit.
- `swarm project transfer --revision <REVISION> <PROJECT> commit <INTENT> [DESTINATION]` — atomically move the assignment to the exact destination generation.
- `swarm project transfer --revision <REVISION> <PROJECT> cancel <INTENT>` — cancel the intent and lift the source drain fence.

- `swarm project decision edit <PROJECT> <DECISION_ID> --registration-revision <REV> --expected-rev <REV> --document <REPO_PATH> --words-file <FILE>` — record the literal UTF-8 Owner words (not argv); expected decision revision zero creates the decision. The stored Project registration revision records authoring provenance. The document path is citation metadata: it is neither opened nor changed, and a different document needs a new decision ID.
- `swarm project decision get <PROJECT> <DECISION_ID> --rev <REV>` — read one exact historical revision as the Owner, even after deregistration. It does not imply that the decision is current for a new registration. Local and remote managers cannot call either method.
- `swarm project decision current [PROJECT] [--after <DECISION_ID>]` (`project.owner_policy.current`) — latest decisions for the current registration only. The Owner names the Project; the authorized manager may omit it. Pass `next_after` as `after` until absent. Each page uses a single Store snapshot. New revisions can appear between calls.
**task**
- `swarm task done [text]` — record successful completion for the authenticated Task Attempt.
- `swarm task note [text]` — record a note for the authenticated Task Attempt.
- `swarm task blocked [text]` — report a blocker for the authenticated Task Attempt.
- `swarm task create --project <PROJECT>` — create a Task under a registered Project from a complete JSON definition.
- `swarm task adopt <FILE>` — admit a released Muse session using a JSON request with a retained adoption ID.
- `swarm task edit --task-id <TASK_ID>` — edit fields or replace the complete definition of a ready, claimed, running, or held Task.
- `swarm task cancel --task-id <TASK_ID> [--expected-rev <EXPECTED_REV>] [--reason <REASON>]` — cancel at the specified revision or the revision just read. The CLI supplies a default reason and always sends both fields. For exact replay, keep the original revision, reason and operation ID.
- `swarm task stop --task-id <TASK_ID> --expected-rev <EXPECTED_REV> --reason <REASON>` — pause a Task at the expected revision.
- `swarm task resume --task-id <TASK_ID> --expected-rev <EXPECTED_REV>` — resume after an executor blocker or Owner pause at the expected revision.
- `swarm task steer --expected-rev <EXPECTED_REV> --gen <GENERATION> --attempt-id <ATTEMPT_ID> <TASK_ID> <text>` — deliver text to the current Task Attempt turn.
- `swarm task interrupt --expected-rev <EXPECTED_REV> --gen <GENERATION> --attempt-id <ATTEMPT_ID> <TASK_ID>` — interrupt the current Task Attempt turn.
- `swarm task turn-control <TASK_ID> <OP_ID>` — read a retained Task turn-control operation.
- `swarm task infra-fixed --task-id <TASK_ID> --expected-rev <EXPECTED_REV>` — retry an infrastructure-held Task after repairing the cause.
- `swarm task gate --task-id <TASK_ID>` — read the current Owner gate for one Task.
- `swarm task gate-decide --task-id <TASK_ID> --expected-rev <EXPECTED_REV> --gate-id <GATE_ID>` — decide the current Owner gate at the expected Task revision.
- `swarm task list` — list durable Tasks after an opaque cursor.
- `swarm task get --task-id <TASK_ID>` — read one Task section, or detail for retained Attempt, turn and Stop WIP receipts.
- `swarm task manager-start --task-id <TASK_ID> --expected-rev <EXPECTED_REV>` — start a manager Attempt to plan an aggregate Task.

**agent session**
- `swarm launch [PROMPT]` — start an Agent using the named profile.
- `swarm send <AGENT> [text]` — send text to an existing Agent.
- `swarm resume <AGENT> [PROMPT]` — resume a retained native session, optionally with new input.
- `swarm steer <AGENT> [text]` — steer the exact active turn.
- `swarm inject <AGENT> [text]` — add context at the soonest available point or at a specified point.
- `swarm interrupt <AGENT>` — interrupt the controlled session or bind to a specific turn.
- `swarm compact <AGENT>` — compact an Agent's context at an idle boundary.
- `swarm approve <AGENT>` — approve a pending native request.
- `swarm deny <AGENT>` — deny a pending native request.
- `swarm answer --answers-file <PATH> <AGENT>` — answer a pending native question from a bounded JSON file.
- `swarm configure <AGENT_OR_TASK>` — set a live Agent's model or effort, or a Task Attempt's effort, for its next turn.
- `swarm wait [ID]...` — wait for a frozen set of child commands/turns with all/any semantics.

**observation**
- `swarm discover --profile <PROFILE>` — discover one page of native sessions through an explicit profile.
- `swarm harnesses` — list installed harness executables with versions.
- model catalogues: see the block Donor note for the canonical form.
- `swarm quota --harness <HARNESS>` — read provider-supported account quota with timestamp, scope, status and details when supported.
- `swarm attach --profile <PROFILE> --harness <HARNESS> --scope <SCOPE> --ref <REF>` — replay a retained observer attach by its original ID.
- `swarm heavy [AGENT]` — read heavy child-process episodes with per-Agent totals over a window.
- `swarm launch-queue [INTENT]` — read one launch intent or list pending launches and their wait reasons.
- `swarm ls` — list compact Agent summaries in your scope.
- `swarm top` — list compact Agent summaries with cached observations in your scope.
- `swarm show <AGENT>` — show one Agent.
- `swarm processes <AGENT>` — read one page of an Agent's process records.
- `swarm stats <AGENT>` — read an Agent's ephemeral process statistics.
- `swarm usage [AGENT]` — read bounded usage totals with explicit coverage for one Agent, project or tree.
- `swarm git-status <AGENT>` — read the current Git snapshot for an Agent's workspace.
- `swarm patch-digest <AGENT>` — digest an Agent's patch for review.
- `swarm diff <AGENT>` — read one bounded workspace patch.
- `swarm edits <AGENT>` — read one page of edits attributed to an Agent by native file-change hints.
- `swarm autonomy` — read Swarm autonomy counts for the last 24 hours (owner only).
- `swarm unarchive <AGENT>` — restore an archived Agent tree.
- `swarm watch [AGENT]` — follow new committed events; use --after to replay retained history.
- `swarm result <AGENT>` — read an Agent's retained turn results.
- `swarm history --view <VIEW> <AGENT>` — read a retained observer subject.
- `swarm who [--project <PROJECT>]` — show ordinary Agent workers and live Task `attempts`. An Attempt is confined to its Project. Each Attempt reports task, rev, gen, attempt_id, route and bounded changed_paths from the owned Workspace (dirty and committed since base). Check paths_complete before treating an empty list as clean.
- `swarm identity` — read your authenticated identity and allowed scopes.

**lifecycle**
- `swarm detach <AGENT>` — logically detach a retired observer binding from an Agent generation.
- `swarm stop <AGENT>` — stop an Agent.
- `swarm archive <AGENT>` — hide an idle or ended (stopped, failed or lost) Agent tree.
- `swarm delete <AGENT>` — delete stopped or failed Agent tree records after custody drains.
  When the frozen native store can cascade permanent deletion, the Owner must explicitly use
  `swarm delete <AGENT> --native-subtree <GENERATION>` (RPC: `native_subtree: true` and
  `native_subtree_generation: <GENERATION>`). This also authorizes
  native spawned sessions that were not observed by Swarm. The exact known child artifacts
  are reserved with the root and only individually confirmed effects are recorded as removed.
  Manager, automatic, and ordinary artifact cleanup cannot implicitly authorize that cascade.
  An unknown effect is not retried through another mechanism.

**hierarchy**
- `swarm reparent --parent <MANAGER> --generation <GENERATION> --parent-generation <PARENT_GENERATION> [AGENT]` — move one Agent subtree, or all children, to another manager (Owner only).
- `swarm handoff --to <TO> --generation <GENERATION> --to-generation <TO_GENERATION> --task-command <TASK_COMMAND> <FROM> [COMMANDS]...` — transfer task inputs, claims and children to an existing Agent.
- `swarm switch --generation <GENERATION> <FROM> [COMMANDS]...` — launch a new session and hand off task inputs, claims and children (Owner, or a manager Agent in its controlled scope).

**diagnosis**
- `swarm why <TARGET>` — explain why and where a command, Agent or turn failed (owner only).
- `swarm events` — read committed events from the retained history.

**git, bindings, worktree**
- `swarm git integrate --project <PROJECT> --base <BRANCH> <BRANCH>...` — merge local branches in a private checkout and run the project check.
- `swarm binding list --agent <AGENT> --generation <GENERATION>` — page retained task bindings for one Agent generation.
- `swarm binding get --agent <AGENT> --generation <GENERATION> --task-command <TASK_COMMAND>` — read a UTF-8 page of one retained task section.
- worktree cleanup: see the block Donor note for the canonical form.

**commands and turns**
- `swarm cmd show <COMMAND_ID>` — read one retained command by ID.
- `swarm cmd children <COMMAND_ID>` — read one bounded page of a retained command expansion.
- `swarm cmd resolve --reason <text> <COMMAND_ID>` — resolve an unknown command to its owner-asserted terminal state.
- `swarm cmd resolve-custody --generation <GENERATION> --reason <REASON> <AGENT>` — assert that an exact Failed Agent generation's entire process family exited.
- `swarm cmd settle-stopped` — preview or settle historical stops, linked Owner interrupt fallbacks and exact native reply receipts.
- `swarm cmd cancel <COMMAND_ID>` — withdraw one undispatched SEND with no native effect.
- `swarm turn resolve --generation <GENERATION> --turn-id <TURN> --status <STATUS> --reason <text> <AGENT>` — resolve an unknown turn to its owner-asserted terminal status.

**chat**
- `swarm chat organization` — read the grouped work projection for teams and ancestry.
- `swarm chat attach --project <PROJECT> [CHAT]...` — place chats under a retained project; placement only.
- `swarm chat detach [CHAT]...` — return chats to the no-project bucket; placement only.
- `swarm chat tag [AGENT]...` — replace the tag groups of Agents or chats.
- `swarm chat group --generation <GENERATION> --turn-id <TURN_ID> --revision <REVISION> --rule <TAG=LITERAL> <AGENT>` — replace one Agent's tags by applying literal rules to a retained turn.

**mail**
- `swarm msg inbox [ADDRESS]` — read one page of unread mail. A Task mailbox with `--thread` shows both directions of the retained conversation, including acknowledged deliveries.
- `swarm msg send [text]` — queue one message to the named recipients.
- `swarm msg show <DELIVERY> [AGENT]` — read one exact delivery without marking it.
- `swarm msg ack [AGENT]` — acknowledge exact delivery ids.

An active Attempt proposes with `swarm msg send --to task:<id> --thread contract:<name> "proposal"`. The recipient sees quoted peer mail with the sender, thread and delivery ID. Reply with `swarm msg send --to task:<sender-id> --thread contract:<name> --reply-to <delivery> "answer"`. Both can read `swarm msg inbox --thread contract:<name>` after acknowledgement. The Owner or authorized Project manager supplies either Task address to inspect that thread.

The Store freezes both Attempts, revisions and generations within one Project. A running recipient gets a live steer where supported. A parked or starting recipient, including a queued Task's retained parked executor, gets mail in its next eligible input. `--no-wake` skips the live offer. Mail alone never starts a turn. The Store marks the delivery presented and read on a confirmed steer or matching input receipt. A refused or unsupported steer leaves it eligible for the next input. An unknown outcome stays bound for readback. Only the current recipient can explicitly acknowledge its mail. A retained thread stays bound to the original pair even without `--reply-to`. After replacement or revision change, choose a new thread.

**inbox**
- `swarm inbox [AGENT]` — read Owner inbox items, or Agent mail for one Agent.
- `swarm inbox decide <ITEM> <CHOICE>` — apply a choice using the item reference printed by the inbox.
- `swarm inbox snooze <ITEM>` — hide this revision until its subject changes.
- `swarm inbox apply` — apply recommended actions for all current items of a kind or explicit reviewed refs.

**variables and claims**
- `swarm var set <KEY> [VALUE]` — write one variable, optionally guarded by its expected version.
- `swarm var get <KEY>` — read one variable value with its version and writer.
- `swarm var list` — page variable keys and their versions within a readable scope.
- `swarm claim set <GLOB> [AGENT]` — claim a project-relative glob for an Agent generation.
- `swarm claim list [AGENT]` — list live claims in scope.
- `swarm claim release <GLOB> [AGENT]` — release one live claim.

## Приёмка

Одна новая запись видна в RPC, поиске и вызывающих MCP-инструментах (`swarm_run`; метод чтения — также в `swarm_read`); запрещённый principal не вызывает handler; скрытый remote-метод недоступен через поиск и вызов. Мутация через `swarm_read` даёт `not_allowed` без вызова handler. CLI/MCP/desktop используют один клиент; desktop не зависит от eliot-daemon/бинарного крейта. Любой desktop `Checked` reply validator работает без регистрации plugin declarations; проверка adapter-specific inventory остаётся daemon-side. `harness.list` отдаёт UI projection из тех же зарегистрированных declarations, кеш ограничен data-dir/daemon boot/protocol, а local native-auth helper не содержит callback и сохраняет Owner session и receipt-before-start. Явный и автоматический запуск демона, операторские команды и CLI startup diagnostics используют клиентские helpers. Два первых запуска дают один демон, перезапуск и закрытие UI проверяются на реальном desktop. Порядок появления команд — [backlog.md](../backlog.md), сценарии [12, 17, 21](scenarios.md).
