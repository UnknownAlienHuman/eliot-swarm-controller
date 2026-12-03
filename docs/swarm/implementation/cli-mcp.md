# CLI, реестр METHODS, MCP и eliot-client

> Целевой контракт v2.6, уточнён 02.12.2026. [Архитектура](../ARCHITECTURE.md), [граф](../GRAPH.md), [удалённый вход](remote-mcp.md).

**Зачем.** Операция объявляется один раз и одинаково проверяется при вызове из CLI, MCP и desktop.

**Владеет.** Контрактом METHODS/Checked/ErrorCode в eliot-core; диспетчеризацией и правами на стороне демона; клиентским протоколом, подключением и запуском демона в eliot-client. CLI-грамматика и Fluent UX остаются отдельными потребителями реестра.

**Вход.** Команда CLI, MCP tool call или действие desktop; типизированные аргументы и аутентифицированная identity.

**Выход.** RPC через eliot-client с устойчивым id, структурированный результат или отказ. Сигналы агента при недоступном демоне — долговечный приём своим runtime, явно отличный от применения в Store.

**Инварианты.** Проверка principal до обработчика; remote-метод дополнительно требует Grant; реестр не исполняет присланный код; deadline не отменяет принятый эффект; desktop не линкует демон и не открывает Store.

**Зависит от.** [core.md](core.md), [store.md](store.md), [daemon.md](daemon.md), [runtime.md](runtime.md).

**Статус.** Целевой контракт этапа 1; количество методов прежнего кода не является требованием нового API. [STATUS.md](../STATUS.md) хранит границы проверенного.

Донор: `crates/eliot-daemon/src/router/discovery.rs` (METHODS и is_mutation_id_method), `daemon.rs`, `startup.rs`, `platform/data_dir.rs`, `platform/windows.rs`, `platform/unix.rs`; `crates/eliot-core/src/api/harness.rs`, `instructions.rs`, `agent_requests.rs`, `observe.rs`; `apps/swarm-desktop/src/client.rs`, `profiles.rs`, `vendor_sign_in.rs`; root registration в `crates/eliot/src/lib.rs`. CLI на базе `8e3502d5`: `crates/eliot/src/cli/args.rs:37–64,583–645` (clap, flags, exit codes, текстовый ввод), `support.rs:259–295,346–375,423–521` (id, submit, wait, вывод), `waits.rs:184–245`, `reads.rs:1383–1552` (bounded read retry и watch), `update.rs:835–840` (служебный код 130), `crates/eliot/src/main.rs:16–26,79–180,269–278` (порядок старта, выбор runtime и ошибки). Identity/env: `crates/eliot-daemon/src/daemon.rs:2700–2825` (проверки роли и owner fallback), `config.rs:3239` (резервные имена env), `scripts.rs:251` и `plugin_host/host.rs:4016` (очистка роли и запрет fallback). Пределы: `crates/eliot-daemon/src/daemon.rs:42` (локальный RPC 4 МиБ), `crates/eliot-core/src/diagnostics.rs:58` (diagnostics 16 КиБ), `crates/eliot-core/src/limits.rs:5–12` (другие transport/text budgets). Детали выноса и вызывающие — [code-map.toml](../code-map.toml). Stage 7 source anchors: committed wait projection at `crates/eliot-store/src/owner_inbox.rs:2855`, exact budget approval at `crates/eliot-store/src/task_attempts.rs:332`, and scoped detector steer at `crates/eliot-daemon/src/router/command/task_execution.rs:497`.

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

## CLI для консоли и автоматизации

Это требования к переносу CLI на этапе 1, а не утверждение о готовом поведении. В базе `8e3502d5` уже есть clap, `--json`, caller-retained id, bounded read retry и коды 0–7. Не хватает общего машинного renderer ошибок, file/stdin ввода для сообщений и согласованного поведения при ошибках вывода. Явный `--help` уже завершается до Tokio/демона; пустой вызов ещё разрешает data-dir перед help. Эти различия сохраняются как основание правки, а не как новый список статуса.

### Грамматика и ввод

- Использовать существующий Rust/clap: ручное дерево подкоманд переводит типизированные аргументы в DTO из METHODS. Новые команды группируются как `swarm <объект> <действие>`; существующие имена и короткие формы не переименовываются молча. Подсказка при опечатке предлагает допустимую команду, но не исполняет исправление; неизвестный метод, флаг, неоднозначный селектор и конфликт аргументов отклоняются до эффекта.
- `--help`, `-h`, `--version`, `swarm help <команда>` и пустой `swarm` работают локально. Help содержит смысл результата, обязательные аргументы, пример, режим ожидания и exit codes; показывает только подключённые команды. Help/version остаются текстовыми запросами с кодом 0, в том числе рядом с `--json`. `--` завершает разбор опций. Внешнему процессу передаются отдельные native argv; shell-строка из пользовательского текста не собирается.
- Для команд с телом сообщения поддержать взаимоисключающие позиционный текст, `--text-file PATH`, `--text-file -` (stdin). У команды с обязательным телом выбран ровно один источник; у команды с необязательным телом отсутствие сохраняет прежний смысл. Stdin читается только по явному `-`, до RPC, с пределом размера и обработкой EOF/ошибки; буквальный файл `-` указывается как `./-` или `.\-`. Тело — UTF-8, максимум существующих 512 КиБ; проверка считает байты после кодирования, не символы. Начальный UTF-8 BOM file/stdin считается маркером кодировки и снимается один раз до проверки тела; чтение ограничено лимитом тела, тремя байтами возможного BOM и одним байтом для обнаружения превышения. Невалидный UTF-8, включая UTF-16 с BOM, отклоняется; угадывания кодировки или автоматической перекодировки нет. Завершающие переводы строк сохраняются, CRLF не нормализуется; семантическая валидация одинакова для argv/file/stdin. Path/argv сохраняют native представление и не проходят через lossy UTF-8; `--source` остаётся ссылкой на материал, не источником текста.
- Клиентские опции с несколькими источниками явно описывают приоритет: флаг → документированная переменная окружения → клиентская настройка → default. Невалидное явно заданное значение даёт ошибку, не скрытый fallback. Это не меняет владельца серверной конфигурации. Контекст проекта разрешается для каждого вызова из явного селектора или однозначной привязки worktree; глобального «последнего выбранного проекта» нет. Identity/роль Attempt берутся из аутентификации, а не из имени проекта или переменной окружения.
- Completion генерируется из того же clap-дерева; базовая генерация для Bash, Zsh, Fish и PowerShell не подключается к демону и не запускает плагины. Динамические подсказки, если понадобятся, ограничены временем и разрешённым read-only каталогом, без auto-start и побочных эффектов. Собственный shell parser, DSL или NLP-диспетчер для базового CLI не нужен.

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

Launcher передаёт argv prefix и хвост после `--` отдельными native аргументами; stdin/stdout/stderr наследуются, exit status расширения не переосмысляется таблицей встроенных RPC-команд. Windows `.cmd`/`.bat` в первом срезе явно unsupported, автоматического shell fallback нет. Произвольный stdout расширения не является DTO Swarm, глобальный `--json` для такого запуска отклоняется; флаги Swarm распознаются только до `--`, после него даже `--json` передаётся самому расширению. Дополнительный handshake/manifest-протокол не вводится: расширение, вызывающее Swarm, использует совместимость и полномочия существующего публичного API. Новый Rust ABI или второй каталог METHODS не нужен.

Расширение остаётся foreground-программой. На Linux после закрытия клиентских ресурсов CLI заменяет себя через [exec](https://doc.rust-lang.org/std/os/unix/process/trait.CommandExt.html#tymethod.exec), сохраняя foreground process group, stdio и обычную доставку сигналов; при ошибке exec завершает вызов без fallback. На Windows клиент запускает ребёнка в общей консоли, ждёт его завершения и закрывает process handles; консольный Ctrl-C не посылается повторно вручную. Родитель завершает ожидание после ребёнка, а не бросает его при собственном уведомлении Ctrl-C. Возвращаются все 32 бита Windows exit status через [платформенный путь завершения](https://doc.rust-lang.org/std/process/fn.exit.html#platform-specific-behavior), без усечения до u8; ресурсы освобождаются до final exit. Это не отсоединённый runtime и не гарантия остановки потомков произвольной внешней программы. Профиль с обязательной дополнительной custody запускается только при подтверждённой поддержке этих требований выбранным путём, иначе — явный unsupported. Смерть расширения не отменяет уже принятых им RPC. Права ОС и same-user граница остаются по [security.md](security.md); WASM-host, marketplace и автообновление не требуются.

### Источники решений

Сверка документации и указанных срезов исходников — 02.12.2026. Прочитаны точки разбора, диспетчеризации, вывода и расширения, названные ниже; полного аудита всех доноров или сравнительного benchmark не было. Это образцы поведения без импорта чужого кода. В исследованной базе закреплён Rust 1.99.1, lockfile разрешает clap 4.6.7 и Tokio 1.54.1 (manifest допускает Tokio с 1.53.2). Зависимости этим документом не обновляются; новую библиотеку добавляет PR реализации после проверки лицензии и совместимости.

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

Грамматика CLI описывается вручную и разбирается clap; команда вызывает запись METHODS. MCP предоставляет ровно два инструмента:

- `swarm_search(query)` — разрешённые методы, краткое описание и схема аргументов;
- `swarm_run(command, args)` — проверка схемы/полномочий и вызов того же диспетчера.

Это вызов зарегистрированных методов, не исполнение присланного JavaScript/Rust. Для remote_manager одновременно нужны principals, remote=true и действующий Grant для метода/проекта. SWARM_TASK, SWARM_GEN и SWARM_RUNTIME_SOCK — метки/адреса; полномочия выводятся из handshake с credential данного Attempt по [runtime.md](runtime.md), включая attempt_id. Одного peer UID или знания адреса недостаточно; агентский клиент не читает owner token.

| Действие | Целевое поведение |
| --- | --- |
| send / note / done / blocked | Команда агента с id; done запускает проверку, не ставит Task done |
| check / merge | Проверка кандидата либо постановка в очередь; не обходят gate |
| console / bg | Сессия и фоновые процессы через свой runtime/custody |
| inbox / approve | Inbox reads current Task waits, claim blockers, Holds and Gates with the reason, next automatic step and owner action. Approval or rejection binds the specific Gate and its current subject and revisions. Read the outcome by the original decision id. |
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

| Метод | Допуск и аргументы | Результат |
| --- | --- | --- |
| task.create | owner, либо допустимый project trigger; устойчивый id, полная definition. `definition.mode` — `direct` по умолчанию или `aggregate`; aggregate имеет `kind=report` и создаётся в `held(children)` с `plan_ready=false` | Созданная Task с rev и budget_root_id; повтор id возвращает тот же результат |
| task.done | Current authenticated Attempt. `{id, text?}`. CLI `swarm task done`. | Records the scoped completion submission and returns its Event sequence. Result verification belongs to Stage 3 item 6. |
| task.note | Current authenticated Attempt. `{id, text}`. CLI `swarm task note`. | Records the scoped note submission and returns its Event sequence. |
| task.blocked | Current authenticated Attempt. `{id, text}`. CLI `swarm task blocked`. | Records the scoped blocker submission and returns its Event sequence. The controller interprets blocker types in a later slice. |
| task.manager.start | Явное назначение; по умолчанию менеджера цели назначает controller. Owner либо текущий ProjectAssignment manager для проекта; `{id, task_id, expected_rev}`. Только второй вариант требует действующую project lease | Один bounded manager Attempt на том же goal budget; сохраняет источник полномочия, не создаёт analyst split или отдельный child Task |
| task.plan | текущий manager Attempt; `{id, task_id, rev, gen, attempt_id, full_next_child_set}`. Полный набор содержит retained child id/rev и новые definitions, allocations и criteria mapping | `accepted_pending` с `plan_pending_id`; manager останавливается и drain-ится, после чего controller атомарно применяет один edit `rev+1` и создаёт дочерние Task только после финального учёта usage. Повтор того же id сохраняет те же child ids |
| task.edit | owner либо назначенный manager в пределах scope/бюджета; expected_rev, полная проверенная definition. Изменение parent доступно owner, требует expected_rev обоих родителей, quiescent subtree и того же budget_root_id | Применённая rev+1 либо accepted_pending с pending_edit_id; aggregate остаётся aggregate. Reparent и проверка scope/ролей существующих детей атомарны; при уже ожидающей иной правке — edit_pending, без перезаписи тела |
| task.gate.get | Owner, Task id | Read the current Gate identity, subject, revisions and decision state. |
| task.gate.decide | Owner, operation id, Task id, expected rev, Gate id, optional rejection reason | Admit the merge decision and retain its outcome by operation id. Approval authorizes the worker to recheck the exact Step. Rejection returns the Task to the scoped continuation or fresh claim. |
| task.cancel | owner; expected_rev, reason | Принятый cancel либо pending cancel во время уже отправленного эффекта; done-публикация не откатывается |
| task.stop | owner; expected_rev, reason | Owner-пауза или pending owner_stop; сохраняет исходную причину hold |
| task.resume | owner; expected_rev | Снимает только owner_stop, затем перепроверяет исходный hold/этап; не обещает немедленный запуск |
| task.infra_fixed | Owner; `id`, `task_id`, `expected_rev`. CLI `swarm task infra-fixed --task-id <TASK_ID> --expected-rev <REV> --id <ULID>`. | Confirm repair of the current `held(infra)` cause. The Store rechecks custody and returns the retained response on exact replay. The controller can also clear a recorded base-fetch hold after the approved origin probe succeeds. |
| task.verdict | назначенный reviewer или analyst; kind=review/analysis, exact subject, verdict, note/evidence | Сохранённый Verdict и переход либо Gate analysis_verdict/accept_review; executor не подтверждает свою работу |
| config.edit / routes.edit / workflow.edit | owner; expected_rev, проверенное целое определение | Новая ревизия и export_pending; старое определение остаётся при отказе |
| routes.get | Owner, no arguments | Accepted routes definition and `routes_rev`. Revision is 0 before first acceptance. |
| workflow.get | Owner, no arguments | Accepted workflow definition and `workflow_rev`. Revision is 0 before first acceptance. |

Use `swarm task gate --task-id <ID>` to read the active Gate and `swarm task gate-decide --task-id <ID> --expected-rev <REV> --gate-id <GATE_ID> --id <ULID>` to approve it. Supply `--reject <REASON>` for rejection. Repeat the original decision and id to read its admitted outcome.

`task.create` requires `definition.project_id` to name a registered Project. The Project binding is part of the definition digest and exported `task.md`, is visible in `task.get`, and stays immutable through `task.edit`. The CLI takes the registered Project ID from `swarm task create --project`.

`ProjectAssignment` остаётся отдельной project-manager lease/claim; он не является folder assignment и не превращается в Task manager Attempt. Обычный чат без Task сохраняет свои Agent команды, handoff/switch, project transfer и configure API; Task/Gate привилегии и бюджет применяются только к Task scope.

Review допускает accept/reject; требование доработки — reject с конкретными замечаниями. Analysis допускает только решения для данного AnalysisSubject из [automata.md](automata.md). Verdict по integration_unknown может предложить сверку, но не объявить push успешным. Неверная роль, kind или subject возвращает соответственно `not_allowed`, `invalid` или `stale_subject` до reducer без изменения счётчиков. Повтор того же id возвращает прежний ответ; changed id digest — id_conflict; expected_rev не совпал — stale_revision. В ответе принятой команды есть текущие task/rev/state и pending, поэтому «записан stop» не путается с «процесс уже остановлен».

Отложенные edit и plan хранят полное тело в admission-записях; Task ссылается на них через pending_edit_id/plan_pending_id. Read result по исходному id различает accepted_pending, applied_revision, rejected, superseded, follow_up_task_id и suppressed_by_cancel. Конфликт второго edit/plan не увеличивает rev и не теряет принятую запись. План применяется только после drain manager Attempt; budget allocations и окончательное child creation атомарны с edit. Правила выбора исхода, бюджета follow-up и приоритета cancel — [automata.md](automata.md#отложенная-правка-определения).

Owner cancel/stop/resume/unblock используют резерв admission из [store.md](store.md). При полном диске `task.stop` может сообщить best-effort физическую остановку отдельно, но durable-результат остаётся unavailable/unknown до сверки id. Доступ к локальному проекту не требует remote Grant, Cloudflare или GitHub App.

## Приёмка

Одна новая запись видна в RPC и обоих MCP-инструментах; запрещённый principal не вызывает handler; скрытый remote-метод недоступен через поиск и вызов. CLI/MCP/desktop используют один клиент; desktop не зависит от eliot-daemon/бинарного крейта. Любой desktop `Checked` reply validator работает без регистрации plugin declarations; проверка adapter-specific inventory остаётся daemon-side. `harness.list` отдаёт UI projection из тех же зарегистрированных declarations, кеш ограничен data-dir/daemon boot/protocol, а local native-auth helper не содержит callback и сохраняет Owner session и receipt-before-start. Явный и автоматический запуск демона, операторские команды и CLI startup diagnostics используют клиентские helpers. Два первых запуска дают один демон, перезапуск и закрытие UI проверяются на реальном desktop. Порядок появления команд — [backlog.md](../backlog.md), сценарии [12, 17, 21](scenarios.md).
