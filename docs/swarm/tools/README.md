# Скрипты проверок

> Приложение В v2.6. Скрипты вынесены в исполняемые файлы рядом: [check.py](check.py), [deps.py](deps.py), [scc.py](scc.py). Храповик для CI — [ratchet.py](ratchet.py) с порогами в [ratchet.toml](ratchet.toml); он запускает [codemap.py](codemap.py) и [target_docs.py](target_docs.py). Сборка документации из v2.6 — [split_v26.py](split_v26.py), [build_index.py](build_index.py), [build_backlog.py](build_backlog.py); [coverage.py](coverage.py) проверяет, что каждая строка v2.6 попала в документы.

Запуск:
- `python3 -I check.py ../implementation/automata.md` — актуальные канонические автоматы по таблицам. Архивная v2.6 не содержит всех обязательных полей нового checker.
- `python3 -I deps.py <корень репозитория>` — запрещённые рёбра крейтов.
- `python3 -I scc.py <src-dir> [предел]` — все SCC размера ≥ 2 и максимальный размер; `--json` даёт машинный результат, `--revision <git-ref>` читает источник из Git без второго worktree.
- `python3 -I docs/swarm/tools/codemap.py` из корня репозитория — манифест судьбы старого кода [code-map.toml](../code-map.toml), подробно в разделе «codemap.py» ниже. Без аргументов проверяются закрытые этапы и наименьший незакрытый этап. `--stage N` печатает и проверяет этап N как preview; `--open-stage N` перед открытием проверяет, что N — следующий незакрытый этап.
- `python3 -I docs/swarm/tools/target_docs.py` из корня репозитория — ссылки на текущий Rust-код в целевых документах.
- `python3 -I docs/swarm/tools/ratchet.py` из корня репозитория — все проверки и сравнение порогов с базовой веткой (`GITHUB_BASE_REF`, `SWARM_RATCHET_BASE_REF` или локальный `main`). CI загружает полную историю, чтобы база была доступна.
- Пересборка документов: `python3 -I split_v26.py ../archive/spec-v2.6.md ..`, затем `build_index.py` и `build_backlog.py` с теми же аргументами, затем `coverage.py`. Пересборка затирает ручные правки в собранных файлах: после того как документы начали жить своей жизнью, правьте их напрямую, а скрипты сборки оставьте как историю.

---

## Приложение В. Скрипты проверок

Скрипты на Python 3 без внешних библиотек. Читают файлы и ничего не пишут. Результаты в разделах 14 [↗](../INDEX.md#карта-разделов) и 14а получены ими на коммите 541507c4; в 2.6 scc.py научился видеть use crate::{…} и super::, deps.py — зависимости целевых платформ, поэтому числа выросли: код не изменился, скрипты стали точнее.

### check.py — автоматы

The ratchet passes `--reducer` to compare the Task and Attempt tables with
`cargo run --locked -p eliot-core --example reducer_table`. The example needs
only Cargo and the pinned Rust toolchain. The check builds it in Cargo's
default target directory (or `$CARGO_TARGET_DIR` when set) and reads its JSON
from stdout, so consecutive runs reuse compilation artifacts. It expands grouped source states
and resolves `=` to the source state. Named hold destinations keep their
reason. Refusal rows are outside the lifecycle comparison. A guard uses its
literal label or the label in a `<!-- reducer: label -->` suffix. The suffix
also makes the check catch removal of a whole source and event pair from the
export. Counts include expanded source states. Stage 4 owns the deferred
cancel rows for integration holds and `integrating`. Equal rows do not prove
equal guard semantics.

Использование из корня: `python3 -I docs/swarm/tools/check.py docs/swarm/implementation/automata.md`. Скрипт читает события и переходы из канонических таблиц, проверяет достижимость, разрешённые пары, перечисленные числовые/конечные разбиения, fencing и правила счётчиков. Некоторые проверки используют именованные правила конкретных событий; при изменении контракта нужно обновлять таблицы и соответствующий checker. Свободный текст условий не является формально исполняемым языком.

Числовое сравнение сохраняет conjunction одной строки и названные признаки children/session/result/queue; непонятый текст ограничивает сравнение одинаковым текстовым scope. Полнота интервала проверяется для одного счётчика в таком scope; несколько связанных счётчиков не считаются произвольным декартовым произведением. Pending-пути явно перебирают cancel/edit/budget/owner_stop и возможность resume; Verdict/Gate проверяют известные виды. Это ограниченный разбор текущего контракта, не универсальный язык guards и не замена смыслового review.

### deps.py — граф крейтов

Текущий скрипт читает workspace members и обычные/build зависимости, включая target-specific секции. Проверяет разрешённые внутренние рёбра из GRAPH.md и отдельное правило rusqlite только в Store, в том числе в dev-dependencies. Сам deps.py сообщает все нарушения; ratchet разрешает лишь точные строки allowed_violations из baseline. Это не проверка графа Cargo features или полного Rust type graph.

Реализация этапа 0, владелец — архитектурные CLI: dependency alias разрешается через `package`, у `workspace = true` — через workspace.dependencies, прежде чем сравнивать реальные имена пакетов. Повтор одного ребра в нескольких cfg-секциях считается один раз. Все объявленные target-секции читаются независимо от ОС запуска; обычный внутренний dev-edge не смешивается с production/build графом, запрет rusqlite применяется ко всем видам зависимости. Пустой граф без нарушений — 0; нарушения — 1; отсутствующий/невалидный manifest или неразрешимое имя workspace member — явная диагностика и ненулевой выход, не чистый граф.

Принимаемые случаи: разрешённое ребро, разрешённый target-specific edge, alias к разрешённому package, отсутствующая внешняя зависимость из ONLY_IN. Отклоняемые: plugin → plugin, desktop → daemon/Store, core → внутренний крейт, rusqlite вне Store даже под cfg/dev, новое исключение ratchet или оставленное исключение для уже исчезнувшего ребра. Эти случаи задают поведение реализации; новые fixtures/test-run отложены по политике владельца.

### scc.py — циклы модулей

Скрипт собирает текстовый граф верхнеуровневых Rust-модулей по `crate::`, вложенным `use crate::{...}` и корневому `super::`, затем считает SCC. Комментарии (включая вложенные block comments), обычные/raw строки и char literals не образуют рёбер; пробелы вокруг `::`, ASCII-имена с заглавной буквой и raw identifiers поддержаны. Не-ASCII/неподдерживаемое имя файлового модуля даёт явный отказ, не пустой граф. Соседние подмодули одного верхнего модуля не являются отдельными узлами. Макросы, динамическое разрешение имён и cfg-комбинации полностью не моделируются. Ratchet ограничивает максимальный размер и состав SCC по правилу ниже; это проверка текстового графа, не доказательство отсутствия произвольных Rust-зависимостей.

В ratchet.toml таблица `cycle_members`: ключ — относительный src-dir, значение — список SCC, каждая как отсортированный список имён модулей. Записываются только компоненты размера ≥ 2; одиночный модуль и self-reference не создают цикл между модулями. Эталон берётся из основной ветки тем же способом, что текущий ratchet baseline. Начальный состав формируется из исходников базового SHA `e251d0da` и проверяется тем же анализатором через Git archive; таблица в первом PR сама не может разрешить новый цикл. После появления таблицы будущие PR сравниваются с сохранённым составом основной ветки.

Каждая текущая SCC должна быть подмножеством одной эталонной SCC. Разбиение или уменьшение допустимо; объединение двух прежних SCC, новый участник и замена участника при том же размере — ошибка. Таблица должна точно совпадать с наблюдаемыми SCC; после уменьшения baseline в том же PR сужается до нового состава; каждое новое исключение baseline должно быть подмножеством одного старого, исчезнувшие удаляются. max_cycle остаётся дополнительным числовым пределом, его повышение запрещено. Это правило не доказывает отсутствие новых рёбер внутри уже разрешённого цикла.

Граничные случаи: пустой src-dir/граф без циклов дают максимальный цикл 0; одиночные узлы не нарушают предел 0. Порядок файлов/обхода не влияет на отсортированный результат. Отсутствующий src-dir, нечисловой/отрицательный предел, повреждённый baseline — диагностический ненулевой выход. Ключевой regression: baseline `[a,b,c]`, новый цикл `[a,b,d]` отклоняется при прежнем размере 3; `[a,b]` допускается с уменьшением baseline, два старых независимых цикла нельзя объединить. Эти случаи описаны для реализации, а не объявлены пройденными тестами.

### Реестр владельцев Store (этап 1)

Первый реестр создаётся на этапе 1 в `docs/swarm/tools/store-owners.toml` из актуальной схемы и реальных DML writers. Это отдельный пункт реализации этапа, не отсутствующее готовое доказательство. Формат записи: `[[table]] name, owner, legacy_writers, callers`; name — SQL table, owner и legacy_writers — точные относительные `.rs` пути внутри eliot-store, callers — существующие daemon-модули, вызывающие API владельца. Callers нужны для ревью миграции, а не дают право выполнять SQL.

Реестр охватывает таблицы текущей живой схемы, не каждое историческое имя миграции. DDL/перенос данных в schema migration и тестовые fixtures помечаются как migration/test и не становятся production owner. Owner выбирается по предметной ответственности из core.md и существующему Store API; старые Goal/Rule таблицы до их этапа сохраняют существующего владельца. Не нужно создавать модуль на каждую таблицу или заранее переносить весь SQL.

На первом PR реестр фиксирует точные дополнительные writers как legacy_writers; после этого ratchet сравнивает множества `(table, writer)` с основной веткой и допускает только сокращение. Новая таблица получает одного owner и пустое legacy_writers. Новый/неразобранный динамический writer требует явного разбора источника и не считается автоматически допустимым. Проверка входит в ratchet на этапе 1; форматирование/поиск SQL не выдаётся за полный Rust call graph. Исчезнувший writer удаляется из baseline вместе с его вызовами. Изменение owner — перенос всех затронутых DML/callers в одном срезе; вторую записываемую копию таблицы не создают.

On first registration, the checker derives the baseline from Git source. Existing migration-only tables and trigger-maintained projections record the module responsible for their schema or read API, even when that module issues no production DML. Caller paths are checked for existence and their API use is reviewed against the daemon source.

### target_docs.py — ссылки в целевых документах

Проверяет `backlog.md` этапов 1–12, `implementation/**/*.md`, `ARCHITECTURE.md` и `GRAPH.md`. Ищет пути `.rs` с номерами строк, квалифицированные Rust-пути на строках, названных в `code-map.refs`, и старые Rust-символы, явно внесённые в поля `symbols` code-map. Для каждого этапа 1–12 проверяет наличие и непустое содержание полей `Цель`, `Что появляется`, `Что удаляется`, `Критерии приёмки`, `Зависимости` и `На реальной машине`. В каждом implementation-файле разрешён один отдельный абзац `Донор:`, в котором можно назвать исходные файлы и символы.

Исторические STATUS/archive, AGENTS/RULES и документация скриптов не входят в область проверки. Guard проверяет только явные пути и символы; он не находит незаписанные в code-map старые имена и не является полным графом вызовов Rust.

### codemap.py — судьба старого кода

Читает [code-map.toml](../code-map.toml) и дерево `.rs` в crates/, plugins/, apps/, build/. Что проверяется:

- Формат записи: ключи path, fate, stage, why, take, target, src, edits и необязательный whole_file; fate из keep | donor | rewrite | delete; stage 0..12; src из списка; why и take не пустые; у keep и donor есть take.
- target (кроме delete) — файл внутри docs/swarm/implementation/. Абсолютный путь и `..` отвергаются. `delete` — только файл; каталоги пишутся с `/` на конце и могут иметь судьбу keep, donor или rewrite.
- Путь записи относительный и не повторяется. Если путь отсутствует в дереве, для fate delete/donor это удалённый исходник, запись остаётся в манифесте (у donor сохраняются target/take); для keep/rewrite — ошибка.
- Каждый `.rs` в crates/, plugins/, apps/, build/ покрыт самой длинной подходящей записью (файл или каталог). Файл вне покрытия — ошибка.
- Рёбра учитывают `use`, `pub use`, `mod`, `#[path]`, пути к символам, glob-импорты, вызовы bare-символов из glob и часть вызовов методов. Закрытие ребра к fate delete или donor этапа N должно быть подтверждено удалением исходного файла до N, `whole_file = true` у полной замены rewrite/donor до N, либо `edits` со stage не позже N и совпадающим refs или symbols.
- `edits = [{ stage = N, what = "...", refs = ["crates/name/src/file.rs:12-14"], symbols = ["module::name"] }]`. Нужны непустые stage (0..12) и what; refs и symbols необязательны для описания, но без них edit не закрывает ребро. `what` — пояснение для человека, не машинное доказательство. `refs` указывает строку/диапазон, `symbols` — Rust-имя или путь имён; одиночный символ совпадает с последним сегментом ссылки.
- `whole_file = true` разрешён для fate rewrite или donor, у которых есть target. Поле означает, что меняется целый исходный файл, поэтому все его старые исходящие ссылки исчезают. Fate rewrite/donor без этой отметки не закрывает несвязанные рёбра автоматически; fate delete закрывает их, когда исходный файл удалён.
- Закрытый этап (все пункты backlog.md отмечены) и файл с fate delete или donor этого этапа в дереве — ошибка.
- Обычный запуск проверяет рёбра закрытых этапов и наименьшего незакрытого этапа. `--stage N` добавляет N к проверке и печатает судьбы/edits этапа как preview; `--open-stage N` проверяет, что N — следующий незакрытый этап.

Границы:

- Method calls use a receiver inferred from a parameter, typed local or simple constructor. A common method name such as `push` or `entry` needs a non-standard receiver with one defining file. Other method names may fall back to a single defining file when receiver inference is inconclusive.
- Macro invocations use their own lookup. A custom macro must resolve to one `macro_rules!` definition file through its path, an import or a crate export. Standard macros such as bare `matches!` never resolve through a same-named function. The scanner preserves explicit import edges and does not expand macros, follow string paths or perform Rust type checking.
- Верность судьбы по коду не проверяется: записи с src = inferred исполнитель сверяет при открытии этапа.
- Правки, не занесённые в refs или symbols, машинно не подтверждаются. Статическая карта не доказывает, что поведение изменено так, как задумано.
- Удаление явной записи сравнивается с базовой веткой: путь, бывший в базе и пропавший сейчас, — ошибка, если он остался в дереве или запись была delete/donor (такие записи остаются после удаления файла). Ratchet называет удалённые пути.

Новые файлы: новый `.rs` внутри покрытого каталога регистрации не требует; вне покрытых каталогов — запись, иначе скрипт падает. Новый каталог получает одну запись, но путь должен существовать в дереве.

`--stage N` печатает все записи со stage N (любой fate) и все `edits` со stage N. Файлы, покрытые каталогом, отдельно не перечисляются.

## Ручная проверка Rust

Workflow Rust запускается вручную через Actions либо добавлением метки `rust-clippy` к PR. Проверяется точный head SHA, записанный в событии запуска; в логе показаны commit/tree. Метка запускает только `cargo fmt --check` и Clippy поддерживаемых пакетов на Linux и Windows. Последующие push не запускают Rust автоматически: для нового SHA метку снимают и добавляют заново. Полная сборка и существующие тесты доступны только через явный `full_validation=true` в ручном workflow после готовности продукта; по умолчанию они выключены. Architecture ratchet остаётся отдельной проверкой каждого PR/push main.
