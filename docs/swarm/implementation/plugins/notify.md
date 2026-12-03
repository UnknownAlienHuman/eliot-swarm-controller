# Уведомления владельцу

**Зачем.** Доставить владельцу сообщение о событии, которое требует внимания, включая отказ задачи, осиротевшую облачную сессию и неуспешное восстановление демона.

**Владеет.** Формированием безопасного текста и необязательными адаптерами каналов (например, системным уведомлением, email или Telegram). Само уведомление — обычный durable Envelope `to = owner`; отдельной сущности или автомата Notice нет.

**Вход/выход.** Вход — Task/Event/Stop или crash record. Выход — Envelope в inbox владельца с обычной Delivery. Необязательный внешний канал будит владельца или показывает ссылку на этот Envelope; он не заменяет inbox.

**Статус проверки.** Контракт inbox опирается на [core.md](../core.md) и [automata.md](../automata.md). Системные уведомления Linux/Windows и внешние каналы ещё не квалифицированы на машине владельца.

## Envelope владельцу

- Envelope владельцу создаётся при каждом ожидании: вход Task в held, Hold маршрута или аккаунта, закрытие dispatch, ревью или разбор той же моделью (independence = same_model), переквалификация версии харнесса. Текст называет причину, следующий автоматический шаг с его сроком и действие владельца, если оно нужно. Пока причина действует, запись остаётся в списке ожидающих (`swarm inbox`).
- Владелец сообщения всегда `to = owner`; его стабильный Envelope id связывает текст, основание и все доставки. Поля, дедупликация, срок и исход Delivery принадлежат общим схемам [core.md](../core.md) и [automata.md](../automata.md), здесь они не дублируются.
- Envelope содержит краткое очищенное summary и ссылку на локальное evidence, если она доступна. Secret value, JWT, provider token, полный stderr и сырое тело внешнего ответа не отправляются.
- Delivery в owner inbox получает `applied` только после явного подтверждения/прочтения владельцем. Простая отправка push-уведомления или email не означает, что владелец увидел сообщение.
- Плагин канала получает существующий Envelope id и текст для показа. Если для канала нужен результат доставки, это отдельная Delivery того же Envelope, а не новая Notice-запись или состояние.
- Crash record остаётся источником фактов при падении демона. После восстановления Store создаёт один idempotent Envelope владельцу со ссылкой на crash record. До этого ОС может показать best-effort сигнал; он не объявляется durable доставкой в Swarm inbox.

## Инварианты

- Уведомление только сообщает; авторизация и изменение состояния требуют отдельной команды владельца.
- Каждый текст проходит SecretScan/redaction до отправки. Ошибка redaction не даёт отправить тело.
- For a channel attached to an Envelope, commit the Envelope before sending its signal. Service failure evidence is owned by the OS manager while the daemon is down. `swarm status` can read a bounded restart exhaustion record with the reason and recovery action before the daemon returns. Startup imports the stable crash identity into one owner Envelope, then retires the pending record. [Offline status](../../../../crates/eliot/src/cli/daemon.rs#L434), [Startup import](../../../../crates/eliot-daemon/src/crash.rs#L231), [Store admission](../../../../crates/eliot-store/src/coordination.rs#L408).
- Никакой канал не обязан иметь доступ к живому демону, чтобы ОС сохранить crash record; создание Envelope и inbox Delivery происходит после восстановления Store.
- Системный сигнал и внешние каналы необязательны. Их секреты хранятся только при включённом канале; локальный режим может работать без отдельного почтового или мессенджерного аккаунта.
- Если внешний канал включён, его credential используется только каналом и не копируется агенту. В локальном режиме под одной ОС-учёткой это не защита от произвольного кода того же владельца.

## Пределы и отказы

- Адаптер ограничивает тело лимитом канала и явно отмечает обрезку. Текст без evidence не должен быть единственным источником диагностики.
- Внешний канал может дать best-effort wake или отдельную Delivery. Потерянный ответ остаётся unknown; повтор допустим только при идемпотентности канала или чтении того же сообщения.
- Ошибка канала не превращает Envelope в потерянный Notice и не создаёт вторую очередь; повторная политика относится к Delivery и общему Store.

## Приёмка

- После восстановления Store crash record создаёт один redacted Envelope владельцу; внешний сигнал может быть best-effort и не влияет на inbox.
- Повтор команды с тем же Envelope id не создаёт второе сообщение в inbox; состояние определяется общей Delivery.
- Ни в одном канале/журнале нет token, secret value или полного непроверенного stderr.
- Linux/Windows механизмы подтверждены на машине владельца; для macOS отображается unsupported и не заявляется фоновая доставка.

**Зависит от.** [core.md](../core.md), [automata.md](../automata.md), [security.md](../security.md), [runtime.md](../runtime.md), [daemon.md](../daemon.md), [cloud-agents.md](cloud-agents.md).

**Этапы.** Сбой демона квалифицируется на [этапе 6: Runtime агента и служба ОС](../../backlog.md#этап-6-runtime-агента-и-служба-ос); облачный orphan связан с [этапом 11](../../backlog.md#этап-11-облако-и-удалённый-mcp).

**Донор:** сверить crash record, возврат panic evidence и текущие системные service hooks: crates/eliot-daemon/src/crash.rs; платформенные конфигурации Linux/Windows. macOS/launchd не является текущей заявленной возможностью. Stage 6 source anchors at the opening base are `crates/eliot-daemon/src/crash.rs:191`, `crates/eliot-daemon/src/daemon.rs:557`, `crates/eliot/src/cli/autostart/linux.rs:290`, `crates/eliot/src/cli/autostart/windows.rs:112`.
