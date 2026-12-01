# Нативный адаптер Codex app-server

**Зачем.** Даёт функции Codex, которых нет в ACP v1: steer активного хода, точный interrupt и добавление элементов в историю треда.

**Владеет.** JSON-RPC транспорт к app-server; привязка native thread/turn ids к Runtime; отображение hooks и ошибок на общий контракт runtime.

**Вход и выход.** Общий контракт из [README.md](README.md). Внешний API использует thread/start или thread/resume, turn/start, turn/steer и turn/interrupt; stream events переводятся в turn/tool/error events.

**Статус проверки.** App-server документы сверены 2026-12-01; адаптер не запускался в доступной проверке.

## Контракт API

- describe публикует resume, steer, interrupt, hooks и inject_items только для закреплённой версии, где каждую возможность подтвердили.
- start создаёт thread и первый turn. Runtime сохраняет thread_id и активный turn_id; сообщения связываются с Envelope id и ревизией Task.
- Для текущего хода адаптер вызывает turn/steer с expectedTurnId активного turn. Если API явно вернул -32600 «no active turn to steer», это подтверждение, что steer не принят: адаптер запускает turn/start с тем же Envelope. При таймауте, обрыве или неопределённом ответе fallback запрещён; Delivery становится unknown.
- turn/interrupt вызывается с {threadId, turnId}. Попытка считается подтверждённой после завершения turn со статусом interrupted и дочитывания event stream; только тогда runtime сообщает stopped.
- thread/resume восстанавливает сохранённый тред по thread_id. Возможность продолжения должна быть объявлена; если она исчезла, нужен явный replace_executor, а не новая сессия под старым Attempt.
- thread/inject_items может добавить записи в историю без нового хода. Поведение при активном ходе в документации не определено; адаптер не использует его для текущей доставки и не объявляет steer на этом основании.
- Stop и прочие hooks переводятся по [hooks.md](../hooks.md). Поддержка onFailure и поведение при её ошибке не считаются гарантией безопасности.

## Инварианты и отказы

- Гонку завершения хода закрывает только явный -32600; неизвестный исход не превращается в новый turn.
- Внешние RPC не повторяются после неопределённого ответа. Классификация provider restriction требует структурированного кода/поля и передаётся в routing; обычный текст даёт Stop с reason = provider_hint и не ставит Hold.
- Квотные поля app-server в проверенной документации не найдены на 2026-12-01; неизвестная квота не синтезируется чтением файла авторизации.
- Ошибка авторизации или доверия проекта блокирует claim на route через doctor; ожидающий запрос разрешений харнесса не одобряется автоматически ([security.md](../security.md)).
- Ответы JSON-RPC сохраняют effect: none только при явном отклонении до эффекта, applied при подтверждённом принятии, unknown при потерянном ответе.

## Пределы

Общий предел кадра — 8 МиБ от плагина и 1 МиБ от демона. Сроки RPC/хода берутся из runtime deadlines; они не продлеваются из-за steer или hook. Число одновременных ходов на Workspace ограничено общим инвариантом «один живой Runtime на Workspace» в [automata.md](../automata.md).

## Внешние факты и проверка

Документация app-server указывает, что turn/steer требует expectedTurnId и завершается ошибкой, когда активного хода нет; turn/interrupt завершает ход interrupted; thread/resume продолжает thread по id. thread/inject_items добавляет в историю, но работа во время активного хода не описана. Источник: https://learn.chatgpt.com/docs/app-server.md, сверено 2026-12-01; запуском в этой проверке не подтверждено.

Схема хуков в той же проверке перечисляла Stop и другие события, но семантика onFailure для Stop не была подтверждена. Источник: https://learn.chatgpt.com/docs/hooks.md, сверено 2026-12-01; поведение при ошибке требует прогона на установленной версии.

## Приёмка

- Прогон на закреплённой версии подтверждает steer, явный -32600 fallback, interrupt и resume.
- При потерянном ответе нет второй отправки; общий Delivery остаётся unknown до сверки.
- Расширение capability inject_items допускается только после фактической проверки поведения в активном ходе.
- Проверка доверия/песочницы Codex выполняется до первого claim, как описано в [security.md](../security.md).

**Зависит от.** [README.md](README.md), [runtime.md](../runtime.md), [automata.md](../automata.md), [routing.md](../routing.md), [hooks.md](../hooks.md), [security.md](../security.md).

**Этапы.** [Этап 6: Runtime агента и служба ОС](../../backlog.md#этап-6-runtime-агента-и-служба-ос); [этап 8: хуки](../../backlog.md#этап-8-хуки).

**Донор:** сверить текущую JSON-RPC реализацию и не перенести её ограничения как целевые: plugins/codex/src/host.rs:2727-2787; исследованный upstream Codex afe555b, включая turn_processor.rs:1264 и protocol/src/hooks.rs:152-166.
