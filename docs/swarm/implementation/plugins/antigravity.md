# Плагин Antigravity CLI (вторая волна)

> Источник фактов: целевая архитектура v2.6 (27.11.2026). Текст ниже шапки перенесён из неё дословно; «раздел N» и «приложение X» — номера v2.6, ссылка ↗ ведёт туда, где он теперь. Общая суть — [ARCHITECTURE.md](../../ARCHITECTURE.md), связи — [GRAPH.md](../../GRAPH.md), навигация — [INDEX.md](../../INDEX.md).

**Зачем.** Antigravity CLI (agy) с 18.06.2026 заменил Gemini CLI для подписок Google AI Pro и Ultra (Enterprise Code Assist сохраняет доступ; исследование 2026-12-01-r3).

**Владеет.** Запуск через общий ACP-плагин (`agy acp`, как в plugins/antigravity/src/profile.rs:853, [acp.md](acp.md)); хуки (таймаут хука по умолчанию 30 с по документации https://antigravity.google/docs/hooks?tab=cli, исследование 2026-12-01-r3; 30 с в host.rs:25 — таймаут RPC плагина). Headless -p со stream-json не используется.

**Инварианты.** Ошибка квоты только текстом («Individual quota reached») — подсказка для разбора, не Hold.

**Статус.** Вторая волна (этап 12); не запускалось. Дата 18.06.2026 и область (подписки AI Pro и Ultra) проверены 01.12.2026 по баннеру geminicli.com и блогу Google (исследование 2026-12-01-r3); onFailure в документации hooks не найден.

---

- Antigravity CLI (agy) с 18.06.2026 заменил Gemini CLI для подписок Google AI Pro и Ultra. Плагин второй волны: ACP (`agy acp`); таймаут хука по умолчанию 30 с (https://antigravity.google/docs/hooks?tab=cli; host.rs:25 — таймаут RPC плагина). Gemini CLI остаётся для тех, у кого он работает, через общий ACP-плагин.

Stop-хук (документация Antigravity, https://antigravity.google/docs/hooks?tab=cli, проверено 01.12.2026): decision «continue» не даёт агенту остановиться и возвращает его в цикл выполнения; любое другое значение разрешает остановку. Поведение при ошибке хука в документации не описано: onFailure не найден (не проверено).

Где харнесс отдаёт ошибку только текстом (Antigravity «Individual quota reached», Muse «API error 429»), шаблон живёт в той же общей таблице и помечен хрупким. Текст — только подсказка: он ставит Stop provider и проверку, но Hold и смену route делает только структурный сигнал (код ошибки, rate\_limit\_event, статус RPC). Квоту Claude берём из rate\_limit\_event, а не из quota.rs.

- Hold ставится только по структурированному сигналу: rate\_limit\_event Claude Code, HTTP-статус с retry-after, код ошибки протокола. Квотные поля Codex в документации не найдены, поэтому для Codex Hold только по классу ошибки с retry\_after. Где харнесс отдаёт только текст (Antigravity «Individual quota reached», Muse «API error 429»), текст — подсказка: Stop provider, решает разбор или владелец, автоматического Hold нет.

## Тип плагина (раздел 10)

| Тип | Примеры | Что делает | Волна |
| --- | --- | --- | --- |

| harness | общий ACP-адаптер; нативные Codex, Claude, OpenCode | runtime агента, продолжение сессии, доставка сообщений, события в общем виде | первая |
| harness | Muse Code, Antigravity CLI | runtime агента, продолжение сессии, доставка сообщений, события в общем виде | вторая |

## Проверено и гипотезы (раздел 13а)

| Утверждение | Статус | Чем проверено |
| --- | --- | --- |

| Хуки, steer и interrupt Codex, Gemini CLI, Antigravity CLI, OpenCode; Codex inject\_items во время хода; работа через прокси со своим CA | не проверено; сверено с документацией на 27.11 | их CLI в песочнице нет; только исходники; критерии этапов 8–10 |
