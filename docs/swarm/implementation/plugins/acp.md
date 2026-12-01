# Общий ACP-плагин (Gemini CLI, Goose и другие, первая волна)

> Источник фактов: целевая архитектура v2.6 (27.11.2026). Текст ниже шапки перенесён из неё дословно; «раздел N» и «приложение X» — номера v2.6, ссылка ↗ ведёт туда, где он теперь. Общая суть — [ARCHITECTURE.md](../../ARCHITECTURE.md), связи — [GRAPH.md](../../GRAPH.md), навигация — [INDEX.md](../../INDEX.md).

**Зачем.** Базовый путь для всех харнессов, которые реализуют ACP: запуск, промпт, отмена, продолжение сессии одним плагином. Gemini CLI остаётся здесь для тех, у кого он работает.

**Владеет.** ACP-адаптер: session/prompt, session/cancel, session/load и session/resume; для v2 (Preview; метка и дата не найдены в исследовании 2026-12-01-r3) — session/prompt во время работы и resume с replayFrom (replayFrom не сверён); Gemini AfterAgent, AfterTool, BeforeModel.

**Инварианты.**
- В ACP v1 session/cancel — уведомление; подтверждение остановки приходит результатом исходного prompt со stopReason cancelled.
- В ACP v1 нет входа в текущий ход; где этого мало, нужны нативные плагины.
- session/resume стабилен в ACP v1 (RFD «Completed» 2026-04-22) и доступен только при sessionCapabilities.resume; session/load вызывается только при объявленном loadSession, в v2 его нет (исследование 2026-12-01-r3, https://agentclientprotocol.com/protocol/session-setup, https://agentclientprotocol.com/rfds/session-resume).

**Статус.** Сверено по исходникам; Gemini CLI и хуки запуском не проверены.

---

| Харнесс | Вход в текущий ход | Не дать закончить | Interrupt | Продолжение сессии |
| --- | --- | --- | --- | --- |

| Gemini CLI | AfterTool additionalContext или переписывание запроса в BeforeModel | AfterAgent deny или block: причина становится новым промптом; предел 100 ходов на один запрос пользователя (по исходникам client.ts:86, 1004, не документация; влияние на повторы AfterAgent не проверено) | новый ACP-промпт прерывает текущий ход | ACP session/load (только при loadSession) |

| ACP | v1: нет; v2 (статус Preview, метка не найдена): session/prompt во время работы | — | session/cancel | v1: session/resume (стабилен, при sessionCapabilities.resume) и session/load (только при loadSession); v2: session/resume (replayFrom не сверён), session/load нет |

## Вердикт (раздел 10)

Вердикты по харнессам: общий ACP-плагин — базовый путь для всех, кто реализует ACP; нативный плагин Codex — ради turn/steer, turn/interrupt и thread/inject\_items; нативный плагин Claude Code — ради хуков и режима маски секретов на Linux и WSL2 (на macOS — запрет чтения файлов); облачный плагин — задача наружу, результат ветка провайдера, которую интегратор забирает в refs/swarm/cloud/ и сканирует gitleaks до того, как она станет кандидатом (раздел 10а [↗](cloud-agents.md)).

ACP уже реализуют Gemini CLI, OpenCode, Goose, а Claude Code и Codex — через адаптеры. Один ACP-плагин покрывает базовый путь: запуск, промпт, отмена, продолжение сессии. В ACP v1 нет входа в текущий ход, в v2 есть (Preview, объявлен 20.11.2026). Поэтому нативные плагины нужны там, где ACP мало: turn/steer, turn/interrupt и inject\_items в Codex, хуки Claude Code (additionalContext, Stop) и квоты провайдера.

## Остановка поколения (раздел 3)

2. Запрос остановки: interrupt или cancel харнесса. В ACP v1 session/cancel — уведомление, подтверждение приходит результатом исходного prompt со stopReason cancelled; у каждого протокола свой признак.

## Gemini CLI и Antigravity (раздел 11а)

- Gemini CLI перестал обслуживать запросы для подписок Google AI Pro и Ultra с 18.06.2026; Antigravity CLI (agy) — его замена для них. Enterprise Code Assist сохраняет доступ (исследование 2026-12-01-r3, https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/). Плагин второй волны: ACP (`agy acp`, plugins/antigravity/src/profile.rs:853); таймаут хука по умолчанию 30 с (https://antigravity.google/docs/hooks?tab=cli), 30 с в host.rs:25 — таймаут RPC плагина. Gemini CLI остаётся для тех, у кого он работает, через общий ACP-плагин.

## Проверено и гипотезы (раздел 13а)

| Утверждение | Статус | Чем проверено |
| --- | --- | --- |

| Хуки, steer и interrupt Codex, Gemini CLI, Antigravity CLI, OpenCode; Codex inject\_items во время хода; работа через прокси со своим CA | не проверено; сверено с документацией на 27.11 | их CLI в песочнице нет; только исходники; критерии этапов 8–10 |

| Gemini CLI: 100 ходов | по исходникам, документацией не подтверждено | client.ts:86, 958, 1004: предел на один запрос пользователя (эффект на повторы AfterAgent не проверен); предел на сессию — model.maxSessionTurns, по умолчанию выключен (config.ts:1258); для подписок Google AI Pro и Ultra Gemini CLI заменён Antigravity CLI с 18.06.2026 (проверено 01.12.2026 по баннеру и блогу Google) |
