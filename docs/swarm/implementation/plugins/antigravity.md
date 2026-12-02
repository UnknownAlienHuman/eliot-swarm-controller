# Адаптер Antigravity CLI

**Зачем.** Локальный harness для маршрутов Google AI Pro/Ultra, где Antigravity CLI заменил Gemini CLI; общие базовые операции выполняются через ACP.

**Владеет.** Запуском ACP профиля Antigravity, сопоставлением hook-событий, закреплением версии и переводом ошибок в общую схему runtime/routing.

**Вход/выход.** Общие команды [README.md](README.md); внешний профиль использует agy acp. Runtime kind = local.

**Статус проверки.** Документация hooks/замены Gemini CLI сверена 2026-12-01; Antigravity CLI не запускался.

## Контракт API

- describe включает ACP operations, resume, hooks и interrupt только после проверки их наличия в закреплённой версии.
- start создаёт локальную ACP session; send передаёт Envelope; cancel прерывает prompt через ACP cancel. Итог cancelled подтверждает прерывание хода; mode=stop дополнительно завершает принадлежащие runtime процессы и дочитывает stream по общему контракту. ACP transport находится в eliot-plugin, зависимости на соседний vendor plugin нет.
- Stop hook переводит нативное решение continue в общий ответ «block»; иное решение разрешает завершение хода. Сообщение и счёт блокировок формирует [hooks.md](../hooks.md).
- Документация не описывает onFailure для hooks. До проверки конкретной версии адаптер не рассчитывает на fail-closed реакцию; все обязательные запреты выполняются действиями демона и интегратора.
- Ошибка квоты, представленная лишь текстом «Individual quota reached», завершает нативный ход как Failure. В данных `turn.completed` записывается `provider_hint = {kind: "quota_exhausted", retry_after_ms?, source: "text_warning"}`. Задержка берётся из нативного `reset_delay_ms`; при её отсутствии поле опускается. Hint предназначен для диагностики в событии/журнале: роутер его не читает, ProviderRestriction и квотный Hold из него не создаются. Существующая обычная ошибка хода остаётся видна владельцу; её нельзя маркировать как требующее Hold провайдерское уведомление. Структурированный ответ с HTTP/RPC code и retry_after идёт в общую классификацию routing. При подключении этого пути на этапе 12 убрать временный `clear_legacy_antigravity_quota_holds` и его startup/maintenance callers, чтобы новые структурные Hold не попадали под очистку старых текстовых предупреждений.
- Failure не запускает общий повтор исходного SEND или provider-switch. Сохраняются явные event rules с self/depth/rate ограничениями и фоновое уведомление о завершившемся процессе: не более одного wake на turn, новый wake требует собственного tool.started и отсутствия более нового хода/stop/interrupt. Это отдельные действия существующих владельцев, не квотный cooldown или гарантия отсутствия любых пользовательских повторов.

## Инварианты, пределы и отказы

- Пределы кадров и runtime deadlines заданы [runtime.md](../runtime.md); адаптер не расширяет их.
- Неизвестный hook event, ошибка API или незаявленная capability дают явный unsupported/permanent error, а не тихое продолжение как successful delivery.
- При потерянном ответе на отправку или отмену effect = unknown до сверки; вторая сессия не запускается автоматически.
- Ключи входа и данные квоты не читаются адаптером; см. [security.md](../security.md).

## Внешние факты и проверка

- Google объявил, что Antigravity CLI заменяет Gemini CLI для подписок Google AI Pro и Ultra с 2026-06-18; Enterprise Code Assist сохраняет Gemini CLI. Источник: https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/, проверено 2026-12-01.
- Документация Antigravity hooks указывает default timeout 30 секунд и Stop decision: continue возвращает агента в цикл, иные значения разрешают остановку; onFailure не найдено. Источник: https://antigravity.google/docs/hooks?tab=cli, сверено 2026-12-01. Версия CLI и фактический запуск не проверялись.
- Antigravity CLI не запускался в доступной проверке; параметры ACP, resume, hook failure и quota mapping остаются незакрытыми до этапа 12.

## Приёмка

- Doctor сверяет закреплённую версию и успешный запуск agy acp до первого claim.
- На настоящем CLI проверены create/prompt/cancel/resume, hook response, таймаут и общий результат error mapping.
- Оба пути завершения текстовой квоты дают Failure и один и тот же диагностический provider_hint; Hold возникает лишь из структурного сигнала. При переходе с прежней реализации до запуска очереди снимаются только доказанно принадлежащие Antigravity квотные Hold без retry_after и неразрешённой пробы; очистка имеет durable receipt. После разрешения старой пробы maintenance повторяет ту же очистку; остальные ограничения сохраняются.
- При ошибке hook mandatory stop всё равно обеспечен revoke/interrupt/Store, а не hook-ответом.

**Зависит от.** [README.md](README.md), [acp.md](acp.md), [runtime.md](../runtime.md), [hooks.md](../hooks.md), [routing.md](../routing.md), [security.md](../security.md).

**Этап.** [Этап 12: вторая волна и эксплуатация](../../backlog.md#этап-12-вторая-волна-и-эксплуатация).

**Донор:** проверить профиль запуска, timeout границу и удалить чтение квоты из текущей адаптации: plugins/antigravity/src/{profile.rs,host.rs,quota.rs}; историческая квота читала Windows Credential Manager, она не входит в целевой контракт.
