# Симулятор «зв'язок із командою» (Web ЛР4)

Код — симулятор зовнішньої системи з каркаса курсу Web, без змін. Для C30 він налаштований змінними в
`compose.yaml` (сервіс `external-sim`, порт 8090) й імітує зв'язок диспетчерської з волонтерською командою.

| Змінна | Значення в проєкті | Що задає |
|---|---|---|
| `SIM_NAME`, `SIM_ROUTE` | `team-link`, `/dispatch` | назва й маршрут операції |
| `SIM_DELAY_MS` | `1000-5000` | відповідь за 1–5 с (картка) |
| `SIM_ERROR_SHARE` | `0.1` | 10 % «не відповідає» — тимчасовий `503` |
| `SIM_REJECT_SHARE`, `SIM_REJECT_REASONS` | `0.1` | відмова команди за змістом (`rejected`) |
| `SIM_STATE_FILE` | `/simdata/state.jsonl` | остаточні результати переживають перезапуск |

Обробник (`server/dispatch/services/dispatch_worker.py`) викликає `POST /dispatch` з `Idempotency-Key` = id
операції. Повтор із тим самим ключем повертає збережений результат без другого ефекту; `503` не запам'ятовується.

```sh
curl -s -X POST localhost:8090/dispatch -H "Idempotency-Key: op-1" -d '{}'
curl -s "localhost:8090/effects?key=op-1"                  # на ключ не більше одного ефекту (О4.4)
curl -s -X POST "localhost:8090/admin/unavailable?seconds=30"   # зовнішня система недоступна
```
