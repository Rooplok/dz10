# Асинхронная обработка задач через RabbitMQ

Сервис A (FastAPI) принимает текст и публикует задачу в `tasks`. Сервис B (Python + aio-pika) читает её, ждёт 2,5 секунды, переводит текст в верхний регистр и публикует событие `JobCompleted` в `results`. Сервис A читает событие и обновляет статус задачи в памяти.

```text
POST /jobs → сервис A → tasks → сервис B
GET /jobs/{id} ← сервис A ← results ← JobCompleted
```

## Запуск

Нужен запущенный Docker с Compose v2. Откройте терминал в папке с `docker-compose.yml` и выполните:

```sh
docker compose up --build
```

Дождитесь строк `Application startup complete` и `Listening on tasks`. API доступен на [localhost:8000](http://localhost:8000/docs). Для остановки нажмите Ctrl+C. Команда `docker compose down` удаляет контейнеры, сохраняя том RabbitMQ.

## Проверка API

Откройте второй терминал. В Bash выполните:

```bash
curl -sS -i -w '\nPOST took %{time_total}s\n' \
  -H 'Content-Type: application/json' \
  -d '{"text":"hello rabbitmq"}' http://localhost:8000/jobs
```

В PowerShell та же проверка:

```powershell
'{"text":"hello rabbitmq"}' | curl.exe -sS -i -w '\nPOST took %{time_total}s\n' -H 'Content-Type: application/json' --data-binary '@-' http://localhost:8000/jobs
```

Пример ответа. UUID и время запроса будут другими.

```http
HTTP/1.1 202 Accepted
location: /jobs/7d3596e6-4082-4c54-822a-b1a78806ab18

{"id":"7d3596e6-4082-4c54-822a-b1a78806ab18","status":"ACCEPTED"}
POST took 0.012s
```

Подставьте UUID из ответа и вызовите GET спустя примерно 3 секунды. В PowerShell используйте `curl.exe` вместо `curl`.

```sh
curl -sS -i http://localhost:8000/jobs/7d3596e6-4082-4c54-822a-b1a78806ab18
```

```http
HTTP/1.1 200 OK

{"id":"7d3596e6-4082-4c54-822a-b1a78806ab18","status":"DONE","result":"HELLO RABBITMQ","completedAt":"2026-12-06T10:00:02.500000Z"}
```

До завершения GET возвращает `200 OK` и `{"id":"…","status":"ACCEPTED"}`. Для неизвестного UUID API возвращает `404 Not Found`. При нескольких задачах задержка растёт, потому что обработчик выполняет их по одной.

`202 Accepted` означает, что RabbitMQ подтвердил приём задачи. POST ждёт только этого подтверждения и возвращает ссылку на состояние задачи в заголовке `Location`. Если публикацию не удалось подтвердить, API отвечает `503 Service Unavailable`.

## Очереди в RabbitMQ

Войдите в [RabbitMQ Management](http://localhost:15672) с логином `jobs` и паролем `jobs`. На вкладке **Queues and Streams**, в виртуальном хосте `/`, видны две очереди:

| Очередь | Кто пишет → кто читает | JSON |
|---|---|---|
| `tasks` | Сервис A → сервис B | `{"id":"…","text":"hello rabbitmq"}` |
| `results` | Сервис B → сервис A | `{"type":"JobCompleted","id":"…","result":"HELLO RABBITMQ","completedAt":"…"}` |

После обработки счётчики сообщений могут показывать нули. **Ready** показывает ожидающие сообщения, а **Unacked** — доставленные обработчику и ещё не подтверждённые.

## Повторная доставка и дубли

- Сервис B подтверждает задачу вручную (`ack`) после обработки и подтверждённой брокером публикации `JobCompleted`. Если B упадёт в середине обработки или после публикации, но до `ack`, RabbitMQ вернёт задачу в очередь после закрытия соединения и снова доставит её доступному обработчику. Это семантика **at-least-once**. Обе очереди долговечны, публикуемые сообщения помечаются как персистентные. [Документация RabbitMQ](https://www.rabbitmq.com/docs/confirms)
- B запоминает результат по UUID задачи и при повторной доставке в том же процессе публикует сохранённое событие. После перезапуска кэш пуст, но перевод строки в верхний регистр даёт тот же результат и не меняет внешние данные. Сервис A применяет только первое событие для UUID и сохраняет исходное значение `completedAt`, даже если B прислал повторное событие.
- Перезапуск A очищает историю, поэтому GET для старых UUID возвращает `404`. Событие для неизвестной задачи подтверждается и игнорируется.

## Демонстрация at-least-once

В терминале с работающим Compose можно наблюдать логи. Из второго терминала пересоздайте только обработчик, включив паузу в 30 секунд после подтверждённой публикации результата и перед `ack`.

```bash
ACK_DELAY_SECONDS=30 docker compose up -d --force-recreate worker
```

В PowerShell:

```powershell
$env:ACK_DELAY_SECONDS = '30'
docker compose up -d --force-recreate worker
```

1. Отправьте новую задачу тем же POST. Выполните `docker compose logs -f worker` и дождитесь сообщения `Waiting 30.0 seconds before ACK`. На этом этапе GET уже возвращает `DONE`, а у очереди `tasks` есть одно сообщение **Unacked**. Нажмите Ctrl+C, чтобы выйти из просмотра логов.
2. Пока длится пауза, остановите B командой `docker compose kill -s SIGKILL worker`. В UI у `tasks` сообщение перейдёт в **Ready**.
3. Выполните `docker compose start worker`. Через несколько секунд `docker compose logs worker` покажет `redelivered=True` для того же UUID и повторную публикацию результата. Счётчики `tasks` вернутся к нулю, а GET сохранит прежние результат и `completedAt`.
4. Верните обычный режим командой `ACK_DELAY_SECONDS=0 docker compose up -d --force-recreate worker`. В PowerShell выполните `$env:ACK_DELAY_SECONDS = '0'`, затем `docker compose up -d --force-recreate worker`.
