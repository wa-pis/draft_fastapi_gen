# PostgreSQL Stream Writer на Go

Отдельный HTTP-сервис для записи NDJSON и чтения результатов из PostgreSQL.
Использует тот же [OpenAPI-контракт v1](../async-postgres-writer/openapi/stream-writer.v1.yaml),
схему `stream_writer` и [async Python-клиент](../async-postgres-client/README.md),
что и Python-сервер. Контракт встроен в бинарник и доступен по `/openapi.json`.

Рядом доступна [отдельная версия на oapi-codegen и net/http](OAPI.md):
маршруты генерируются из этого же OpenAPI, ядро потоковой записи общее.

Нужны Go 1.26+ и PostgreSQL 17 либо Docker с Compose. Зависимости Go закреплены
в `go.mod`/`go.sum`: `pgx/v5` для PostgreSQL и его транзитивные зависимости.
HTTP-сервер, проверка JSON, SHA-256 и ограничение буферов используют стандартную
библиотеку. Python нужен только для существующего клиента и сравнительных тестов.

## Запуск в Docker Compose

Из каталога `go-postgres-writer`:

```bash
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export WRITER_API_TOKEN="$(openssl rand -hex 24)"
docker compose -p go-postgres-writer up --build -d
curl --fail -H "Authorization: Bearer $WRITER_API_TOKEN" \
  http://127.0.0.1:8080/health/ready
```

Compose поднимает PostgreSQL 17, запускает `init-db` и затем API на локальном порту
8080. Если сервер ещё запускается, повторите запрос готовности. WAL-буфер —
64 МиБ, `max_wal_size=4GB`; `fsync`, `full_page_writes` и `synchronous_commit`
включены. Пул приложения по умолчанию содержит максимум четыре подключения.
Изолированный стенд сравнения с Python задан отдельно в `benchmarks/compose.yaml`.

```bash
docker compose -p go-postgres-writer logs writer
docker compose -p go-postgres-writer down
```

Последняя команда сохраняет том PostgreSQL. Удалять его следует только когда
тестовые данные больше не нужны.

## Запуск бинарника

База должна существовать. `init-db` создаёт схему, таблицы и триггер сохранения
размера NDJSON; повторный запуск применяет ту же добавочную миграцию, что и Python.

```bash
export WRITER_DATABASE_URL='postgresql://writer:password@127.0.0.1:5432/stream_writer'
export WRITER_API_TOKEN="$(openssl rand -hex 24)"
go build -o go-postgres-writer .
./go-postgres-writer init-db
./go-postgres-writer serve --host 127.0.0.1 --port 8080
```

Настройки читаются из окружения. Если пароль входит в URI, его специальные символы
нужно экранировать как часть URI.

| Переменная | Значение по умолчанию |
| --- | --- |
| `WRITER_DATABASE_URL` | Обязательный URI PostgreSQL |
| `WRITER_API_TOKEN` | Обязательный токен: не менее 32 ASCII-символов без пробелов |
| `WRITER_POOL_SIZE` | `4`, допустимо 1–32 на процесс |
| `WRITER_MAX_UPLOAD_BYTES` | `5368709120` — 5 ГиБ |
| `WRITER_MAX_LINE_BYTES` | `1048576` — 1 МиБ без LF и завершающего CR |
| `WRITER_EXPORT_PREFETCH_ROWS` | `8`, допустимо 1–32 |
| `WRITER_UPLOAD_TIMEOUT_SECONDS` | `3600` — вся загрузка |
| `WRITER_EXPORT_TIMEOUT_SECONDS` | `3600` — весь поток чтения |
| `WRITER_READ_TIMEOUT_SECONDS` | `30` — ожидание входных данных и записи порции ответа |
| `WRITER_ACQUIRE_TIMEOUT_SECONDS` | `5` — получение подключения |
| `WRITER_DB_COMMAND_TIMEOUT_SECONDS` | `60` — отдельная SQL-команда; COPY ограничен таймаутом загрузки |

Чтение использует фиксированную выборку, по умолчанию восемь строк. Адаптивный
prefetch и режим жёсткого лимита выборки 2 МиБ из Python-сервера здесь не реализованы:
при включённых `WRITER_EXPORT_PREFETCH_ADAPTIVE` или
`WRITER_EXPORT_PREFETCH_HARD_LIMIT` приложение отказывается запускаться.

## API

Все маршруты кроме liveness и OpenAPI требуют `Authorization: Bearer <token>`.

| Метод и путь | Результат |
| --- | --- |
| `GET /health/live` | Проверка процесса |
| `GET /health/ready` | Проверка доступа к схеме PostgreSQL |
| `GET /openapi.json` | Общий контракт OpenAPI 3.1 |
| `PUT /v1/uploads/{upload_id}` | Поток NDJSON; `201` после COMMIT, `200` при точном повторе |
| `GET /v1/uploads/{upload_id}` | Подтверждённая квитанция или `404` |
| `GET /v1/uploads/{upload_id}/rows?limit=100&offset=0` | Страница, limit 1–1000 |
| `GET /v1/uploads/{upload_id}/rows?limit=100&after_row_number=0` | Страница по номеру строки |
| `GET /v1/uploads/{upload_id}/rows/stream` | Весь результат в NDJSON, порции до 128 КиБ |

`offset` и `after_row_number` вместе не принимаются. Ответ страницы ограничен
16 МиБ; для широких данных уменьшите `limit` или используйте поток. Поток возвращает
`X-Row-Count`; потребитель должен дочитать его полностью и проверить число строк.
Одна длинная NDJSON-строка может пересекать несколько порций HTTP.

```bash
upload_id=20000000-0000-4000-8000-000000000001
printf '{"value":1}\n{"value":2}\n' | curl --fail-with-body \
  -X PUT "http://127.0.0.1:8080/v1/uploads/$upload_id" \
  -H "Authorization: Bearer $WRITER_API_TOKEN" \
  -H 'Content-Type: application/x-ndjson' --data-binary @-

curl --fail -H "Authorization: Bearer $WRITER_API_TOKEN" \
  "http://127.0.0.1:8080/v1/uploads/$upload_id/rows?limit=1&after_row_number=0"
```

Существующий Python-клиент работает с адресом этого сервера без смены протокола:

```bash
python -m pip install ../async-postgres-client
```

```python
import asyncio
import os
from uuid import uuid4

from async_postgres_client import AsyncPostgresClient


async def chunks():
    yield b'{"value":1}\n'
    yield b'{"value":2}\n'


async def main():
    upload_id = uuid4()  # Сохраните UUID вместе с исходными данными до загрузки.
    async with AsyncPostgresClient(
        "http://127.0.0.1:8080", os.environ["WRITER_API_TOKEN"], timeout=600
    ) as client:
        receipt = await client.upload_ndjson(upload_id, chunks())
        print(receipt.row_count, receipt.sha256)
        async with client.stream_upload_rows(upload_id) as rows:
            async for row in rows:
                print(row.row_number, row.data)


asyncio.run(main())
```

## Поток и подтверждение записи

Сервис удерживает одну входную строку и фиксированный буфер, проверяет UTF-8,
JSON-объекты, дубли ключей, NUL и некорректные суррогаты. Исходные JSON-числа
передаются PostgreSQL без преобразования в `float64`. Последняя строка может быть
без LF; CRLF принимается. SHA-256 и число байтов квитанции относятся к исходному
HTTP-телу, включая разделители строк.

Строки поступают в `pgx.CopyFrom` постепенно. COPY, обновление квитанции и
`SET LOCAL synchronous_commit = on` находятся в одной транзакции. Некорректный
хвост или обрыв до коммита откатывает и строки, и квитанцию. Параллельный PUT с тем
же UUID получает `409`; точный повтор подтверждённой загрузки возвращает прежнюю
квитанцию, изменённые байты с тем же UUID — `409`.

При `503 commit_unknown` или потерянном HTTP-ответе проверяйте квитанцию по
исходному UUID. Отсутствие квитанции ещё не исключает выполняющийся PUT.
Повторять следует тот же неизменённый поток с тем же UUID. Сам клиент автоматически
не повторяет загрузки. Нормализация JSONB означает, что байты выгрузки могут
отличаться от исходного NDJSON.

Основной API общий, но полная эквивалентность всех отказов не заявляется:
при таймауте служебной SQL-команды во время PUT Python может вернуть `408`,
Go — `503 database_unavailable`. Таймаут ожидания данных тела и общий таймаут
загрузки остаются отдельными случаями. Защита записи требует включённых `fsync`
и `full_page_writes` в PostgreSQL; сервер не отключает их для ускорения.

## Сравнение с Python

Методика и результаты: [benchmarks/README.md](benchmarks/README.md).
Для воспроизведения нужен соседний `async-postgres-writer` из коммита
`37fd9a2d07bd50f04f1a9d1c8b030575a606c513`, включая каталог
`benchmarks/http_ndjson_size`. Старый checkout без этой обвязки не подходит;
подготовьте отдельный чистый каталог с указанной версией Python и текущим Go,
сохранив их соседство. Сам Go-сервис этой зависимости не требует.

Обвязка использует Python 3.12+, `uv`, dev-зависимости Python-сервера и локальный
Docker с cgroup v2. Все команды ниже выполняются из `go-postgres-writer`.
Она очищает только отдельный
Compose-проект `ovation-go-python-http` и перезапускает его PostgreSQL для сверки.
Не храните в этом стенде нужные данные и не запускайте два сравнения одновременно.

```bash
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export BENCHMARK_WRITER_PASSWORD="$(openssl rand -hex 24)"
export WRITER_API_TOKEN="$(openssl rand -hex 24)"

# Одна версия PostgreSQL и два образа API.
docker build -t ovation-go-python-http:python ../async-postgres-writer
docker build -t ovation-go-python-http:go .
(cd ../async-postgres-writer && uv sync --locked)
export PYTHON_BIN="$(cd ../async-postgres-writer && pwd)/.venv/bin/python"
"$PYTHON_BIN" benchmarks/compare.py setup

# Проба: по 64 МиБ на загрузку, в полном сравнении параметр опускается.
"$PYTHON_BIN" benchmarks/compare.py run --server go --streams 2 --trigger on \
  --size-bytes 67108864 --output /tmp/go-http-smoke.json

# 16 групп: два повтора Python/Go × 2/4 потока × триггер on/off.
results=$(mktemp -d)
bash benchmarks/run_matrix.sh "$results"

"$PYTHON_BIN" benchmarks/compare.py down
```

Каждый полный HTTP-запрос содержит ровно 5 ГиБ. Стенд оставляет четыре подключения
приложения, WAL-буфер 64 МиБ, `max_wal_size = 4GB` и синхронный коммит.
Результаты записываются вне удаляемого тома; скрипт не перезаписывает существующий
файл результата.

Локальная проверка кода: `go test ./...`, `go test -race ./...`, `go vet ./...`.
Проверка восстановления после внезапной потери питания в эти команды не входит.

Для проверки освобождения подключения до отправки страницы нужен отдельный
PostgreSQL с применённой `schema.sql`. Тест создаёт свой UUID и удаляет только свои
строки; без переменной окружения интеграционная проверка пропускается:

```bash
export WRITER_TEST_DATABASE_URL="$WRITER_DATABASE_URL"
go test -race -run TestPageReleasesDatabaseBeforeSlowResponse -v .
```

Страничный ответ освобождает транзакцию и подключение до HTTP-записи. Время записи
страницы ограничено `WRITER_READ_TIMEOUT_SECONDS` и оставшимся временем запроса.
Потоковый ответ удерживает подключение на время чтения курсора и освобождает его
при завершении, обрыве или таймауте потока.
