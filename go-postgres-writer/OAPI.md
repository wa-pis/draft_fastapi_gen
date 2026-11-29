# Сервер на oapi-codegen + net/http

Отдельный бинарник `go-postgres-writer-oapi` использует сгенерированные маршруты
и типы из нашего [OpenAPI 3.1](openapi.json). Исходный сервер продолжает
собираться без тега `oapi`. Оба варианта используют общее ядро проверки NDJSON,
`pgx.CopyFrom`, транзакций, квитанций и чтения: исправления этих гарантий не нужно
дублировать в двух приложениях.

Нужны Go 1.26+, PostgreSQL 17 либо Docker Compose. Генератор закреплён на
`oapi-codegen v2.9.0`, runtime — в `go.mod`/`go.sum`. Сгенерированный код хранится
в `internal/oapi/api.gen.go`; его не следует редактировать вручную.
Документация: [генерация сервера и поддерживаемые роутеры](https://github.com/oapi-codegen/oapi-codegen/blob/v2.9.0/README.md#generating-server-side-boilerplate)
и [ограничения генератора, валидация и security](https://github.com/oapi-codegen/oapi-codegen/blob/v2.9.0/README.md).

## Сборка и запуск

Из `go-postgres-writer`:

```bash
make generate
make build-oapi
export WRITER_DATABASE_URL='postgresql://writer:password@127.0.0.1:5432/stream_writer'
export WRITER_API_TOKEN="$(openssl rand -hex 24)"
./go-postgres-writer-oapi init-db
./go-postgres-writer-oapi serve --host 127.0.0.1 --port 8080
```

`make generate` читает тот же `openapi.json`, который сервер отдаёт клиентам.
После изменения общего контракта обновите этот файл, перегенерируйте код и
проверьте совместимость. Повторная генерация неизменённого контракта должна
давать идентичный результат.

Отдельный образ и Compose-проект:

```bash
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export WRITER_API_TOKEN="$(openssl rand -hex 24)"
docker compose -p go-postgres-writer-oapi -f compose.yaml -f compose.oapi.yaml up --build -d
curl --fail -H "Authorization: Bearer $WRITER_API_TOKEN" \
  http://127.0.0.1:8080/health/ready
```

Порт 8080 должен быть свободен. Параметры API и примеры Python-клиента приведены
в [общем README](README.md). Настройки записи прежние: пул максимум четыре
подключения, WAL-буфер 64 МиБ, `max_wal_size=4GB`, включённые `fsync`,
`full_page_writes` и `synchronous_commit`.

## Почему большой запрос остаётся потоком

Используется обычный сгенерированный `ServerInterface` для `net/http`.
Адаптер передаёт исходный `*http.Request` общему обработчику; NDJSON не
преобразуется в массив объектов или строку. Универсальная middleware проверки
тела и strict JSON binding не устанавливаются: формат NDJSON и его ограничения
проверяет существующий потоковый парсер. Числа попадают в JSONB без промежуточного
преобразования в `float64`.

Аутентификация выполняется до привязки параметров. Общие обработчики сохраняют
проверки UUID, границ `limit`/`offset`/`after_row_number`, типа содержимого,
таймаутов, максимума одной строки 1 МиБ и всего тела 5 ГиБ. Поток чтения по-прежнему
отправляет порции до 128 КиБ. Наличие сгенерированных моделей само по себе не
означает автоматической проверки всех ограничений JSON Schema.

COPY строк, квитанция и `SET LOCAL synchronous_commit = on` остаются внутри одной
транзакции. `201` возвращается после COMMIT. Поздняя ошибка или обрыв до коммита
откатывает запись; точный повтор UUID возвращает прежнюю квитанцию, изменённый
поток — `409`. При неизвестном результате коммита нужно получить квитанцию или
повторить тот же неизменённый поток с тем же UUID.

## Проверки на PostgreSQL 17

```bash
make test
make test-oapi
go vet ./...
go vet -tags oapi ./...
```

Для интеграционных Go-тестов задайте `WRITER_TEST_DATABASE_URL` с доступом к
отдельной тестовой базе с применённой `schema.sql`. Без этой переменной проверки
БД пропускаются. Полная проверка HTTP использует изолированный, помеченный как
временный Compose-проект `ovation-oapi-stream`; его данные удаляются при `down`.

```bash
python -m venv /tmp/oapi-check-venv
/tmp/oapi-check-venv/bin/pip install -r tests/requirements.txt
export BENCHMARK_WRITER_PASSWORD="$(openssl rand -hex 24)"
docker build --build-arg GO_BUILD_TAGS=oapi -t ovation-oapi-stream:go .
/tmp/oapi-check-venv/bin/python tests/oapi_streaming_check.py setup
/tmp/oapi-check-venv/bin/python tests/oapi_streaming_check.py run --output /tmp/oapi-streaming.json
/tmp/oapi-check-venv/bin/python tests/oapi_streaming_check.py down
```

Нужны локальный Docker с cgroup v2 и достаточное место для PostgreSQL, TOAST и
WAL. Входные 5 ГиБ создаются итератором из небольшого набора шаблонов в памяти;
файл такого размера не создаётся. Не запускайте проверки одновременно над одним
Compose-проектом. Описания замеров и итоговые результаты находятся в
[отчёте проверки](tests/OAPI_VALIDATION.md).
