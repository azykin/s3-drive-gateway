# S3 Drive Gateway · подключение из другого проекта

Шлюз даёт один S3 endpoint поверх Яндекс Диска, Google Drive и других настроенных каталогов. Внутри работает `rclone combine`. Один бакет соответствует одному каталогу. Приложение определяет смысл объектов и их ключи. Копиями баз, расписанием и ротацией занимается [DB Backup Manager](https://github.com/azykin/db-backup-manager/blob/main/AGENTS.md).

## Если приложению нужно хранить файлы

1. Запусти шлюз по [инструкции](README.md#локальный-запуск) с [compose.yaml](compose.yaml). В [общем стеке](https://github.com/azykin/db-backup-manager/blob/main/compose.stack.yaml) шлюз уже есть. В демо бакеты `photos` и `backups` хранятся на локальном томе Docker. Для внешнего хранения сначала привяжи облачный каталог.
2. Передай серверному S3 SDK endpoint, регион `us-east-1`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` и имя бакета отдельно. Включи SigV4 и path-style. С хоста используй `http://127.0.0.1:9000`, в сети Compose — `http://s3-gateway:9000`. Для обычного S3 замени настройки клиента. Операции с файлами должны работать без вызовов управляющего API.
3. Проверь запись и чтение в выделенном тестовом бакете. Для примера с boto3 экспортируй тестовые ключи. При запуске с хоста в локальном демо задай `S3_ENDPOINT=http://127.0.0.1:9000` и `S3_BUCKET=photos`.

```python
import os, uuid, boto3
from botocore.config import Config

env = os.environ
s3 = boto3.client("s3", endpoint_url=env["S3_ENDPOINT"], region_name="us-east-1",
    aws_access_key_id=env["S3_ACCESS_KEY"], aws_secret_access_key=env["S3_SECRET_KEY"],
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
obj = {"Bucket": env["S3_BUCKET"], "Key": f"probe/{uuid.uuid4()}.txt"}
s3.put_object(**obj, Body=b"probe")
assert s3.get_object(**obj)["Body"].read() == b"probe"
s3.delete_object(**obj)
```

Для браузера выдавай временные подписанные ссылки с доступным клиенту адресом. Подписанные Host, путь и параметры запроса должны дойти до шлюза без изменений. Постоянные ключи храни на сервере. Один ключ даёт доступ ко всем бакетам экземпляра, включая удаление. Для независимых прав нужны отдельные экземпляры и учётные записи.

## Если приложению нужна страница настройки дисков

- Вызывай REST с бэкенда приложения. В сети Compose адрес `http://s3-gateway:8080`, с хоста `http://127.0.0.1:9080`. Заголовок `Authorization: Bearer <GATEWAY_ADMIN_TOKEN>` использует секрет Compose, который внутри сервиса называется `ADMIN_TOKEN`.
- Для подключения провайдера возьми [схему и примеры OAuth](README.md#управление). Сначала создай каталог на диске. Прочитай `GET /v1/config`, измени нужную запись, передай целиком `connections` и `buckets` в `PUT /v1/config`. PUT заменяет всю конфигурацию. При смене пути файлы остаются по прежнему адресу. Сохранённый `/data/config.json` имеет приоритет над `GATEWAY_CONFIG_JSON`.
- HTTP 202 возвращает `revision`. Опрашивай `GET /v1/status` с паузой и ограничением времени. Для отправленной ревизии проверь `applied == revision`, `serving == true` и `buckets[имя] == true`. Если ревизия изменилась, перечитай конфигурацию. `GET /healthz` проверяет только процесс.
- Для диагностики используй `POST /v1/recheck` и `GET /v1/connections/{id}/usage`. При HTTP 503 повтори безопасную операцию с задержкой. Во время сбоя возможен 404. Одного такого ответа недостаточно для очистки каталога приложения.

## При изменении шлюза

Сверяй поля с [config.go](config.go), API с [main.go](main.go), переключение процессов с [gateway.go](gateway.go). Сохраняй `--vfs-cache-mode off`, независимый запуск доступных бакетов и завершение начатых multipart-загрузок. Не опирайся на постоянные S3-метаданные, версионирование, Lifecycle или Object Lock.

После правок Go выполни `go vet ./...` и `go test -race ./...`. При изменении маршрутизации, авторизации или конфигурации собери бинарник и запусти [тест отказа и возврата диска](README.md#проверка-без-docker) из корня репозитория.
