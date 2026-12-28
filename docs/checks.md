# Самопроверка

Результаты одного прогона после `make run`, `make setup` и тестовой отправки трёх записей.
Запросы ниже рассчитаны на порты из `.env.local`.

```sh
query_logs() {
    docker compose exec -T clickhouse-1 clickhouse-client -d logging -q "$1"
}

event_json() {
    printf '{"created_at":"%s","level":"info","source":"check-0","message":"%s"}' \
        "$(date -u +%FT%TZ)" "$1"
}

post_log() {
    curl -i -H 'Content-Type: application/json' --data "$1" http://localhost:8080/logs
}

find_logs() {
    curl -s 'http://localhost:8080/logs/search?source=check-0'
}
```

## Файлы и API

```sh
query_logs "SELECT format, count() FROM logs_dist GROUP BY format"
post_log "$(event_json api)"
find_logs
event_json file >> data/logs/app.jsonl
printf '\ninvalid file line\n' >> data/logs/app.jsonl
make load
find_logs
make load
find_logs
```

Из файлов пришло по 50 000 записей JSON, syslog и CLF. Ещё три JSON добавил тест API.
После `202` поиск нашёл `api`, после загрузки файла — `api` и `file`.
Счётчик отброшенных строк вырос на одну. Повторный запуск оставил две записи.
Между отправкой и поиском нужно дождаться обработки пачки.

## Отказы

```sh
docker compose stop kafka-2
post_log "$(event_json one)"
find_logs
docker compose start kafka-2
make streamer-stop

docker compose stop clickhouse-2
post_log "$(event_json replica)"
find_logs
docker compose start clickhouse-2
docker compose exec -T clickhouse-2 clickhouse-client -q \
    "SYSTEM SYNC REPLICA logging.logs; SELECT count() FROM logging.logs WHERE source='check-0'"
```

Без `kafka-2` запись `one` находилась поиском, после старта lag был нулевым.
Сервис `check-0` попадает на первый шард. Без второй реплики поиск нашёл `replica`,
а после синхронизации на `clickhouse-2` было четыре контрольных записи.

```sh
docker compose stop kafka-1 kafka-2 kafka-3
post_log "[$(event_json 'all 0'),$(event_json 'all 1'),$(event_json 'all 2'),$(event_json 'all 3'),$(event_json 'all 4')]"
curl -s http://localhost:8080/metrics | grep '^buffered_logs '
find_logs
docker compose start kafka-1 kafka-2 kafka-3
find_logs
make streamer-stop
```

Весь кластер Kafka был остановлен. Ответ на пачку — `202`, в буфере пять записей,
поиск по-прежнему возвращал четыре старые. После запуска брокеров поиск нашёл
девять записей, буфер опустел, lag вернулся к нулю.

В тесте с имитацией потери ответа ClickHouse после успешной вставки
консьюмер повторил запрос с тем же идентификатором пачки. На каждом из трёх шардов
осталось по одной контрольной записи. Тестовый клиент Kafka вызвал `commit` один раз.

## Поток и витрины

```sh
make streamer-start
sleep 101
make streamer-stop
docker compose logs --tail=3 streamer
curl -s http://localhost:8080/metrics | grep '^discarded_logs_total '
query_logs "SELECT count(), uniqExact(id), countIf(message = 'broken log') FROM logs_dist"
query_logs "SELECT source, max(last_seen) FROM mart_source_stats_dist GROUP BY source ORDER BY 2 LIMIT 3"
query_logs "SELECT source, hour, sum(error_count) AS n FROM mart_source_stats_dist
            GROUP BY source, hour ORDER BY n DESC LIMIT 3"
query_logs "SELECT sum(log_count), sum(error_count) FROM mart_source_stats_dist"
```

Стример отправил 57 600 сообщений. Счётчик отброшенных вырос с 1 до 577.
В `logs_dist` было 207 036 строк и столько же уникальных ID, строк `broken log` — 0.
В витрине тоже 207 036 событий, из них 66 435 ошибок.
У `payment` в последнем часе 5 639 ошибок при медиане 6, у `legacy`
последняя запись была больше трёх часов назад.

## Повторная подготовка

`make teardown && make setup` удаляет таблицы, группу `logs_ingest`, топик
и позиции чтения файлов, затем создаёт их заново. После повторной подготовки
загрузились все три файла, lag был равен нулю. На локальном стенде `make setup` занимал 22–27 секунд.

В последнем прогоне без контрольных записей в базе было 207 024 события.
Из них 150 000 пришли из файлов, 57 024 — из потока, ещё 576 сообщений отсеял парсер.
На всех трёх узлах Keeper счётчик перезапусков остался нулевым.
