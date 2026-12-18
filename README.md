# Flight Delay Pipeline

Учебный проект по дисциплине «Основы работы с большими данными», лабораторная работа № 8. Конвейер принимает данные об авиарейсах из Kafka, проверяет их в ClickHouse и формирует дневную и годовую статистику. Apache Airflow запускает обработку при поступлении сообщений.

Источник — [Algo0o/flight_delay на Hugging Face](https://huggingface.co/datasets/Algo0o/flight_delay/tree/main/data_cleaned). Файл `Airline.csv` содержит 18 005 084 записи без заголовка. Для демонстрации достаточно части файла.

## Как проходит обработка

1. [producer.py](producer.py) читает CSV, приводит имена полей к нижнему регистру, заменяет пустые значения на JSON `null` и передаёт по одной записи в Kafka через консольный producer внутри контейнера. Сообщения распределяются по трём партициям топика `flights_stream`.
2. ClickHouse читает топик в группе `clickhouse_flights_group`. Из таблицы `staging.flights_queue` сообщения через `staging.mv_flights_kafka` попадают в `staging.flights_raw`. Срок хранения сырых данных — 30 дней.
3. [Управляющий DAG](airflow/dags/flights_kafka_watcher_dag.py) в группе `airflow_kafka_watcher_group` ожидает сообщение, вычитывает партию и запускает основной DAG. Смещения фиксируются в конце работы оператора. Функции обратного вызова находятся в том же Python-модуле.
4. [Основной DAG](airflow/dags/flights_incremental_etl_dag.py) проверяет наличие новых строк, определяет верхнюю границу интервала и параллельно заполняет `storage.flights_clean` и `staging.flights_errors`. Задача `check_results` получает счётчики через XCom, а `notify` записывает сводку в журнал.
5. Материализованные представления обновляют таблицы AggregatingMergeTree. Дневная витрина группирует данные по дате, перевозчику и аэропорту вылета, годовая — по году и перевозчику.

## Подготовка стенда

Понадобятся Docker с поддержкой Linux-контейнеров, Docker Compose v2 с поддержкой `include`, Python 3 и SQL-клиент, например DBeaver. Генератор использует стандартную библиотеку Python и команду `docker exec`. Скачайте CSV отдельно.

Состав стенда задаёт [главный Compose-файл](docker-compose-clickhouse-airflow-kafka-final.yaml). Он подключает конфигурации [Kafka](kafka/docker-compose-kafka.yaml), [ClickHouse](clickhouse/docker-compose-clickhouse.yaml) и [Airflow](airflow/docker-compose-airflow.yaml) по относительным путям. На контрольном стенде использовались Kafka 3.9.1 в режиме KRaft, ClickHouse 26.7.1, Keeper 26.3, Airflow 2.11.2 с LocalExecutor, PostgreSQL 13 и Redis 7.2.

> Стенд предназначен для локальной работы. Перед публикацией проверьте пароли в XML и YAML, а также настройки доступа. Не публикуйте рабочие данные, журналы и локальные секреты. Сохраните конфигурационные XML в обеих папках `clickhouse/fs/volumes/*/etc/`. Docker монтирует эти файлы при запуске.

### 1. Запуск на чистом стенде

Откройте терминал в корне проекта. В одной сессии задайте имя основного файла одним из способов.

**PowerShell**

```powershell
$env:COMPOSE_FILE = "docker-compose-clickhouse-airflow-kafka-final.yaml"
$env:AIRFLOW_UID = "50000"
```

**Linux или WSL, Bash**

```bash
export COMPOSE_FILE=docker-compose-clickhouse-airflow-kafka-final.yaml
export AIRFLOW_UID=$(id -u)
mkdir -p airflow/{logs,plugins,config}
```

Для управления старым проектом дополнительно задайте `$env:COMPOSE_PROJECT_NAME = "clickhouse-airflow-kafka-final"` в PowerShell или `export COMPOSE_PROJECT_NAME=clickhouse-airflow-kafka-final` в Bash, если именно это имя показала проверка. В новом терминале переменные нужно задать снова.

Выполните из корня проекта, сохраняя исходные имена вложенных каталогов и YAML.

```bash
docker compose config --quiet
docker compose build airflow-init
docker compose up -d kafka clickhouse-keeper-single-node clickhouse-single-node
docker compose up airflow-init
```

Дождитесь кода выхода 0 у airflow-init. Затем запустите остальные службы.

```bash
docker compose up -d airflow-webserver airflow-scheduler airflow-triggerer
docker compose ps
docker compose exec airflow-scheduler airflow dags list-import-errors
```

[Dockerfile](airflow/Dockerfile) устанавливает провайдеры Kafka и ClickHouse без закрепления версий. При повторной сборке проверяйте версию Airflow и ошибки импорта DAG.

### 2. Создание топика и схемы

```bash
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic flights_stream --partitions 3 --replication-factor 1
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic flights_stream
```

Убедитесь, что в выводе есть `PartitionCount: 3`. Команда создания не изменяет существующий топик.

В DBeaver подключитесь к ClickHouse по адресу `localhost:8123` через HTTP, начальная база — `default`. Для пользователя `admin` используйте пароль из локального файла `clickhouse/fs/volumes/clickhouse-node-01/etc/clickhouse-server/users.d/users.xml`.

На пустом стенде до запуска генератора выполните [SQL/CreateFlightsDB.sql](SQL/CreateFlightsDB.sql) целиком как SQL-скрипт. Повторный запуск на существующих таблицах может завершиться ошибкой.

### 3. Подключения Airflow

Откройте [Airflow](http://localhost:8080). При стандартной учебной настройке логин и пароль — `airflow`. Если значения переопределены, используйте учётную запись из airflow-init. В меню **Admin → Connections** настройте два подключения.

| Connection ID | Тип | Параметры |
|---|---|---|
| `click_test` | ClickHouse | Host `clickhouse-single-node`, порт `8123`, база `default`, пользователь `admin` и его локальный пароль |
| `kafka_default` | Apache Kafka | Конфигурация клиента в Extra приведена ниже |

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT"
  "auto.offset.reset": "earliest"
}
```

Внутри сети Docker используются имена сервисов. На вкладке DAGs включите сначала `flights_incremental_etl_dag`, затем `flights_kafka_watcher_dag`. У основного DAG нет расписания. Управляющий работает с `@continuous`. Пока в топике нет новых сообщений, задача `wait_for_kafka_stream` ожидает в состоянии `deferred`.

### 4. Отправка сообщений

В PowerShell из каталога с producer.py выполните короткий тест.

```powershell
python producer.py --file "$env:USERPROFILE\Downloads\Airline.csv" --limit 10 --delay 0 --error-every 5 --business-error-every 10
```

Для контрольной партии используйте следующую команду.

```powershell
python producer.py --file "$env:USERPROFILE\Downloads\Airline.csv" --limit 200000 --delay 0 --error-every 5 --business-error-every 10
```

В Linux пример запуска для CSV в домашней папке выглядит так.

```bash
python3 producer.py --file "$HOME/Downloads/Airline.csv" --limit 200000 --delay 0 --error-every 5 --business-error-every 10
```

| Аргумент | Назначение | По умолчанию |
|---|---|---|
| `--file` | Путь к CSV | `Airline.csv` |
| `--limit` | Максимум записей, 0 означает весь файл | 0 |
| `--delay` | Пауза между записями в секундах | 0.5 |
| `--error-every` | Обрезать каждое N-е JSON-сообщение до половины длины, 0 отключает повреждение | 0 |
| `--business-error-every` | Каждое N-е сообщение содержит искусственную бизнес-ошибку, 0 отключает генерацию | 0 |

Каждый запуск начинает чтение с первой строки данных. При повторной отправке записи добавятся снова. Метка VALID в консоли означает, что генератор оставил JSON целым. Проверку бизнес-правил выполняет ClickHouse.

Генератор поддерживает три режима формирования сообщений:

- `VALID` — запись без искусственных изменений.
- `JSON_ERROR` — синтаксически повреждённое JSON-сообщение.
- `BUSINESS_ERROR` — корректный JSON с противоречивыми значениями
  dep_delay и dep_delay_over15.

При совпадении условий приоритет имеет бизнес-ошибка.
Оба параметра генерации ошибок по умолчанию отключены.

## Проверка результата

Сравните смещения до отправки, во время чтения и после обработки партии.

```bash
docker exec kafka-kraft-single /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group clickhouse_flights_group --group airflow_kafka_watcher_group
```

После чтения ожидается `LAG = 0` по всем трём партициям каждой группы. Завершение загрузки в ClickHouse проверяется отдельно. В Airflow откройте Grid основного DAG и сравните XCom задач `load_valid_data`, `load_error_data` и `check_results` за один запуск. Задача `notify` выводит итог в Logs.

В [SQL/TestsFlights.sql](SQL/TestsFlights.sql) собраны проверки карантина, баланса, агрегатов и производительности. При проверке баланса дождитесь завершения ETL и остановки генератора.

- Объём `flights_raw` равен сумме объёмов `flights_clean` и `flights_errors`, пока TTL не удалил старые сырые строки.
- Сумма `flights_count` каждой витрины совпадает с количеством строк в `flights_clean`.
- Для замеров по JFK выполните четыре аналитических запроса и подставьте новые значения `query_id` в блок `WITH target_queries`. Проверьте план с помощью EXPLAIN.

### Результаты контрольного запуска

Контрольный запуск выполнялся с параметрами
--limit 200000 --delay 0 --error-every 5
без дополнительной генерации бизнес-ошибок.

Из 200 000 сообщений последней партии 151 519 прошли валидацию и 48 481 попали в карантин. За все запуски на стенде накопилось 630 005 исходных строк, 569 130 очищенных и 60 875 отклонённых. Обе витрины показали 569 130 рейсов и 15 092 отмены за 2025 год.

| Вариант запроса | Время, мс | Прочитано строк | Объём чтения |
|---|---:|---:|---:|
| Сырой слой с валидацией | 599 | 630 005 | 148,21 MiB |
| Storage без проекций и пропускающих индексов | 64 | 569 130 | 5,23 MiB |
| Storage с оптимизациями | 29 | 61 727 | 612,86 KiB |
| Дневная витрина | 37 | 35 841 | 7,98 MiB |

В данном замере ClickHouse использовал проекцию `projection_by_route` и выбрал 8 из 70 гранул. Время выполнения зависит от оборудования, объёма данных и состояния кэшей.

## Остановка и очистка

Для временной остановки выполните `docker compose stop`. Для возобновления используйте `docker compose start` в том же проекте.

**[SQL/DeleteDataFlights.sql](SQL/DeleteDataFlights.sql) безвозвратно очищает пять таблиц.** Перед очисткой остановите генератор, дождитесь завершения обработки и приостановите DAG. Скрипт сохраняет структуру таблиц, сообщения и смещения Kafka. Для обычного повторного запуска очистка не нужна.
