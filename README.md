# Flight Delay Pipeline для Ubuntu в виртуальной машине

Ветка `linux` предназначена для запуска сервисов в Ubuntu с доступом к Airflow и ClickHouse с хоста. Для локального запуска на Windows используйте [ветку main](https://github.com/kopnevk/flight-delay-pipeline/tree/main).

Учебный проект по дисциплине «Основы работы с большими данными», лабораторная работа № 8. Конвейер принимает данные об авиарейсах из Kafka, проверяет их в ClickHouse и формирует дневную и годовую статистику. Apache Airflow запускает обработку при поступлении сообщений.

Источник — [Algo0o/flight_delay на Hugging Face](https://huggingface.co/datasets/Algo0o/flight_delay/tree/main/data_cleaned). Файл `Airline.csv` содержит 18 005 084 записи без учёта строки заголовков. Для демонстрации достаточно части файла.

[Ubuntu в виртуальной машине](#linux) · [Настройка стенда](#setup) · [Проверка результата](#check)

## Как проходит обработка

1. [producer.py](producer.py) читает CSV, приводит имена полей к нижнему регистру, заменяет пустые значения на JSON `null` и передаёт по одной записи в Kafka через консольный producer внутри контейнера. Сообщения распределяются по трём партициям топика `flights_stream`.
2. ClickHouse читает топик в группе `clickhouse_flights_group`. Из таблицы `staging.flights_queue` сообщения через `staging.mv_flights_kafka` попадают в `staging.flights_raw`. Срок хранения сырых данных — 30 дней.
3. [Управляющий DAG](airflow/dags/flights_kafka_watcher_dag.py) в группе `airflow_kafka_watcher_group` ожидает сообщение, вычитывает партию и запускает основной DAG. Оператор запрашивает фиксацию смещений в конце обработки партии. Функции обратного вызова находятся в том же Python-модуле.
4. [Основной DAG](airflow/dags/flights_incremental_etl_dag.py) проверяет наличие новых строк, определяет верхнюю границу интервала и параллельно заполняет `storage.flights_clean` и `staging.flights_errors`. Задача `check_results` получает счётчики через XCom, а `notify` записывает сводку в журнал.
5. Материализованные представления обновляют таблицы AggregatingMergeTree. Дневная витрина группирует данные по дате, перевозчику и аэропорту вылета, годовая — по году и перевозчику.

## Подготовка стенда

Понадобятся Docker с поддержкой Linux-контейнеров, Docker Compose v2 с поддержкой `include`, Python 3 и SQL-клиент, например DBeaver. Генератор использует стандартную библиотеку Python и команду `docker exec`. Для клонирования нужен Git. Скачайте CSV отдельно и сохраните строку с именами столбцов.

Состав стенда задаёт [главный Compose-файл](docker-compose-clickhouse-airflow-kafka-final.yaml). Он подключает конфигурации [Kafka](kafka/docker-compose-kafka.yaml), [ClickHouse](clickhouse/docker-compose-clickhouse.yaml) и [Airflow](airflow/docker-compose-airflow.yaml) по относительным путям. На контрольном стенде использовались Kafka 3.9.1 в режиме KRaft, ClickHouse 26.7.1, Keeper 26.3, Airflow 2.11.2 с LocalExecutor, PostgreSQL 13 и Redis 7.2.

<a id="linux"></a>
## Запуск на Linux в виртуальной машине (Ubuntu, Bash)

Установите Docker Engine с плагином Docker Compose. Откройте Bash под пользователем с доступом к Docker. Команда `id -u` передаёт Airflow идентификатор текущего пользователя, чтобы он мог записывать журналы на диске.

### 1. Скачайте проект

```bash
git clone --branch linux https://github.com/kopnevk/flight-delay-pipeline.git
cd flight-delay-pipeline
```

### 2. Настройте доступ с хоста

Docker и генератор запускаются в Ubuntu. Браузер и DBeaver можно открыть на основной машине. Для VirtualBox удобна конфигурация из двух адаптеров. Первый адаптер в режиме NAT даёт доступ в интернет. Второй в режиме «Виртуальный адаптер хоста» (Host-only) связывает хост и виртуальную машину. Только с обычным NAT без перенаправления портов прямой доступ по IP гостя может быть недоступен.

Узнайте адреса интерфейсов внутри Ubuntu.

```bash
ip -4 -br addr
```

Выберите IPv4-адрес Ubuntu в сети Host-only. Например, для строки `enp0s8 UP 192.168.56.116/24` нужен адрес `192.168.56.116`. Укажите свой адрес без маски. Адреса `docker0`, `127.0.0.1` и IP основной машины для этого не подходят.

В двух файлах Compose замените IP в строках публикации портов на IPv4-адрес Ubuntu. Оставьте привязки к `127.0.0.1` для локального доступа. Ниже показаны блоки `ports` для адреса из примера.

**[ClickHouse](clickhouse/docker-compose-clickhouse.yaml)** — сервис `clickhouse-single-node`

```yaml
ports:
  - "127.0.0.1:8123:8123"
  - "127.0.0.1:9000:9000"
  - "192.168.56.116:8123:8123"
  - "192.168.56.116:9000:9000"
```

**[Airflow](airflow/docker-compose-airflow.yaml)** — сервис `airflow-webserver`

```yaml
ports:
  - "127.0.0.1:8080:8080"
  - "192.168.56.116:8080:8080"
```

Сохраните отступы внутри сервиса. В Airflow замените прежнюю строку `"8080:8080"` указанными двумя привязками. Не меняйте адреса в проверках состояния контейнеров. Если адрес виртуальной машины изменится, исправьте его в обоих файлах и повторите `docker compose up -d clickhouse-single-node airflow-webserver` из корня проекта с переменными из шага 3.

Используйте изолированную сеть. Учебные пароли и Kafka без шифрования предназначены для локального стенда. Не публикуйте порты в интернете.

### 3. Подготовьте окружение и запустите сервисы

Выполняйте команды из корня проекта в одной сессии Bash. В новом терминале повторите обе команды `export`.

```bash
export COMPOSE_FILE=docker-compose-clickhouse-airflow-kafka-final.yaml
export AIRFLOW_UID="$(id -u)"
mkdir -p airflow/{logs,plugins,config}

docker compose version
python3 --version
docker compose config --quiet
docker compose config | grep host_ip
docker compose build airflow-init
docker compose up -d kafka clickhouse-keeper-single-node clickhouse-single-node
docker compose up airflow-init
```

Дождитесь завершения `airflow-init` с кодом `0`. Затем запустите остальные компоненты Airflow.

```bash
docker compose up -d airflow-webserver airflow-scheduler airflow-triggerer
docker compose ps -a
docker compose exec airflow-scheduler airflow dags list-import-errors
```

### 4. Проверьте подключения с хоста

Для примера используется адрес `192.168.56.116`. Подставьте адрес своей Ubuntu.

| Сервис | Адрес на хосте | Назначение |
|---|---|---|
| Airflow | `http://192.168.56.116:8080` | Веб-интерфейс |
| ClickHouse | `192.168.56.116:8123` | HTTP, DBeaver |
| ClickHouse | `192.168.56.116:9000` | Нативный клиент |

Проверьте доступ с Windows в PowerShell.

```powershell
$vm = "192.168.56.116"
Invoke-RestMethod "http://${vm}:8123/ping"
8080,8123,9000 | ForEach-Object { Test-NetConnection -ComputerName $vm -Port $_ | Select-Object RemotePort,TcpTestSucceeded }
```

ClickHouse должен ответить `Ok.`, а для каждого порта ожидается `True`. При ошибке проверьте сеть виртуальной машины, правила межсетевого экрана и вывод `docker compose ps` в Ubuntu. Ошибка `cannot assign requested address` обычно означает, что указанный IP отсутствует на интерфейсах гостевой ОС.

Внутри сети Docker остаются адреса `kafka:9092` и `clickhouse-single-node:8123`. Генератор и команды `docker exec` запускаются в Ubuntu. Подключение внешнего клиента к Kafka для этой схемы не требуется.

<a id="setup"></a>
### 5. Создайте топик и схему ClickHouse

Эти шаги выполняются один раз на пустом стенде после запуска контейнеров. Команды Docker выполняйте в Ubuntu. [Dockerfile](airflow/Dockerfile) устанавливает провайдеры Kafka и ClickHouse без фиксации версий. При новой сборке проверьте отсутствие ошибок импорта DAG.

```text
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic flights_stream --partitions 3 --replication-factor 1
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic flights_stream
```

Убедитесь, что в выводе есть `PartitionCount: 3`. Команда создания не изменяет существующий топик.

В DBeaver подключитесь к ClickHouse по адресу `127.0.0.1:8123` внутри Ubuntu или `192.168.56.116:8123` с хоста через HTTP, начальная база — `default`. Для пользователя `admin` используйте пароль из локального файла `clickhouse/fs/volumes/clickhouse-node-01/etc/clickhouse-server/users.d/users.xml`.

На пустом стенде до запуска генератора выполните [SQL/CreateFlightsDB.sql](SQL/CreateFlightsDB.sql) целиком как SQL-скрипт. Повторный запуск на существующих таблицах может завершиться ошибкой.

### 6. Настройте подключения Airflow

Откройте [локальный Airflow](http://localhost:8080) или `http://192.168.56.116:8080` с хоста. При стандартной учебной настройке логин и пароль — `airflow`. Если значения переопределены, используйте учётную запись из airflow-init. В меню **Admin → Connections** настройте два подключения.

| Connection ID | Тип | Параметры |
|---|---|---|
| `click_test` | ClickHouse | Host `clickhouse-single-node`, порт `8123`, база `default`, пользователь `admin` и его локальный пароль |
| `kafka_default` | Apache Kafka | Конфигурация клиента в поле Config Dict приведена ниже |

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest"
}
```

Внутри сети Docker используются имена сервисов. На вкладке DAGs включите сначала `flights_incremental_etl_dag`, затем `flights_kafka_watcher_dag`. У основного DAG нет расписания. Управляющий работает с `@continuous`. Пока в топике нет новых сообщений, задача `wait_for_kafka_stream` ожидает в состоянии `deferred`.

### 7. Отправьте данные из Ubuntu

Скопируйте CSV в Ubuntu. Дождитесь состояния `deferred` у сенсора. В параметре `--file` укажите путь к CSV внутри виртуальной машины.

Для проверки отправьте 10 сообщений.

```bash
python3 producer.py --file "$HOME/Downloads/Airline.csv" --limit 10 --delay 0 --error-every 5 --business-error-every 10
```

Для воспроизведения параметров контрольного запуска из отчёта выполните команду ниже. При каждом запуске чтение начинается с первой строки данных, поэтому пробные записи попадут в общий итог повторно.

```bash
python3 producer.py --file "$HOME/Downloads/Airline.csv" --limit 200000 --delay 0 --error-every 5
```

Перейдите к [проверке результата](#check).

## Параметры генератора

| Аргумент | Назначение | По умолчанию |
|---|---|---|
| `--file` | Путь к CSV | `Airline.csv` |
| `--limit` | Максимум записей, 0 означает весь файл | 0 |
| `--delay` | Пауза между записями в секундах | 0.5 |
| `--error-every` | Обрезать каждое N-е JSON-сообщение до половины длины, 0 отключает повреждение | 0 |
| `--business-error-every` | Каждое N-е сообщение содержит искусственную бизнес-ошибку, 0 отключает генерацию | 0 |

Каждый запуск начинает чтение с первой строки данных. При повторной отправке записи добавятся снова. Проверку бизнес-правил выполняет ClickHouse.

Генератор выводит одну из трёх меток.

- `VALID` — запись без искусственных изменений.
- `JSON_ERROR` — синтаксически повреждённое JSON-сообщение.
- `BUSINESS_ERROR` — корректный JSON с противоречивыми значениями
  `dep_delay` и `dep_delay_over15`.

При совпадении условий приоритет имеет бизнес-ошибка.
Оба параметра генерации ошибок по умолчанию отключены.

<a id="check"></a>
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

На исходном стенде Windows использовались параметры `--limit 200000 --delay 0 --error-every 5` без искусственных бизнес-ошибок.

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
