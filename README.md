# Flight Delay Pipeline — запуск на Ubuntu в виртуальной машине

Конвейер обработки авиарейсов на Apache Kafka, ClickHouse и Apache Airflow. Все команды выполняйте в одном терминале Ubuntu. Браузер и DBeaver можно открыть на хосте.

## 1. Подготовьте проект

Понадобятся Docker Engine, Docker Compose v2 с поддержкой `include` и Python 3. Дополнительные библиотеки Python устанавливать не нужно.

Выберите один из двух способов. Если проект уже скачан, откройте терминал в папке с `producer.py` и перейдите к общей подготовке.

### Вариант 1. Через Git

В терминале Ubuntu с установленным Git выполните команды для клонирования ветки `linux`.

```bash
git clone --branch linux --single-branch https://github.com/kopnevk/flight-delay-pipeline.git
cd flight-delay-pipeline
```

### Вариант 2. Через ZIP без Git

1. Скачайте [ZIP-архив ветки linux](https://github.com/kopnevk/flight-delay-pipeline/archive/refs/heads/linux.zip) и распакуйте его в Ubuntu.
2. Откройте папку `flight-delay-pipeline-linux`, где лежит `producer.py`.
3. Щёлкните правой кнопкой мыши по свободному месту в папке и выберите **Открыть в терминале**.

### Общая подготовка для обоих вариантов

Скачайте [Airline.csv с Hugging Face](https://huggingface.co/datasets/Algo0o/flight_delay/tree/main/data_cleaned) и положите файл рядом с `producer.py`. Сохраните имя `Airline.csv` с учётом регистра.

В начале каждой сессии терминала выполняйте этот блок из папки проекта.

```bash
export COMPOSE_FILE=docker-compose-clickhouse-airflow-kafka-final.yaml
export AIRFLOW_UID="$(id -u)"
ls producer.py Airline.csv "$COMPOSE_FILE"
ip -4 -br addr
```

## 2. Проверьте IP виртуальной машины

Для VirtualBox удобно использовать NAT для интернета и Host-only для связи с хостом. Найдите IPv4-адрес Ubuntu в сети Host-only без маски `/24`.

Если адрес **192.168.56.116**, переходите к шагу 3. Если он другой, выполните блок ниже и введите адрес Ubuntu. Команда заменит IP в настройках портов ClickHouse и Airflow.

```bash
read -rp 'IPv4 Ubuntu: ' vm_ip
if ip -4 -o addr show | awk '{print $4}' | cut -d/ -f1 | grep -Fxq "$vm_ip"; then
  sed -i "s/192[.]168[.]56[.]116:/$vm_ip:/g" clickhouse/docker-compose-clickhouse.yaml airflow/docker-compose-airflow.yaml
else
  echo 'Адрес не найден на интерфейсах Ubuntu. Проверьте IP и повторите шаг.'
fi
```

## 3. Запустите сервисы

```bash
mkdir -p airflow/{logs,plugins,config}
docker compose config --quiet &&
docker compose build airflow-init &&
docker compose up -d --no-build &&
docker compose ps -a
```

Дождитесь `Exited (0)` у `airflow-init` и `healthy` у веб-сервера, планировщика и триггера Airflow. Повторно проверить состояние можно командой `docker compose ps -a`.

## 4. Создайте топик Kafka

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic flights_stream --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic flights_stream
```

В выводе должно быть `PartitionCount: 3`.

## 5. Создайте таблицы ClickHouse

Выполните один раз на пустом стенде. Если таблицы уже созданы, пропустите этот шаг.

```bash
docker compose exec -T clickhouse-single-node clickhouse-client --user admin --password admin --multiquery < SQL/CreateFlightsDB.sql
```

Для DBeaver на хосте укажите IP Ubuntu, порт `8123`, базу `default`, логин `admin` и пароль `admin`.

## 6. Настройте Airflow

Откройте на хосте `http://192.168.56.116:8080`, подставив IP Ubuntu. В самой Ubuntu доступен [localhost:8080](http://localhost:8080). Логин и пароль — `airflow`.

В **Admin → Connections** создайте два подключения. Если подключение уже есть, проверьте его параметры.

| Поле | ClickHouse | Apache Kafka |
|---|---|---|
| Connection Id | `click_test` | `kafka_default` |
| Connection Type | ClickHouse | Apache Kafka |
| Host | `clickhouse-single-node` | — |
| Port | `8123` | — |
| Schema | `default` | — |
| Login | `admin` | — |
| Password | `admin` | — |

В поле **Config Dict** подключения `kafka_default` вставьте:

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest"
}
```

Сохраните подключения. В **DAGs** включите сначала `flights_incremental_etl_dag`, затем `flights_kafka_watcher_dag`. Дождитесь состояния `deferred` у задачи `wait_for_kafka_stream`.

## 7. Отправьте 10 000 записей

```bash
python3 producer.py --limit 10000 --delay 0 --error-every 5 --business-error-every 10 > producer.log && tail -n 5 producer.log
```

Каждое пятое сообщение содержит повреждённый JSON, кроме каждого десятого, где генератор создаёт бизнес-ошибку. Повторный запуск снова отправит первые строки CSV.

## 8. Проверьте результат

После завершения ETL выполните:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group clickhouse_flights_group --group airflow_kafka_watcher_group
docker compose exec -T clickhouse-single-node clickhouse-client --user admin --password admin --query "SELECT (SELECT count() FROM staging.flights_raw) AS raw_count, (SELECT count() FROM storage.flights_clean) AS clean_count, (SELECT count() FROM staging.flights_errors) AS errors_count FORMAT Vertical"
```

Ожидается `LAG = 0` по всем трём партициям обеих групп. После одной отправки на пустом стенде `raw_count = 10000` и `clean_count + errors_count = 10000`. Дополнительные проверки и замеры производительности находятся в [SQL/TestsFlights.sql](SQL/TestsFlights.sql).

## 9. Остановите стенд

```bash
docker compose stop
```

Для повторного запуска откройте терминал в той же папке проекта, выполните блок команд из раздела «Общая подготовка для обоих вариантов», затем `docker compose start`.
