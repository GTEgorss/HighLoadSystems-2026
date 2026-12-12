# HW4. Hadoop, ClickHouse и Redis

```sh
cd ddia-hw-4
docker compose up -d
docker compose ps -a
```

Дождитесь кода 0 у `hdfs-init` и загрузки ClickHouse. Hadoop на Apple Silicon работает через эмуляцию. На снимках сокращённый вывод команд.

## Hadoop

Блок в 32 МиБ даёт семь блоков для CSV на 220 МиБ. Три реплики дают по копии на каждой DataNode. При отказе одной остаются две.

```sh
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
docker compose exec namenode bash /lab/run.sh plain
docker compose exec namenode bash /lab/run.sh combined
```

![Блоки и реплики](docs/hdfs-blocks.png)

| Счётчик | Без combiner | С combiner |
| --- | ---: | ---: |
| Map output records | 5 920 076 | 5 920 076 |
| Reduce input records | 5 920 076 | 40 |
| Bad rows | 59 | 59 |

Mapper выдаёт по записи на событие. Combiner передаёт частичные количества и суммы по типу. Итог совпал.

![Счётчики MapReduce](docs/hdfs-combiner.png)

Гипотеза. После остановки одной DataNode файл останется доступен, MapReduce даст тот же результат. После её возврата снова будут три реплики.

После `docker compose stop datanode-3` дождитесь потери heartbeat.

```sh
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
docker compose exec -T namenode hdfs dfs -cat /events/events.csv | wc -c
docker compose exec namenode bash /lab/run.sh degraded
docker compose start datanode-3
```

После регистрации ноды повторите `fsck`. При отказе недореплицированы все семь блоков. Файл прочитался целиком, суммы совпали. После возврата ноды недореплицированных блоков стало ноль.

![Отказ и восстановление](docs/hdfs-failure.png)

## ClickHouse

`PARTITION BY toYYYYMM(event_time)` позволяет пропускать лишние месяцы. В `ORDER BY (event_type, event_time)` тип первым помогает отобрать `purchase`, время упорядочивает события внутри типа.

```sh
for query in clickhouse/queries/*.sql
do
    docker compose exec -T clickhouse clickhouse-client --user analyst_ro --password hw4-analyst-local < "$query"
done
```

Все три запроса выполнены на 10 млн строках. Вставка от `analyst_ro` отклонена. На первом снимке первые 12 из 10 920 групп.

![События по часам](docs/clickhouse-hourly.png)

![Топ покупателей](docs/clickhouse-top.png)

![Квантили по странам](docs/clickhouse-quantiles.png)

## Redis

Рейтинг хранится в одном sorted set. При лимите 64 МиБ `noeviction` отклоняет записи вместо удаления всего рейтинга. AOF восстанавливает его после перезапуска.

```sh
docker compose exec -T redis sh /load.sh
```

20 клиентов выполнили по 10 000 обновлений и чтений. Скорость около 71 429 и 80 645 операций в секунду. До и после перезапуска в рейтинге 6 279 участников.

![Обновления](docs/redis-write.png)

![Чтения](docs/redis-read.png)

![Лидерборд и AOF](docs/redis-leaderboard.png)
