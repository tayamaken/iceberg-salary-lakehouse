# ДЗ 6. Пакетная обработка больших данных

Data Lakehouse на **Apache Iceberg + PyIceberg + SQLite + PySpark** для Java-разработчиков.
Усложнение: прямые запросы к Iceberg из Spark SQL, включая time travel по тегу.

## Ссылки для сдачи

- [Репозиторий проекта](https://github.com/tayamaken/iceberg-salary-lakehouse)
- [PDF-отчёт](https://github.com/tayamaken/iceberg-salary-lakehouse/blob/main/output/pdf/hw6_iceberg_report.pdf)
- [Архив Iceberg-таблиц, около 360 МБ](https://github.com/tayamaken/iceberg-salary-lakehouse/releases/download/v1.0.0/hw6_iceberg_tables.zip)
- [Релиз со всеми артефактами](https://github.com/tayamaken/iceberg-salary-lakehouse/releases/tag/v1.0.0)
- [Контрольные суммы SHA-256](https://github.com/tayamaken/iceberg-salary-lakehouse/blob/main/output/SHA256SUMS.txt)

## Результат выполненного запуска

| Показатель | Значение |
|---|---:|
| Строк Bronze | 229 388 |
| Java-вакансий Silver | 6 907 |
| Подходящих рублёвых зарплат | 1 611 |
| Стеков Gold | 159 467 |
| Расхождений с частотами и воспроизведённой методикой ДЗ 3 | 0 |
| Дополнительных медиан при пороге 10 | 1 511 |
| Независимых проверок Iceberg | 21 / 21 |
| Время полного расчёта | 167,74 с |

Проверены 3 теста: очистка/типизация, точная медиана/пороги и междвижковая видимость коммитов/тегов.
PDF содержит 6 страниц; архив таблиц занимает около 360 МБ.

## Вариант и источник

Условие из ДЗ 3: `lower(name)` содержит `java`, `trim(role) = 'Программист, разработчик'`.
Исходный файл: `../rustfs-data/it_vacancies_2024.csv` (все ИТ-вакансии).
Отбор выполняется в Spark после сохранения всех строк в Bronze.
Исходный CSV не копируется в репозиторий; его размер и SHA-256 фиксируются в `results/run_summary.json`.

`baseline/` содержит неизменённые копии результатов и алгоритма из `../java-vacancy-analysis/`.
Для данного набора `lower/trim` Spark и `casefold/strip` Python дают одинаковые навыки;
это дополнительно контролируется полным сравнением частот и зарплатных групп.

## Запуск (Windows / Docker Desktop)

```powershell
powershell -ExecutionPolicy Bypass -File scripts/run.ps1
# другой путь к данным:
powershell -ExecutionPolicy Bypass -File scripts/run.ps1 -Source D:\data\it_vacancies_2024.csv
```

Скрипт собирает образ, запускает смысловые тесты, выполняет расчёт,
проверяет Iceberg независимым чтением PyIceberg, создаёт PDF и архив.
Нужны работающий Linux Docker Engine, доступ к PyPI/Maven и около 1,5 ГБ свободной памяти.
Первоначальная сборка скачивает PySpark и Java; повторная использует Docker-кеш.
`requirements.lock` фиксирует все версии пакетов реально проверенного Linux/Python 3.12 окружения.

Программа отказывается запускаться поверх существующего `lakehouse/catalog.db`, чтобы сохранить
доказательства предыдущего запуска. Для отдельного расчёта используйте новый `--root` внутри `/app`:

```powershell
docker run --rm --memory=1700m --mount "type=bind,source=${PWD},target=/app" --mount "type=bind,source=D:\data\it_vacancies_2024.csv,target=/input/it_vacancies_2024.csv,readonly" de-hw6-iceberg:1 src/pipeline.py --root /app/runs/second --baseline /app/baseline --as-of 2026-12-10
```

PDF, архив и проверка по умолчанию работают с основным запуском `/app`.
Все даты отсечения задаются явно; запуск для сдачи использует `2026-12-10`.

## Реализация

| Слой | Таблица | Содержание |
|---|---|---|
| Bronze | `bronze.vacancies` | Все исходные строки; все поля string; данные Parquet зарегистрированы через PyIceberg |
| Silver | `silver.vacancies` | Java-сегмент; даты, числа, boolean, массив навыков; скрытая партиция `month(published_at)` |
| Gold | `gold.skill_salaries` | Размер стека, массив навыков, все вакансии, число зарплат, точная медиана, порог |

Вся очистка, отбор варианта, зарплатная арифметика, комбинации и агрегации выполняются в PySpark.
Стеки строятся нативными `posexplode` и индексами `i < j < k`, без Python UDF.
Каждый уникальный стек встречается в вакансии один раз благодаря предварительной дедупликации навыков.
Для медианы используется точный `percentile(..., 0.5)`, а не приближённая оценка.
На драйвер передаются только рассчитанные Silver/Gold для записи PyIceberg.
Bronze передаётся между движками через Iceberg и Parquet без collect всех исходных строк.

### Качество данных

В коде объяснено назначение семи правил:

1. Непустые ID и название.
2. Корректная дата публикации не позже даты проверки.
3. Массив навыков без пустых токенов и дублей.
4. Корректное преобразование непустых числовых границ.
5. Неотрицательные конечные границы и `salary_from <= salary_to`.
6. Известные рублёвая валюта и налоговый флаг для указанной зарплаты.
7. Net-зарплата в диапазоне 10 000–2 000 000.

Дополнительно проверяется уникальность ID: неоднозначные дубликаты приводят к остановке,
чтобы не выбрать произвольный снимок вакансии.
Структурно плохие записи отправляются в карантин. Плохие зарплаты маскируются NULL,
вакансии остаются в частотах навыков. Вакансии без навыков сохраняются в Silver.
Счётчики нарушений независимы и могут пересекаться.

### Методика зарплаты и сверка с ДЗ 3

Одна оценка на вакансию: середина двух границ либо единственная известная граница.
Учебная модель пересчёта: при `gross=true` умножение на 0,87, при `false` сумма не меняется.
Без исторических курсов иностранные зарплаты не включаются в рублёвую медиану.
Группы с малой выборкой сохраняются с NULL-медианой.
Порог применяется к **salary_count**, а не к общему vacancy_count.

В фактическом ДЗ 3 использовались порог **5**, исходные суммы без net-пересчёта,
только RUR и только вакансии с зарплатой и навыками. Пайплайн отдельно воспроизводит эту
методику в Spark и сравнивает **все** опубликованные зарплатные группы и частоты с baseline.
Топ-10 сохранены отдельно. Изменения новой методики видны в `hw3_methodology_comparison.csv`:
старая/новая зарплатная выборка и старая/новая медиана для каждого стека.

### История витрины

1. Создать Gold с порогом 30.
2. Назначить Iceberg-тег **hw3** этому снапшоту.
3. Перезаписать ту же таблицу с порогом 10 и назначить тег **threshold10**.
4. Прочитать старую версию через `VERSION AS OF 'hw3'`, сравнить ключи, частоты и медианы.
5. Вывести metadata tables: snapshots, history, refs, partitions.

В истории три снапшота: первоначальный append и delete + append, которые PyIceberg
формирует при overwrite. Сравниваются две завершённые версии с тегами hw3 и threshold10.

`hw3` — имя новой витрины, сверенной с прошлой работой; это не утверждение
о совпадении нового net-расчёта со старым gross-расчётом.

## Артефакты сдачи

- `output/pdf/hw6_iceberg_report.pdf` — отчёт с фактическими результатами всех этапов.
- `output/hw6_iceberg_tables.zip` — SQLite-каталог, данные и метаданные трёх Iceberg-слоёв,
  обе версии Gold, результаты; внутри `CONTENTS.json` с SHA-256 каждого файла.
- `output/archive_info.json` — размер и SHA-256 архива.
- `results/run_summary.json`, `verification.json` — числовые итоги и независимые проверки.
- `results/top10_*`, `hw3_salary_top10_*` — топ-10 в трёх разрезах.
- `results/snapshots.csv`, `history.csv`, `refs.csv`, `silver_partitions.csv` — метаданные Iceberg.
- `results/newly_visible_medians.csv` — группы, получившие медиану после снижения порога.
- `logs/` — вывод сборки, тестов и собственного запуска.

В репозиторий включены код, baseline, results, логи проверок и PDF.
`lakehouse/` и ZIP исключены из git из-за размера; полный архив опубликован в GitHub Release v1.0.0.
Он содержит все три слоя Iceberg, SQLite-каталог, историю снапшотов и обе версии Gold.
Проверка распакованного архива также прошла все 21 условие; вывод находится в `logs/archive-restore.log`.
Исходный CSV не дублируется: все его строки доступны в Bronze внутри архива.

## Проверка и восстановление архива

Распакуйте ZIP в каталог проекта и смонтируйте его именно в `/app`: Iceberg хранит абсолютные
`file:///app/...` URI. SQLite JDBC и PyIceberg используют одинаковое имя каталога `lake`.
Каталог работает в режиме WAL: это устраняет блокировку коммита PyIceberg при активном
читателе Spark JDBC. Запись выполняется одним процессом; конкурентная запись не используется.
После внешних коммитов создаётся свежий SQL-сеанс Spark: SQLite JDBC-пул мог сохранять
устаревший вид каталога. Междвижковый регрессионный тест проверяет этот сценарий и тег hw3.

```powershell
docker run --rm --mount "type=bind,source=${PWD},target=/app" de-hw6-iceberg:1 scripts/verify.py
docker run --rm --mount "type=bind,source=${PWD},target=/app" de-hw6-iceberg:1 report/build_report.py
docker run --rm --memory=1200m --mount "type=bind,source=${PWD},target=/app" de-hw6-iceberg:1 src/query.py "SELECT * FROM lake.gold.skill_salaries VERSION AS OF 'hw3' ORDER BY vacancy_count DESC LIMIT 10"
```

Проверка заново читает Iceberg, включая тег hw3, проверяет пороги и неизменность старых медиан,
наличие файлов, месячную партицию и нулевые расхождения с ДЗ 3.

## Документация

- [PyIceberg: SQL catalog](https://py.iceberg.apache.org/configuration/)
- [Iceberg: Spark queries and time travel](https://iceberg.apache.org/docs/1.10.0/spark-queries/)
- [Iceberg: JDBC catalog](https://iceberg.apache.org/docs/1.10.0/jdbc/)
