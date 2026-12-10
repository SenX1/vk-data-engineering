# Домашнее задание 6

Вагин Арсений Антонович, ИИИ-3-ИнжДан-4-14. Вариант 5, PHP-вакансии.

В работе исходный CSV проходит три таблицы Iceberg. `bronze.vacancies` содержит все ИТ-вакансии со строковыми колонками, `silver.php_vacancies` содержит очищенный PHP-сегмент с партициями по месяцу публикации, а `gold.skill_salaries` содержит частоты и медианные зарплаты для навыков, пар и троек. Преобразования и расчёт стеков выполняются в локальном PySpark, чтение и запись Iceberg через PyIceberg, каталог хранится в SQLite.

В качестве усложнения все файлы таблиц размещены в S3-хранилище RustFS из ДЗ 2. Spark работает в режиме `local[2]`, распределённый кластер для этой работы не нужен.

## Файлы

`pipeline.py` выполняет расчёт и сохраняет консольные результаты, `verify.py` независимо проверяет их на Python. `check_storage.py` повторно читает каталог и обе версии таблицы из S3 в отдельном процессе. В `references` находятся частоты из ДЗ 3. Полные выгрузки обеих версий витрины лежат в `results`, журнал запуска и метаданные в `evidence`, каталог в `catalog/lakehouse.db`. Отчёт находится в `report.pdf`.

Первая версия gold имеет порог 30 известных зарплат и метку `hw3`, вторая версия порог 10. Число вакансий считается по всем вакансиям со стеком, а зарплатная медиана только по известным подходящим зарплатам. Метка `hw3` обозначает версию, которую сверяли с предыдущей работой, а не одинаковые правила пересчёта зарплаты.

Для рублёвых предложений `gross=true` применяется учебное допущение `net = gross * 0.87`, диапазон берётся по среднему двух границ или по единственной заполненной границе. Значения вне 10 000–2 000 000 рублей и зарплаты с неподходящей валютой получают NULL, сама вакансия остаётся для подсчёта частот. Отдельные колонки `hw3_salary_count` и `hw3_salary_median` повторяют старое правило ДЗ 3, где брались только зарплаты сразу на руки. В `verify.py` независимо проверяются оба правила и оба порога.

## Повторный запуск

Нужны Docker Desktop и запущенный RustFS с API на порту 19000. Исходный `it_vacancies_2024.csv` находится в загрузках. Положите рядом локальный `.env` с `RUSTFS_ACCESS_KEY` и `RUSTFS_SECRET_KEY`, этот файл не добавляется в репозиторий.

Команды выполняются из папки `lab06` в PowerShell.

```powershell
docker build -t vkedu-lakehouse:lab06 .
$taskWork = (Get-Location).Path
$taskInput = Join-Path $env:USERPROFILE 'Downloads'
docker run --rm --name vkedu-lab06 --memory 5g --cpus 2 --env-file .env `
  --mount "type=bind,source=$taskWork,target=/work" `
  --mount "type=bind,source=$taskInput,target=/input,readonly" `
  vkedu-lakehouse:lab06 python pipeline.py
docker run --rm --memory 2g `
  --mount "type=bind,source=$taskWork,target=/work" `
  --mount "type=bind,source=$taskInput,target=/input,readonly" `
  vkedu-lakehouse:lab06 python verify.py `
  --input /input/it_vacancies_2024.csv `
  --gold30 /work/results/gold30.csv --gold10 /work/results/gold10.csv `
  --output /work/evidence/verification.json
docker run --rm --memory 2g --env-file .env `
  --mount "type=bind,source=$taskWork,target=/work" `
  vkedu-lakehouse:lab06 python check_storage.py
```

Скрипт `run.ps1` объединяет основной запуск и независимую проверку, например `./run.ps1 -Build`. Для нового полного запуска нужна отдельная копия папки без прежнего каталога и новый префикс warehouse, поскольку первая версия и метка сохраняются как часть опыта. Исходный запуск не следует перезаписывать, иначе результаты в отчёте перестанут соответствовать журналам. Новый префикс можно передать через `run.ps1 -Warehouse s3://vkedu-lab06/repeat`, а параметры `--warehouse`, `--endpoint` и `--as-of` также доступны в `pipeline.py`.

Таблицы находятся в S3, поэтому вместо архива с файлами данных приложены история снапшотов, список объектов хранилища и результаты чтения обеих версий gold. Пароли в этих файлах отсутствуют.
