# Лабораторная работа 5. Управление ресурсами в Kubernetes

Вагин Арсений Антонович, группа ИИИ-3-ИнжДан-4-14.
Вариант 5, PHP-вакансии.

## Реализация

Расчёт пар навыков из ДЗ 3 выполняется в Kubernetes. Данные и промежуточные результаты хранятся в RustFS внутри кластера. Четыре задания обрабатывают части исходного CSV, отдельное задание объединяет частоты пар.

Проверены завершение по памяти с причиной `OOMKilled`, подбор лимита по измеренному пику, ожидание при нехватке CPU, вытеснение по приоритету и ограничение ресурсов через ResourceQuota. Итоговые частоты сверены с ДЗ 3.

## Файлы

| Путь | Содержимое |
| --- | --- |
| `src/` | Программа расчёта пар навыков |
| `manifests/` | Манифесты Kubernetes |
| `evidence/` | Журналы, состояния задач и результаты экспериментов |
| `results/` | Итоговые частоты и результаты проверки |
| [report.pdf](report.pdf) | Отчёт |

## Требования

Docker Desktop с Linux-контейнерами, Python 3.11 или новее, kind и kubectl. Исполняемые файлы kind и kubectl должны находиться в PATH либо в папке `tools`.

Для исходного S3 используется RustFS из ДЗ 2 с API на порту 19000. Файл `.env` содержит его ключи доступа, образец приведён в `.env.example`. Файлы `.env` и `.kubeconfig` исключены из Git.

В сохранённой конфигурации Docker доступны 16 CPU, из которых 14 указаны в `systemReserved.cpu`. Рабочему узлу оставлены 2 CPU для планирования задач. На системе с другим числом CPU резерв корректируется до создания кластера.

## Запуск

Команды выполняются из папки `lab05` в PowerShell. После копирования `.env.example` в `.env` в файл вносятся ключи доступа к исходному RustFS.

```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env
docker build -t vkedu-pairs:lab05 .
docker pull alpine:3.21
docker pull rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
docker tag rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c vkedu-rustfs:lab05
kind create cluster --config kind.yaml --kubeconfig .kubeconfig
python fix_cgroups.py
python load_images.py
```

`fix_cgroups.py` подключает отсутствующие контроллеры cgroup v1 внутри узлов kind. В использованном окружении таким контроллером был `misc`. Скрипт обращается только к узлам `vkedu-control-plane` и `vkedu-worker`.

```powershell
python manage.py setup
python manage.py memory --endpoint http://host.docker.internal:19000
kubectl --kubeconfig .kubeconfig apply -f manifests/rustfs.yaml
kubectl --kubeconfig .kubeconfig rollout status statefulset/rustfs -n vkedu
python prepare_data.py split --input "$env:USERPROFILE/Downloads/it_vacancies_2024.csv"
python prepare_data.py migrate
python manage.py parallel --endpoint http://rustfs:9000
python verify_results.py --reference ../lab03/results/mapreduce/skills_2.csv
python manage.py scheduling --endpoint http://rustfs:9000
python manage.py quota
```

Тест памяти использует исходное S3 на порту 19000. После переноса данных задания обращаются к хранилищу внутри кластера по адресу `http://rustfs:9000`. С хостовой системы API доступен по адресу `http://127.0.0.1:19010`, консоль по адресу `http://127.0.0.1:19011`.

CSV делится по записям с учётом переносов строк внутри полей. Проверка сравнивает все пары и их частоты. Топ-10 упорядочивается по убыванию частоты, при равенстве по названиям навыков.

Имена экспериментальных Jobs постоянны. Перед повторением отдельного эксперимента его завершённые Jobs удаляются. После удаления кластера локальные данные RustFS внутри него также удаляются, при новом развёртывании они повторно копируются из исходного S3.
