# Лабораторная работа 5

Вагин Арсений Антонович, ИИИ-3-ИнжДан-4-14.

В этой работе программа из ДЗ 3 считает пары навыков для PHP-вакансий в Kubernetes. Данные и промежуточные результаты хранятся в RustFS внутри того же кластера. Четыре задания обрабатывают разные части исходного CSV, затем отдельное задание складывает частоты пар.

В `src` находится программа, в `manifests` конфигурация Kubernetes, в `evidence` журналы и состояния задач, в `results` итоговые частоты и проверка совпадения с ДЗ 3. Отчёт находится в `report.pdf`.

## Повторный запуск

Нужны Docker Desktop, Python 3.11 или новее, kind и kubectl. Команды ниже выполняются из папки `lab05` в PowerShell. kind и kubectl должны быть в PATH, либо в локальной папке `tools`.

```powershell
python -m pip install -r requirements.txt
docker build -t vkedu-pairs:lab05 .
docker pull alpine:3.21
docker pull rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
docker tag rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c vkedu-rustfs:lab05
kind create cluster --config kind.yaml --kubeconfig .kubeconfig
python fix_cgroups.py
python load_images.py
Copy-Item .env.example .env
```

В `.env` нужно записать свои ключи из ДЗ 2. Этот файл и `.kubeconfig` в репозиторий не добавляются. `fix_cgroups.py` нужен для Docker Desktop с cgroup v1, когда контроллер `misc` есть в ядре, но не смонтирован внутри узлов kind. Скрипт работает только с двумя узлами `vkedu`.

```powershell
python manage.py setup
python manage.py memory --endpoint http://host.docker.internal:19000
kubectl --kubeconfig .kubeconfig apply -f manifests/rustfs.yaml
kubectl --kubeconfig .kubeconfig rollout status statefulset/rustfs -n vkedu
python prepare_data.py split --input C:/Users/arseni/Downloads/it_vacancies_2024.csv
python prepare_data.py migrate
python manage.py parallel --endpoint http://rustfs:9000
python verify_results.py --reference ../lab03/results/mapreduce/skills_2.csv
python manage.py scheduling --endpoint http://rustfs:9000
python manage.py quota
```

Первый тест памяти читает S3 из ДЗ 2 через порт 19000. После переноса все задания используют внутренний адрес `http://rustfs:9000`. С ноутбука новое хранилище доступно на `http://127.0.0.1:19010`, консоль на порту 19011.

В `kind.yaml` узлу оставлены 2 CPU для размещения задач, поэтому нехватку ресурсов можно показать без полной загрузки процессора ноутбука. Значение `systemReserved.cpu` равно 14 для Docker с 16 доступными CPU, на другом компьютере его нужно подобрать под число CPU. Для этого опыта требуется не меньше двух доступных CPU на рабочем узле после резерва.

CSV делится по записям, поэтому переносы строк внутри кавычек не ломают разбиение. В итоговом сравнении проверяются все пары и их частоты, а топ-10 сортируется по убыванию частоты и затем по названиям навыков. Значения результатов не зашиты в программу.

Названия экспериментальных Jobs постоянные. Перед повторением отдельного опыта нужно удалить его завершённые Jobs, иначе Kubernetes сохранит прежний запуск. Удаление кластера также удаляет его локальное хранилище, поэтому для повторения всех шагов данные снова копируются из ДЗ 2.
