# ⚡ EventFlow

Розподілена система на Python для прийому, обробки та аналізу подій.

---

## 🛠️ Технологічний стек

- Python 3.12, Pydantic v2
- AWS
- AWS CDK (Python)
- FastAPI + Uvicorn
- SQLAlchemy 2 + Alembic
- boto3, opensearch-py, pyathena, structlog
- pytest + moto, locust, ruff, mypy
- Docker, Docker Compose, GitHub Actions

---

## 📁 Структура проєкту

```
EventFlow/
├── cdk/                       інфраструктура (AWS CDK)
│   ├── app.py                 точка входу, перемикачі
│   └── stacks/
│       ├── network_stack.py       VPC, підмережі, Security Groups
│       ├── storage_stack.py       KMS, S3, DynamoDB, RDS, OpenSearch
│       ├── ingest_stack.py        Cognito, API Gateway, Lambda Ingest, SQS / Kinesis
│       ├── processing_stack.py    Lambda Processor, ECS, EventBridge, SNS, Step Functions
│       └── analytics_stack.py     Glue, Athena, звіт, Budgets, Cost Anomaly Detection
├── src/
│   ├── common/                моделі подій, конфіг, JSON-логи
│   ├── ingest/                Lambda Ingest
│   ├── processor/             Lambda Processor
│   ├── worker/                воркер (ECS Fargate), агрегація, Alembic, Dockerfile
│   ├── orchestrator/          кроки Step Functions і їх локальний запуск
│   └── analytics/             щоденний звіт (Athena → S3 → SES)
├── scripts/
│   ├── local/                 локальний API, раннер Processor, створення ресурсів у moto
│   ├── seed_data.py           тестові події + перевірка всіх сховищ
│   ├── show_emails.py         «надіслані» листи SES
│   └── load_test.py           навантажувальний тест (locust)
├── tests/
│   ├── unit/                  частини системи окремо (moto)
│   ├── integration/           весь ланцюжок на moto + PostgreSQL
│   └── e2e/                   від POST /events до PostgreSQL
├── .github/workflows/ci.yml
├── docker-compose.yml
├── pyproject.toml
└── README.md
```

---

## ⚙️ Перемикачі CDK

Задаються в `cdk/cdk.json` або через `-c ключ=значення`

| Перемикач | За замовчуванням | Що робить |
|---|---|---|
| `use_kinesis` | `false` | `false` - між Ingest і Processor черга SQS; `true` - Kinesis Data Stream |
| `use_nat` | `false` | `false` - без NAT Gateway, воркер у публічній підмережі без вхідних правил; `true` - воркер у приватній підмережі через NAT |
| `domain_name` | - | Якщо задано: Route 53, сертифікат ACM і власний домен `api.<domain>` |
| `alert_email` | - | Email для SNS, SES, Budgets і Cost Anomaly Detection |

---

## 🚀 Покроковий запуск і перевірка

### 1️⃣ Встановлення

```
git clone <посилання-на-репозиторій>
cd EventFlow
py -3.12 -m venv venv
venv\Scripts\activate
pip install -e ".[dev]"
Copy-Item .env.example .env
```

`.env` містить налаштування локального запуску (`STREAM_MODE`); docker compose читає його автоматично

### 2️⃣ Запуск системи

```
docker compose up -d --build
docker compose ps -a
```

Піднімаються сервіси:

| Сервіс | Роль | Порт |
|---|---|---|
| `moto` | емулятор AWS (S3, SQS, Kinesis, DynamoDB, SNS, SES, Cognito, EventBridge та ін.) | 5000 |
| `postgres` | PostgreSQL замість RDS | 5433 |
| `init` | створює ресурси в moto і завершується (`Exited (0)`) | - |
| `ingest-api` | локальний API Gateway + перевірка JWT → Lambda Ingest | 8000 |
| `processor` | читає чергу і викликає Lambda Processor | - |
| `worker` | воркер (міграції Alembic при старті) | 8080 |

### 3️⃣ Змінні оточення для скриптів

Скрипти на комп'ютері звертаються до moto з тестовими ключами:

```
$env:AWS_ENDPOINT_URL="http://localhost:5000"; $env:AWS_ACCESS_KEY_ID="testing"; $env:AWS_SECRET_ACCESS_KEY="testing"; $env:AWS_DEFAULT_REGION="eu-central-1"
```

### 4️⃣ Одна подія через curl

```
$TOKEN = python -c "from scripts.seed_data import get_token; print(get_token())"
curl.exe -i -X POST http://localhost:8000/events -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{\"event_type\":\"click\",\"user_id\":\"u1\"}'
```

Очікується `202 Accepted` і `{"event_id": "..."}`. Без заголовка `Authorization` - `401 Unauthorized`

### 5️⃣ Пачка тестових подій

```
python -m scripts.seed_data --count 50
```

Скрипт надсилає події типів `page_view`, `click`, `purchase` і перевіряє, що всі вони з'явилися в S3, DynamoDB та PostgreSQL протягом 60 секунд:

```
Надіслано 50 подій на http://localhost:8000/events: 202 Accepted
  S3          50/50
  DynamoDB    50/50
  Postgres    50/50
OK: за 9.6 с (ліміт 60 с)
```

### 6️⃣ Щоденна агрегація (Step Functions)

Локально ті самі кроки стан-машини виконуються по черзі (за сьогоднішній день):

```
$TODAY = Get-Date -Format yyyy-MM-dd
docker compose exec worker python -m src.orchestrator.local_run --date $TODAY
docker compose exec postgres psql -U eventflow -c "select * from daily_aggregates"
```

### 7️⃣ Щоденний звіт на email (SES)

```
docker compose exec worker python -m src.analytics.report --date $TODAY
python -m scripts.show_emails
```

moto не надсилає листи, а зберігає їх у пам'яті; `show_emails.py` їх показує

### 8️⃣ Додатково

**Режим Kinesis:**

```
$env:STREAM_MODE="kinesis"; docker compose up -d
python -m scripts.seed_data --count 10
Remove-Item Env:STREAM_MODE; docker compose up -d
```

**OpenSearch:** Додайте в `.env` рядок `OPENSEARCH_URL=http://opensearch:9200` і запустіть:

```
docker compose --profile search up -d
curl.exe "http://localhost:9200/events/_count"
```

**Навантажувальний тест:**

```
locust -f scripts/load_test.py --host http://localhost:8000 --headless -u 20 -r 5 -t 1m
```

**Логи** (JSON):

```
docker compose logs -f processor worker
```

### 9️⃣ Зупинка

```
docker compose down
```

Дані в moto і PostgreSQL не зберігаються між запусками

---

## ✅ Тести та якість коду

```
ruff check .
ruff format --check .
mypy
pytest tests/unit --cov --cov-fail-under=80
pytest tests/integration
pytest tests/e2e
```

| Набір | Що перевіряє |
|---|---|
| `unit` | Ingest, Processor, Worker, агрегацію і звіт окремо; AWS - moto, PostgreSQL - SQLite. Покриття ~98 % |
| `integration` | весь ланцюжок на moto і PostgreSQL у режимах SQS і Kinesis (потрібен `docker compose up -d`) |
| `e2e` | `POST /events` з JWT → 202 → подія в PostgreSQL протягом 60 с; без токена → 401 |

Інфраструктура (без облікових даних AWS):

```
cd cdk
npx aws-cdk@2.1150.0 synth -q
npx aws-cdk@2.1150.0 synth -q -c use_kinesis=true -c use_nat=true
cd ..
```

---

## 🔁 CI

GitHub Actions (`.github/workflows/ci.yml`) на кожен push і pull request: встановлення → `ruff` → `mypy` → `pytest` (unit + integration, moto і PostgreSQL як service-контейнери) → `cdk synth` в обох режимах

---

## ☁️ Деплой в AWS

1. Налаштуйте облікові дані AWS (`aws configure`) і один раз створіть роль для OpenSearch:
   ```
   aws iam create-service-linked-role --aws-service-name opensearchservice.amazonaws.com
   ```
2. Bootstrap і деплой:
   ```
   cd cdk
   npx aws-cdk@2.1150.0 bootstrap
   npx aws-cdk@2.1150.0 deploy --all -c alert_email=you@example.com -c budget_usd=10
   ```
3. Підтвердіть підписку SNS і email у SES.
4. Створіть користувача в Cognito (`UserPoolId` / `UserPoolClientId` - у outputs стеку `EventFlowIngest`), отримайте ID token і надішліть `POST <Endpoint>/events` з `Authorization: Bearer <token>`
5. Після перевірки видаліть усі ресурси:
   ```
   npx aws-cdk@2.1150.0 destroy --all
   ```