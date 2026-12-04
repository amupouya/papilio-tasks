<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="600" alt="لوگوی Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p dir="rtl">تسک‌های پس‌زمینه و زمان‌بندی برای برنامه‌های ماژولار پایتون</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="وضعیت GitHub Actions CI" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?event=push"></a>
    <a href="CHANGELOG.md"><img alt="نسخهٔ توسعهٔ 0.1.0.dev1" src="https://img.shields.io/badge/version-0.1.0.dev1-087CFF?style=flat-square"></a>
    <a href="pyproject.toml"><img alt="Python 3.11+" src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white"></a>
    <a href="LICENSE"><img alt="مجوز MIT" src="https://img.shields.io/badge/license-MIT-7C3AED?style=flat-square"></a>
  </p>
  <p>
    <a href="README.md">English</a> ·
    <a href="docs/README.md">طراحی</a> ·
    <a href="CONTRIBUTING.md">مشارکت</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">انتشارها</a>
  </p>
</div>

## وضعیت پروژه

Papilio Tasks در مرحلهٔ اولیهٔ توسعه است. تسک‌های ماژولار Taskiq با InMemory در همان پردازه اجرا می‌شوند و در RabbitMQ با `include_router` مسیر می‌گیرند. [راهنمای شروع با بروکرها](docs/taskiq/brokers.md) و  را ببینید.

بستهٔ توسعه از همین پوشه قابل ساخت است. روش بررسی و بسته‌بندی در [راهنمای توسعه و انتشار](docs/development.md) آمده است.

## نصب از پوشهٔ پروژه

افزونهٔ بروکر موردنیاز را نصب کنید.

| بروکر | دستور |
| --- | --- |
| InMemory | `python -m pip install '.[taskiq]'` |
| RabbitMQ | `python -m pip install '.[taskiq-rabbit]'` |
| Redis مستقل، Cluster و Sentinel | `python -m pip install '.[taskiq-redis]'` |
| NATS Core و JetStream | `python -m pip install '.[taskiq-nats]'` |
| Kafka | `python -m pip install '.[taskiq-kafka]'` |
| ZeroMQ | `python -m pip install '.[taskiq-zmq]'` |
| Amazon SQS با Capo | `python -m pip install '.[taskiq-sqs]'` |
| Amazon SQS با aiobotocore | `python -m pip install '.[taskiq-aio-sqs]'` |
| PostgreSQL | `python -m pip install '.[taskiq-postgresql]'` |
| YDB | `python -m pip install '.[taskiq-ydb]'` |
| Azure Service Bus | `python -m pip install '.[taskiq-service-bus]'` |

راهنمای بروکرهای [Redis](docs/taskiq/redis.md)، [NATS](docs/taskiq/nats.md)، [Kafka](docs/taskiq/kafka.md)، [ZeroMQ](docs/taskiq/zmq.md)، [Amazon SQS](docs/taskiq/sqs.md)، [PostgreSQL](docs/taskiq/postgresql.md)، [YDB](docs/taskiq/ydb.md) و [Azure Service Bus](docs/taskiq/service-bus.md) را ببینید.

برای تزریق وابستگی هنگام اجرا یا ثبت مستقیم متد سرویس به‌عنوان تسک، extraٔ `taskiq-dishka` را کنار بروکر نصب کنید. برنامهٔ فرستنده می‌تواند با `taskiq-rabbit-dishka` یک producer مشترک برای RabbitMQ داشته باشد. [راهنمای Dishka در worker](docs/taskiq/dishka.md) · [راهنمای producer برای RabbitMQ با Dishka](docs/taskiq/rabbit-dishka.md)

زمان‌بندی‌های cron و دوره‌ای را روی روترهای تسک تعریف کنید یا زمان‌بندی‌ها را از ماژول‌های پروژه در برنامه جمع کنید. beat در حالت InMemory تسک‌ها را محلی اجرا می‌کند. برای ذخیرهٔ زمان‌بندی در Redis، NATS، PostgreSQL یا YDB به‌ترتیب از `taskiq-redis`، `taskiq-nats`، `taskiq-postgres-schedule` یا `taskiq-ydb` استفاده کنید. می‌توانید زمان‌بندیِ ذخیره‌شده را با شناسه بخوانید، جابه‌جا کنید، متوقف کنید یا ادامه دهید. [راهنمای زمان‌بندی](docs/taskiq/schedulers.md)

برای اجرای worker از `papilio-tasks broker run` و برای اجرای scheduler از `papilio-tasks scheduler beat` استفاده کنید. [راهنمای CLI](docs/taskiq/cli.md)

برای نگه‌داری نتیجه، InMemory، Redis، NATS Object Store، Amazon S3، PostgreSQL یا YDB را انتخاب کنید و نتیجهٔ ذخیره‌شده را با شناسهٔ تسک بخوانید. [راهنمای result backend](docs/taskiq/results.md)

اجرای تسک‌ها را لاگ کنید و روی بروکرهای پشتیبانی‌شده سیاست تایپ‌شدهٔ retry تعریف کنید. worker حالت retry را انتخاب می‌کند و می‌تواند تلاش بعدی را برای ارسال توسط beat ذخیره کند. این مسیر در ZeroMQ هم در دسترس است. [راهنمای middleware](docs/taskiq/middlewares.md)

## Powered by

[![Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF?style=flat-square)](https://taskiq-python.github.io/)

[مجوز MIT](LICENSE)
