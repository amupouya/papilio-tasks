<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="600" alt="لوگوی Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p dir="rtl">تسک‌های پس‌زمینه و زمان‌بندی برای برنامه‌های ماژولار پایتون</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="وضعیت GitHub Actions CI" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?event=push"></a>
    <a href="CHANGELOG.md"><img alt="نسخهٔ 2.0.0" src="https://img.shields.io/badge/version-2.0.0-087CFF?style=flat-square"></a>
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

نسخهٔ 2.0.0 یکپارچگی Taskiq برای تسک‌های تایپ‌دار، مسیریابی ماژولار بروکر، زمان‌بندی پایدار و تزریق وابستگی اختیاری با Dishka را ارائه می‌کند. [راهنمای شروع با بروکرها](docs/taskiq/brokers.md)

روش ساخت و بررسی بسته از همین پوشه در [راهنمای توسعه و انتشار](docs/development.md) آمده است.

## شروع سریع

افزونهٔ Taskiq را پس از انتشار با pip نصب کنید. برای استفاده از پوشهٔ پروژه پیش از انتشار، `bash scripts/setup-dev.sh taskiq` و بعد `source .venv/bin/activate` را اجرا کنید.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

این نمونه را در `jobs.py` ذخیره کنید.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryBroker

broker = InMemoryBroker()


@broker.task
async def add_one(value: int) -> int:
    return value + 1


async def main() -> None:
    async with broker:
        job = await add_one.kiq(41)
        result = await job.wait_result(timeout=5)
        print(result.return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

`python jobs.py` عدد `42` را چاپ می‌کند. اگر worker و فرستنده در فرایندهای جدا اجرا می‌شوند، از یک بروکر مشترک مثل RabbitMQ یا Redis استفاده کنید. افزونهٔ بروکر را با `python -m pip install 'papilio-tasks[taskiq-rabbit]'` یا `python -m pip install 'papilio-tasks[taskiq-redis]'` نصب کنید. [دستورهای worker و beat](docs/taskiq/cli.md)

## افزونه‌های بروکر و محیط توسعه

دستور بروکر موردنیاز را از ریشهٔ پروژه اجرا کنید، سپس با `source .venv/bin/activate` محیط را فعال کنید. برای نصب همهٔ بروکرها و Dishka در محیط توسعه، `bash scripts/setup-dev.sh` را اجرا کنید.

| بروکر | دستور |
| --- | --- |
| InMemory | `bash scripts/setup-dev.sh taskiq` |
| RabbitMQ | `bash scripts/setup-dev.sh taskiq-rabbit` |
| Redis مستقل، Cluster و Sentinel | `bash scripts/setup-dev.sh taskiq-redis` |
| NATS Core و JetStream | `bash scripts/setup-dev.sh taskiq-nats` |
| Kafka | `bash scripts/setup-dev.sh taskiq-kafka` |
| ZeroMQ | `bash scripts/setup-dev.sh taskiq-zmq` |
| Amazon SQS با Capo | `bash scripts/setup-dev.sh taskiq-sqs` |
| Amazon SQS با aiobotocore | `bash scripts/setup-dev.sh taskiq-aio-sqs` |
| PostgreSQL | `bash scripts/setup-dev.sh taskiq-postgresql` |
| YDB | `bash scripts/setup-dev.sh taskiq-ydb` |
| Azure Service Bus | `bash scripts/setup-dev.sh taskiq-service-bus` |

راهنمای بروکرهای [Redis](docs/taskiq/redis.md)، [NATS](docs/taskiq/nats.md)، [Kafka](docs/taskiq/kafka.md)، [ZeroMQ](docs/taskiq/zmq.md)، [Amazon SQS](docs/taskiq/sqs.md)، [PostgreSQL](docs/taskiq/postgresql.md)، [YDB](docs/taskiq/ydb.md) و [Azure Service Bus](docs/taskiq/service-bus.md) را ببینید.

برای تزریق وابستگی هنگام اجرا یا ثبت مستقیم متد سرویس به‌عنوان تسک، extraٔ `taskiq-dishka` را کنار بروکر نصب کنید. برنامهٔ فرستنده می‌تواند با `taskiq-rabbit-dishka` یک producer مشترک برای RabbitMQ داشته باشد. [راهنمای Dishka در worker](docs/taskiq/dishka.md) · [راهنمای producer برای RabbitMQ با Dishka](docs/taskiq/rabbit-dishka.md)

زمان‌بندی‌های cron و دوره‌ای را روی روترهای تسک تعریف کنید یا زمان‌بندی‌ها را از ماژول‌های پروژه در برنامه جمع کنید. beat در حالت InMemory تسک‌ها را محلی اجرا می‌کند. برای ذخیرهٔ زمان‌بندی در Redis، NATS، PostgreSQL یا YDB به‌ترتیب از `taskiq-redis`، `taskiq-nats`، `taskiq-postgres-schedule` یا `taskiq-ydb` استفاده کنید. می‌توانید زمان‌بندیِ ذخیره‌شده را با شناسه بخوانید، جابه‌جا کنید، متوقف کنید یا ادامه دهید. [راهنمای زمان‌بندی](docs/taskiq/schedulers.md)

بروکر را با `app.create_broker()` بسازید و worker را با `papilio-tasks broker run` اجرا کنید. برای کار زمان‌بندی‌شده، scheduler را با `app.create_scheduler()` بسازید و با `papilio-tasks scheduler beat` اجرا کنید. [راهنمای CLI](docs/taskiq/cli.md)

برای نگه‌داری نتیجه، InMemory، Redis، NATS Object Store، Amazon S3، PostgreSQL یا YDB را انتخاب کنید و نتیجهٔ ذخیره‌شده را با شناسهٔ تسک بخوانید. [راهنمای result backend](docs/taskiq/results.md)

اجرای تسک‌ها را لاگ کنید و روی بروکرهای پشتیبانی‌شده سیاست تایپ‌شدهٔ retry تعریف کنید. در لاگ می‌توانید نتیجهٔ انتشار مستقیم، ذخیره برای اجرای بعدی یا ارسال retry توسط beat را ببینید. [راهنمای middleware](docs/taskiq/middlewares.md)

## Powered by

[![Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF?style=flat-square)](https://taskiq-python.github.io/)

[مجوز MIT](LICENSE)
