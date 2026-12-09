<div align="center" dir="rtl">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-dark.webp">
    <img src="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-light.webp" width="540" alt="Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>تسک‌های پس‌زمینه، زمان‌بندی و رویداد برای برنامه‌های ماژولار پایتون، بر پایهٔ Taskiq، FastStream و Celery</p>
  <p>ساخته‌شده با <a href="https://taskiq-python.github.io/">Taskiq</a>، <a href="https://faststream.ag2.ai/">FastStream</a> و <a href="https://docs.celeryq.dev/">Celery</a></p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md"><img alt="نسخهٔ مخزن 4.1.2" src="https://img.shields.io/badge/version-4.1.2-087CFF"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="نسخهٔ منتشرشده در PyPI" src="https://img.shields.io/pypi/v/papilio-tasks?color=087CFF"></a>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="وضعیت CI روی main" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push"></a>
    <a href="https://t.me/papilio_framework"><img alt="کانال تلگرام Papilio" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="پایتون 3.11–3.14" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/LICENSE"><img alt="مجوز MIT" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/docs/README.md">مستندات</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">انتشارها</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md">تغییرات</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/README.md">English</a>
  </p>
</div>

تسک‌ها و مصرف‌کننده‌های رویداد را در ماژول مربوط به هر قابلیت تعریف کنید. روترهای آن‌ها را با `app.include_router()` کنار هم بگذارید و گزینهٔ نصب متناسب با برنامه‌تان را انتخاب کنید.

## قابلیت‌های اصلی

| یکپارچه‌سازی | کاربرد |
| --- | --- |
| [**Taskiq**](#اجرای-اولین-تسک-با-taskiq) | تسک‌ها را به صف ماژول مربوط بفرستید، نتیجه را بخوانید و زمان‌بندی‌های cron یا interval را با فرایند جداگانهٔ beat اجرا کنید. |
| [**FastStream**](#ارسال-اولین-رویداد-با-faststream) | رویدادهای تایپ‌دار را به مصرف‌کننده‌های مستقل بفرستید، تحویل مجدد بومی را تنظیم کنید و از Outbox و Inbox تراکنشی با PostgreSQL استفاده کنید. |
| [**Celery**][celery] | صف‌های هر ماژول را ترکیب کنید، گردش کار Canvas و تسک‌های دوره‌ای را اجرا کنید و ورکرها را با CLI پاپیلیو بررسی کنید. |

## اجرای اولین تسک با Taskiq

در محیط پایتون ۳.۱۱ تا ۳.۱۴، گزینهٔ نصب `taskiq` را اضافه کنید. این مثال یک روتر ثبت می‌کند و تسک را در همان فرایند، بدون سرویس خارجی، اجرا می‌کند.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

این مثال را با نام `jobs.py` ذخیره کنید.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryRouter

billing = InMemoryRouter()


@billing.task
async def total_cents(unit_cents: int, quantity: int) -> int:
    return unit_cents * quantity


app = InMemoryApp()
app.include_router(billing)


async def main() -> None:
    async with app.run() as runner:
        task = runner.task(total_cents)
        job = await task.kiq(unit_cents=125, quantity=3)
        result = await job.wait_result(timeout=5)
        print(result.raise_for_error().return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

```console
$ python jobs.py
375
```

[اجرای ورکر جداگانه][quickstart] · [مدیریت زمان‌بندی][schedules] · [خواندن نتیجه][results] · [تنظیم retry و لاگ][middlewares] · [تزریق وابستگی][dishka]

## ارسال اولین رویداد با FastStream

یک رویداد سفارش به هر دو مصرف‌کنندهٔ صدور فاکتور و اعلان، از طریق صف‌های جداگانهٔ RabbitMQ، می‌رسد. گزینه‌های RabbitMQ و CLI را برای نسخهٔ `4.1.2` نصب کنید. [نصب و اجرای RabbitMQ][events-install]

```bash
python -m pip install 'papilio-tasks[faststream-rabbit,faststream-cli]==4.1.2'
```

برای اجرای محلی RabbitMQ دستور زیر را اجرا کنید و منتظر آماده‌شدن بروکر بمانید. اگر نمونهٔ دیگری دارید، `RABBITMQ_URL` را در هر دو ترمینال تنظیم کنید.

```bash
docker run --rm -d -p 127.0.0.1:5672:5672 rabbitmq:4.4.1-alpine
```

این مثال را با نام `orders.py` ذخیره کنید.

```python
from asyncio import run
from os import getenv

from papilio_tasks.faststream.brokers.rabbit import RabbitApp, RabbitEvent, RabbitRouter

order_placed = RabbitEvent(
    str, name="orders.placed", exchange="demo.orders", routing_key="placed"
)
billing = RabbitRouter(queue="demo.billing")
notifications = RabbitRouter(queue="demo.notifications")


@billing.subscriber(order_placed)
async def invoice(order_id: str) -> None:
    print(f"Invoice created for {order_id}", flush=True)


@notifications.subscriber(order_placed)
async def notify(order_id: str) -> None:
    print(f"Notification sent for {order_id}", flush=True)


app = RabbitApp(getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"))
app.include_router(billing)
app.include_router(notifications)


async def publish_order() -> None:
    async with app.producer() as producer:
        await producer.publish(order_placed, "ORD-42")


if __name__ == "__main__":
    run(publish_order())
```

ورکر را در یک ترمینال اجرا کنید.

```bash
papilio-faststream worker run orders:app
```

پس از آماده‌شدن ورکر، در ترمینال دیگر رویداد را بفرستید.

```bash
python orders.py
```

ورکر هر دو پیام را چاپ می‌کند. ترتیب پیام‌ها ممکن است متفاوت باشد.

```text
Invoice created for ORD-42
Notification sent for ORD-42
```

[جداسازی ماژول‌ها و افزودن Dishka][events] · [تنظیم retry بومی][event-retry] · [افزودن Outbox و Inbox][event-reliability]

## انتخاب بروکر

Taskiq از اجرای درون‌حافظه‌ای و بسترهایی مثل RabbitMQ، Redis، NATS، Kafka، PostgreSQL و Amazon SQS پشتیبانی می‌کند. FastStream از RabbitMQ، Redis، NATS، MQTT و Kafka با درایورهای AIOKafka یا Confluent پشتیبانی می‌کند. Celery از RabbitMQ، Redis Lists، Amazon SQS، PostgreSQL PGMQ و دیگر بسترهای Kombu استفاده می‌کند. [راهنمای نصب و گزینه‌ها][install] · [بروکرهای Celery][celery-brokers]

## مجموعهٔ Papilio

| پروژه | کاربرد |
| --- | --- |
| [Papilio API](https://github.com/amupouya/papilio-api/blob/main/README.fa.md) | ساخت API با FastAPI و Litestar، کنترلرها، اعتبارسنجی و پاسخ‌های استاندارد |
| [Papilio DB](https://github.com/amupouya/papilio-db/blob/main/README.fa.md) | دسترسی به دیتابیس رابطه‌ای، repository، مهاجرت و مدیریت سشن |
| [Papilio Tools](https://github.com/amupouya/papilio-tools/blob/main/README.fa.md) | خواندن و نوشتن فایل، تنظیمات، بومی‌سازی و کش |

[اطلاعیهٔ نسخه‌ها در تلگرام](https://t.me/papilio_framework)

## مجوز

Papilio Tasks با [مجوز MIT][license] منتشر می‌شود.

[تغییرات نسخه‌ها][changelog] · [مشارکت][contributing] · [گزارش مشکل][issues]

[quickstart]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/quickstart.md
[events]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md
[celery]: https://github.com/amupouya/papilio-tasks/blob/main/docs/celery/quickstart.md
[celery-brokers]: https://github.com/amupouya/papilio-tasks/blob/main/docs/celery/quickstart.md#choose-a-broker-and-result-backend
[events-install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md#install-and-start-rabbitmq
[event-retry]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/retry.md
[event-reliability]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/reliability.md
[install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/installation.md
[schedules]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/schedulers.md
[results]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/results.md
[middlewares]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/middlewares.md
[dishka]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/dishka.md
[changelog]: https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md
[contributing]: https://github.com/amupouya/papilio-tasks/blob/main/CONTRIBUTING.md
[issues]: https://github.com/amupouya/papilio-tasks/issues
[license]: https://github.com/amupouya/papilio-tasks/blob/main/LICENSE
