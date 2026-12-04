<div align="center" dir="rtl">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-dark.webp">
    <img src="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-light.webp" width="540" alt="Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>تسک‌های پس‌زمینه، زمان‌بندی و رویدادها برای برنامه‌های ماژولار پایتون</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md#400"><img alt="نسخهٔ ۴.۰.۰ مخزن" src="https://img.shields.io/badge/version-4.0.0-087CFF"></a>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="وضعیت CI روی main" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="پایتون ۳.۱۱ تا ۳.۱۴" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/LICENSE"><img alt="مجوز MIT" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/docs/README.md">مستندات</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">نسخه‌ها</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/README.md">English</a>
  </p>
</div>

تسک‌ها و مصرف‌کننده‌های رویداد هر بخش را در روتر خودش تعریف کنید. با `app.include_router()` ورکرها و زمان‌بندهای Taskiq یا مصرف‌کننده‌های FastStream را کنار هم بگذارید.

## قابلیت‌های اصلی

| قابلیت | نحوهٔ استفاده |
| --- | --- |
| **مسیردهی ماژولار** | برای هر بخش صف یا exchange تعیین کنید و در صورت نیاز مقصد یک تسک را جداگانه عوض کنید. هر ورکر می‌تواند یک یا چند صف را مصرف کند. [مسیردهی RabbitMQ][routing] |
| **ارسال تسک و اجرای ورکر** | `app.producer()` را برای چند ارسال استفاده کنید. خروجی `app.create_broker()` را با `papilio-tasks broker run` اجرا کنید. [آموزش ورکر][quickstart] |
| **زمان‌بندی و beat** | روی تسک `Cron` یا `Interval` بگذارید و خروجی `app.create_scheduler()` را با `papilio-tasks scheduler beat` اجرا کنید. زمان‌بندی را ذخیره کنید و با شناسه‌اش بخوانید، متوقف کنید، دوباره فعال کنید یا تغییر دهید. [راهنمای زمان‌بندی][schedules] |
| **نتیجه، retry و لاگ** | نتیجه را با شناسهٔ تسک بخوانید، روی خطاهای مشخص دوباره تلاش کنید و هر تلاش را در لاگ ببینید. [نتایج][results] · [میان‌افزارها][middlewares] |
| **تزریق وابستگی با Dishka** | سرویس‌ها را به تسک ورکر تزریق کنید یا مدیریت producer مشترک را به Dishka بسپارید. [وابستگی‌های ورکر][dishka] · [provider فرستنده][producer] |
| **رویدادهای ماژولار** | یک رویداد را به مصرف‌کننده‌های مستقل هر بخش برسانید، برنامه را با `papilio-faststream worker run` اجرا کنید و برای عملیات پایگاه‌داده از Outbox و Inbox استفاده کنید. [آموزش FastStream][events] |

## اولین تسک را اجرا کنید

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

## broker خودتان را انتخاب کنید

همین الگو را می‌توانید با RabbitMQ، Redis، NATS، Kafka، PostgreSQL یا Amazon SQS استفاده کنید. [نصب و فهرست کامل brokerها][install]

## ساخته‌شده با

[![Powered by Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF)](https://taskiq-python.github.io/)
[![Powered by FastStream](https://img.shields.io/badge/FastStream-event%20consumers-087CFF)](https://faststream.ag2.ai/)

[تغییرات نسخه‌ها][changelog] · [مشارکت][contributing] · [گزارش مشکل][issues] · [مجوز MIT][license]

[routing]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/brokers.md#compose-a-modular-rabbitmq-worker
[producer]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/rabbit-dishka.md
[quickstart]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/quickstart.md
[events]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md
[install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/installation.md
[schedules]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/schedulers.md
[results]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/results.md
[middlewares]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/middlewares.md
[dishka]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/dishka.md
[changelog]: https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md
[contributing]: https://github.com/amupouya/papilio-tasks/blob/main/CONTRIBUTING.md
[issues]: https://github.com/amupouya/papilio-tasks/issues
[license]: https://github.com/amupouya/papilio-tasks/blob/main/LICENSE
