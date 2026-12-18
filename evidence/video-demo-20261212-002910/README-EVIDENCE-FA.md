# راهنمای پوشه شواهد و ضبط ویدئو

شناسه اجرا: `20261212-002910`

## محتویات
- `console-transcript.log`: متن کامل خروجی CMD در همین اجرای واقعی.
- `SUMMARY.txt` و `SUMMARY.md`: نتیجه PASS / FAIL / SKIP.
- `RESULTS.csv`: نتایج ساخت‌یافته برای Excel.
- `RUN-METADATA.txt`: نسخه Python، سیستم میزبان، زمان اجرا و تنظیمات اجرا.
- `commands/`: فرمان‌ها و خروجی کامل هر فرمان.
- `snapshots/`: وضعیت Kubernetes، Podها، PVCها، Kafka Topics، Consumer Groups و PostgreSQL در نقاط مختلف.
- `live/`: لاگ کامل ACKهای Producer و Port Forward؛ در کنسول پیشرفت ACKها به‌صورت زنده نمایش داده می‌شود.
- `source-snapshot/`: کپی سورس‌های استفاده‌شده؛ مقادیر Secret محلی در نسخه شواهد Redact شده‌اند.
- `MANIFEST-SHA256.txt`: هش SHA-256 فایل‌ها برای کنترل یکپارچگی.

## پیشنهاد برای ارائه ویدئویی
1. `console-transcript.log` را از Pre-flight شروع کنید.
2. `snapshots/00-preflight` را نشان دهید: سه Broker، PostgreSQL، Producer، چهار Consumer، PVCها و Topicها.
3. هنگام بار، خطوط `[LIVE] Producer ACK progress` و فایل کامل ACK را نشان دهید.
4. در Test 02 حذف Pod و ساخته‌شدن Pod جایگزین را نشان دهید.
5. در Test 03 رکورد Deduplication و در Test 05 پیام DLQ را نشان دهید.
6. در Test 06 پیام تأیید Offset Reset را نمایش دهید.
7. در Bonus، Snapshotهای حین خرابی و پس از بازیابی Broker را مقایسه کنید.
8. پایان کار `SUMMARY.txt` و فایل ZIP شواهد را نشان دهید.

این پوشه فقط خروجی‌های جمع‌آوری‌شده از همین اجرای واقعی را دارد. ویدئو و Screenshot صفحه را جداگانه با ابزار ضبط صفحه ویندوز ذخیره کنید.
