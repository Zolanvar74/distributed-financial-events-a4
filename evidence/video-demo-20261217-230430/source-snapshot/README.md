# تمرین چهارم سیستم‌های توزیع‌شده
## Real-Time Financial Event Processing with Apache Kafka on Kubernetes

این مخزن یک سامانه نمونه برای انتشار و پردازش مستقل رویدادهای مالی با Apache Kafka روی Kubernetes/Minikube است. پروژه برای اجرای محلی طراحی شده و شامل Kafka سه‌کارگزاری در حالت KRaft، Producer، دو Consumer مستقل، PostgreSQL، Retry، DLQ، Deduplication و آزمایش‌های خرابی است.

> **مهم:** این پروژه برای محیط آموزشی و Minikube است. رمز پیش‌فرض Secret صرفاً محلی است؛ برای محیط واقعی باید رمزها، TLS/SASL، سیاست‌های دسترسی و تنظیمات عملیاتی تکمیل شوند. هیچ‌یک از آزمایش‌ها پیشاپیش اجراشده فرض نشده‌اند؛ شواهد باید از اجرای واقعی شما ثبت شوند.

---

## 1. تطبیق با صورت تمرین

| الزام صورت تمرین | محل پیاده‌سازی |
|---|---|
| Producer و حداقل دو Consumer مستقل | `app/producer.py` و `app/consumer.py` با Roleهای مستقل |
| Kafka روی Kubernetes | `k8s/kafka.yaml` و `kafka/` |
| حداقل سه Partition | Job ساخت Topic در `k8s/kafka-topics-job.yaml` |
| کلید معنادار برای ترتیب | کلید Kafka برابر `account_id` |
| Consumer Group مستقل | `analytics-group` و `fraud-group` |
| مصرف موازی | دو Replica برای هر Deployment مصرف‌کننده |
| Offset management | `enable_auto_commit=False` و Commit پس از ذخیره DB یا DLQ |
| جلوگیری از اثر تکراری | `event_id` کلید اصلی جدول‌های خروجی PostgreSQL |
| پایگاه داده | PostgreSQL StatefulSet با PVC |
| Retry و DLQ | تلاش مجدد با Backoff و Topic مستقل `financial-events-dlq` |
| Kafka پایدار | StatefulSet سه‌Replica با PVC مستقل برای هر Broker |
| پیکربندی و سلامت | ConfigMap، Secret، Health/Readiness و لاگ‌های ساختاریافته |
| بونوس خرابی Broker | سه Broker، RF=3، `min.insync.replicas=2` و Producer با `acks=all` |

## 2. معماری

```text
                    HTTP POST /events
                           |
                           v
                +----------------------+
                | Financial Producer   |
                | FastAPI / acks=all   |
                +----------+-----------+
                           |
                           | key = account_id
                           v
        +---------------------------------------------+
        |            Kafka KRaft Cluster              |
        |  Broker-0   Broker-1   Broker-2             |
        |  3 partitions / replication factor = 3      |
        |  min.insync.replicas = 2                    |
        +----------------------+----------------------+
                               |
                +--------------+---------------+
                |                              |
                v                              v
       +------------------+           +------------------+
       | analytics-group  |           | fraud-group      |
       | 2 Consumer Pods  |           | 2 Consumer Pods  |
       +--------+---------+           +--------+---------+
                |                              |
                v                              v
       +------------------+           +------------------+
       | analytics_events |           | fraud_events     |
       | PostgreSQL       |           | PostgreSQL       |
       +------------------+           +------------------+

       Invalid / exhausted messages ---> financial-events-dlq
```

Namespace تمام منابع Kubernetes برابر `banking-a4` است.

## 3. ساختار پروژه

```text
distributed-financial-events-a4/
├── app/
│   ├── producer.py
│   ├── consumer.py
│   ├── schemas.py
│   ├── db.py
│   ├── config.py
│   └── admin.py
├── kafka/
│   ├── Dockerfile
│   └── entrypoint.sh
├── k8s/
│   ├── namespace.yaml
│   ├── config.yaml
│   ├── postgres.yaml
│   ├── kafka.yaml
│   ├── kafka-topics-job.yaml
│   ├── applications.yaml
│   └── kustomization.yaml
├── scripts/
│   ├── demo.py
│   ├── replay.py
│   ├── ordering.py
│   ├── load.py
│   └── automated_tests.py
├── evidence/
├── run-required-tests.cmd
├── run-bonus-tests.cmd
├── run-complete-suite.cmd
├── run-video-demo.cmd
├── setup-minikube.cmd
├── Dockerfile
├── requirements.txt
└── README.md
```

## 4. پیش‌نیازها

راهنمای اصلی زیر برای **Windows 10/11 و Command Prompt (CMD)** نوشته شده است. در صورت استفاده از PowerShell، مسیرها را مطابق محیط خود تنظیم کنید.

نصب کنید:

1. Docker Desktop و اجرای آن
2. Minikube
3. kubectl
4. Python 3.11 یا جدیدتر (برای اجرای اسکریپت‌های تولید داده روی میزبان)

در CMD بررسی کنید:

```cmd
docker version
minikube version
kubectl version --client
py -0p
py -3 --version
```

برای اجرای خودکار تست‌ها Python 3.11 یا جدیدتر لازم است. در نسخه اصلاح‌شده، هر چهار ورودی تست (`run-complete-suite.cmd`، `run-required-tests.cmd`، `run-bonus-tests.cmd` و `run-test-01.cmd`) یکسان عمل می‌کنند: ابتدا `py -3` را با بررسی نسخه اجرا می‌کنند و فقط اگر نسخه آن حداقل 3.11 باشد از آن استفاده می‌کنند؛ در غیر این صورت `python` را نیز با بررسی نسخه امتحان می‌کنند. بنابراین اگر `python` به 3.7 اشاره کند اما `py -3` به 3.13 برسد، تست‌ها با 3.13 اجرا می‌شوند. نسخه و مسیر Interpreter انتخاب‌شده پیش از شروع تست چاپ می‌شود. فایل‌های `run-*.cmd` ابتدا با Windows Python Launcher دستور `py -3` را امتحان می‌کنند و نسخه مناسب را حتی اگر دستور `python` به Python قدیمی‌تری مثل 3.7 اشاره کند، انتخاب می‌کنند. اگر `py -3` در دسترس نباشد، نسخه `python` در PATH بررسی می‌شود.

برای Minikube حداقل پیشنهادی این پروژه: 6 CPU، حدود 8GB RAM و 30GB فضای دیسک. اگر سیستم منابع کمتری دارد، ممکن است لازم باشد منابع را کاهش دهید؛ اما Kafka سه‌کارگزاری به حافظه کافی نیاز دارد.

## 5. اجرای کامل از صفر

### اجرای خودکار پیشنهادی در Windows CMD

پس از نصب پیش‌نیازها و باز بودن Docker Desktop، از CMD وارد پوشه پروژه شوید و فقط این دستور را اجرا کنید:

```cmd
cd /d C:\PATH\TO\distributed-financial-events-a4
setup-minikube.cmd
```

این اسکریپت Minikube را در صورت نیاز راه‌اندازی می‌کند، دو Image را می‌سازد، Manifestها را اعمال می‌کند و برای Ready شدن PostgreSQL، Kafka، Topicها و برنامه‌ها منتظر می‌ماند. اگر خطایی رخ دهد، با کد خروج غیرصفر متوقف می‌شود تا خطا پنهان نماند. `C:\PATH\TO` را با مسیر واقعی پوشه جایگزین کنید.

اگر ترجیح می‌دهید مراحل را دستی اجرا کنید، ادامه همین بخش را از مرحله 1 دنبال کنید.

### مرحله 1 ـ ورود به پوشه پروژه

پس از Extract کردن ZIP:

```cmd
cd /d C:\PATH\TO\distributed-financial-events-a4
```

`C:\PATH\TO` را با مسیر واقعی پوشه جایگزین کنید.

### مرحله 2 ـ راه‌اندازی Minikube

Docker Desktop باید باز و آماده باشد:

```cmd
minikube start --driver=docker --cpus=6 --memory=8192 --disk-size=30g
kubectl config use-context minikube
kubectl get nodes -o wide
```

خروجی `kubectl get nodes` باید حداقل یک Node با وضعیت `Ready` نشان دهد.

### مرحله 3 ـ ساخت Imageها داخل Minikube

هر دو Image را در محیط Docker خود Minikube بسازید تا نیازی به Push کردن برای اجرای محلی نباشد:

```cmd
minikube image build -t bank-kafka:3.9.1 .\kafka
minikube image build -t bank-event-app:1.0 .
minikube image ls
```

اگر Build شکست خورد، ابتدا مطمئن شوید Docker Desktop فعال است و Minikube با Driver داکر اجرا شده است.

### مرحله 4 ـ بررسی Secret محلی

فایل `k8s/config.yaml` شامل رمز آزمایشی `local-dev-change-me` است. این رمز فقط برای آزمایش محلی است. اگر آن را تغییر می‌دهید، مقدار `POSTGRES_PASSWORD` و رمز داخل `DATABASE_URL` را با هم هماهنگ کنید.

### مرحله 5 ـ ایجاد همه منابع Kubernetes

```cmd
kubectl apply -k k8s
```

این دستور Namespace، ConfigMap، Secret، PostgreSQL، Kafka، Job ساخت Topicها، Producer و Consumerها را ایجاد می‌کند.

### مرحله 6 ـ انتظار برای آماده‌شدن اجزا

```cmd
kubectl -n banking-a4 rollout status statefulset/postgres --timeout=300s
kubectl -n banking-a4 rollout status statefulset/kafka --timeout=600s
kubectl -n banking-a4 wait --for=condition=complete job/kafka-topic-init --timeout=300s
kubectl -n banking-a4 rollout status deployment/producer --timeout=300s
kubectl -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
kubectl -n banking-a4 rollout status deployment/fraud-consumer --timeout=300s
```

وضعیت کلی:

```cmd
kubectl -n banking-a4 get pods -o wide
kubectl -n banking-a4 get services
kubectl -n banking-a4 get pvc
```

انتظار می‌رود سه Pod برای Kafka، یک Pod برای PostgreSQL، یک Pod برای Producer و دو Pod برای هر Consumer داشته باشید.

### مرحله 7 ـ بررسی Topicها و تنظیمات Replication

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events-dlq
```

برای Topic اصلی باید سه Partition و Replication Factor برابر 3 دیده شود. در حالت عادی و پس از همگام‌شدن Replicaها، ISR هر Partition باید شامل سه Broker باشد.

### مرحله 8 ـ دسترسی HTTP به Producer

در **ترمینال شماره 1** این دستور را اجرا کنید و ترمینال را باز نگه دارید:

```cmd
kubectl -n banking-a4 port-forward svc/producer 8000:8000
```

در **ترمینال شماره 2** به پوشه پروژه بروید و اسکریپت‌ها را اجرا کنید:

```cmd
cd /d C:\PATH\TO\distributed-financial-events-a4
python scripts\demo.py --base-url http://127.0.0.1:8000
```

برای مشاهده سلامت Producer، در یک پنجره دیگر می‌توانید اجرا کنید:

```cmd
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/ready
curl http://127.0.0.1:8000/metrics
```

نمونه درخواست مستقیم:

```cmd
curl -X POST http://127.0.0.1:8000/events -H "Content-Type: application/json" -d "{\"event_id\":\"manual-event-0001\",\"account_id\":\"ACC-9001\",\"event_type\":\"DEPOSIT\",\"amount\":\"1500.00\",\"currency\":\"IRR\"}"
```

پاسخ Producer شامل Topic، Partition و Offset واقعی پیام است.

## 6. بررسی نتایج پردازش

پس از تولید رویدادها چند ثانیه برای پردازش Consumerها صبر کنید، سپس:

```cmd
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin verify
```

این دستور تعداد رکوردهای ذخیره‌شده در دو جدول را نشان می‌دهد.

لاگ‌های Consumerها:

```cmd
kubectl -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
kubectl -n banking-a4 logs -l app=fraud-consumer --prefix --tail=100
```

در لاگ‌ها به این موارد توجه کنید:

- `PARTITION_ASSIGNMENT`: تخصیص Partitionها به اعضای گروه
- `PROCESSED`: پردازش پیام
- `duplicate_skipped`: تکراری‌بودن event_id
- `OFFSET_COMMITTED`: Commit شدن Offset
- `SENT_TO_DLQ`: انتقال پیام به DLQ

وضعیت Consumer Groupها:

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group fraud-group
```

## 7. آزمایش‌های اجباری

برای هر آزمایش، Setup، فرمان اجرا، رفتار مشاهده‌شده و مدرک واقعی را در گزارش نهایی ثبت کنید. خروجی‌های ترمینال را در پوشه `evidence` ذخیره کنید.

### اجرای خودکار آزمایش‌ها در Windows CMD

برای اجرای خودکار آزمایش‌ها، CMD را در پوشه اصلی پروژه باز کنید. لازم نیست `setup-minikube.cmd` را دوباره اجرا کنید؛ کلاستر و Workloadهای فعلی باید از قبل آماده باشند.

| فایل | عملکرد |
|---|---|
| `run-required-tests.cmd` | اجرای شش آزمایش اجباری Assignment به‌ترتیب |
| `run-bonus-tests.cmd` | اجرای مستقل آزمایش خرابی Broker و بازیابی Replica |
| `run-complete-suite.cmd` | اجرای شش آزمایش اجباری و سپس بونوس |

پیشنهاد می‌شود ابتدا `run-required-tests.cmd` را اجرا کنید. پس از موفقیت آن، `run-bonus-tests.cmd` را اجرا کنید. اگر می‌خواهید همه موارد پشت‌سرهم اجرا شوند، `run-complete-suite.cmd` را انتخاب کنید.

هر مرحله عنوان انگلیسی، نتیجه مورد انتظار و نتیجه واقعی `[PASS]`، `[FAIL]` یا `[SKIP]` را چاپ می‌کند. اسکریپت خودش یک Port Forward موقت برای Producer باز می‌کند و در پایان آن را می‌بندد؛ بنابراین لازم نیست ترمینال جداگانه‌ای برای Port Forward باز کنید.

**پیش‌نیاز اجرای تست‌ها:** Docker Desktop و Minikube روشن باشند؛ Python 3.11+ نصب باشد؛ دستورهای `py` (Windows Python Launcher) یا `python` و نیز `minikube` در `PATH` باشند؛ تمام Podهای Kafka، PostgreSQL، Producer و Consumerها Ready باشند. فایل‌های CMD نسخه Python را خودکار انتخاب می‌کنند: ابتدا `py -3` و سپس `python` را بررسی می‌کنند. اگر هر دو به نسخه قدیمی اشاره کنند، باید Python 3.11+ نصب شود. اسکریپت از `minikube kubectl --` استفاده می‌کند تا اختلاف نسخه `kubectl` میزبان با Kubernetes داخل Minikube ایجاد مشکل نکند.

**دو مرحله نیازمند تأیید شما هستند:** آزمایش Offset Restart، Offset گروه `analytics-group` را به ابتدای Topic برمی‌گرداند؛ آزمایش بونوس نیز Kafka را موقتاً از سه Broker به دو Broker کاهش می‌دهد و سپس آن را به سه برمی‌گرداند. اسکریپت پیش از هر دو عملیات تأیید صریح `YES` می‌خواهد. هیچ‌یک از آزمایش‌ها Namespace، PVC یا ردیف‌های PostgreSQL را حذف نمی‌کند.

در ابتدای اجرا، Pre-flight موارد زیر را بررسی می‌کند: وضعیت Minikube، تعداد Podهای آماده، اتصال Producer به PostgreSQL از طریق Secret، آمادگی HTTP Producer، سه Partition و Replication Factor برابر سه. اگر Pre-flight شکست بخورد، آزمایش‌ها آغاز نمی‌شوند.

پس از اجرا، خروجی هر دستور و گزارش نهایی در مسیر زیر ذخیره می‌شود:

```text
evidence\automated-YYYYMMDD-HHMMSS\
```

فایل `SUMMARY.txt` نتیجه همه مراحل را جمع‌بندی می‌کند. `PASS` فقط پس از بررسی واقعی Kafka Consumer Groups، Offset/Lag، لاگ‌ها و وضعیت PostgreSQL ثبت می‌شود؛ صرفاً Running بودن Pod یا موفقیت HTTP برای PASS کافی نیست.



### حالت ضبط ویدئو و جمع‌آوری شواهد کامل (Live Video Mode)

برای اجرای نمایشی با لاگ‌های زنده و ذخیره خودکار شواهد، CMD را در پوشه اصلی پروژه باز کنید:

```cmd
cd /d E:\SharifiProject\distributed-financial-events-a4
run-video-demo.cmd
```

یا فایل اجرای کامل معمول را اجرا کنید؛ این فایل نیز همین حالت نمایشی را فعال می‌کند:

```cmd
run-complete-suite.cmd
```

در این حالت، علاوه بر عنوان انگلیسی هر آزمایش و نتیجه مورد انتظار، موارد زیر در CMD نمایش داده می‌شود:

- پیشرفت ACKهای Producer به‌صورت زنده (هر 25 پیام و در پایان هر بار تولید بار).
- خطوط کلیدی لاگ Consumerها مانند `PROCESSED`، `OFFSET_COMMITTED`، `PARTITION_ASSIGNMENT`، `SENT_TO_DLQ` و `duplicate_skipped` در حین آزمایش.
- حذف Pod، وضعیت ایجاد Pod جایگزین و بازتخصیص Consumer Group.
- کاهش موقت Kafka از سه Broker به دو Broker، مشاهده ISR و بازیابی به سه Broker.
- Snapshot وضعیت Kubernetes، Topicها، Consumer Groupها و PostgreSQL پس از هر آزمایش.

**خروجی‌های واقعی هر اجرا** در پوشه زمان‌دار زیر ذخیره می‌شوند:

```text
evidence\video-demo-YYYYMMDD-HHMMSS\
```

محتویات مهم:

| فایل / پوشه | محتوا |
|---|---|
| `console-transcript.log` | متن کامل خروجی CMD همان اجرا |
| `SUMMARY.txt` / `SUMMARY.md` | نتیجه PASS / FAIL / SKIP |
| `RESULTS.csv` | نتایج ساخت‌یافته برای Excel |
| `RUN-METADATA.txt` | زمان، سیستم میزبان و نسخه Python |
| `commands/` | فرمان‌ها و خروجی کامل هر فرمان |
| `live/` | ACKهای کامل Producer، Port Forward و لاگ‌های زنده Consumer |
| `snapshots/` | Podها، PVCها، Services، Topicها، ISR، Consumer Groups، DB verify و لاگ‌ها در نقاط مختلف |
| `source-snapshot/` | کپی سورس‌های استفاده‌شده؛ مقادیر Secret محلی در نسخه شواهد Redact شده‌اند |
| `MANIFEST-SHA256.txt` | هش SHA-256 فایل‌ها برای کنترل یکپارچگی |

یک فایل ZIP کامل نیز به‌صورت خودکار در ریشه `evidence` ساخته می‌شود:

```text
evidence\assignment4-video-evidence-YYYYMMDD-HHMMSS.zip
```

مسیر آخرین اجرا در `evidence\LATEST-RUN.txt` ثبت می‌شود. اسکریپت محتوای ترمینال را ذخیره می‌کند؛ ضبط تصویر/ویدئوی صفحه ویندوز باید جداگانه با ابزار Screen Recorder انجام شود.

برای شرح فارسی هر بخش و متن پیشنهادی ارائه، فایل زیر را ببینید:

`docs\راهنمای-ضبط-ویدئو-و-شواهد.md`

**توجه:** اجرای کامل، تست‌های تغییردهنده وضعیت را هم اجرا می‌کند: Test 02 یک Pod مربوط به Analytics را حذف می‌کند؛ Test 06 پس از تأیید `YES` Offset گروه Analytics را Reset می‌کند؛ و Bonus پس از تأیید `YES` تعداد Brokerها را موقتاً از 3 به 2 و سپس 3 برمی‌گرداند. Namespace، PVCها و ردیف‌های PostgreSQL توسط Runner حذف نمی‌شوند.

### آزمایش 1 ـ Parallel Consumer Processing

دو Replica برای هر Consumer وجود دارد. برای اینکه هر دو عضو واقعاً پیام دریافت کنند، ابتدا بار تولید کنید و سپس تخصیص Partitionها و لاگ هر دو Pod را بررسی کنید:

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 180 --interval 0.02
kubectl -n banking-a4 get pods -l app=analytics-consumer -o wide
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
kubectl -n banking-a4 logs -l app=analytics-consumer --prefix --tail=150
```

انتظار: Partitionهای Topic بین اعضای یک گروه تقسیم شوند. دو گروه مستقل هر دو همه رویدادهای Topic را دریافت می‌کنند، اما در داخل هر گروه یک Partition در یک لحظه به یک عضو تخصیص داده می‌شود.

### آزمایش 2 ـ Consumer Pod Failure و Rebalancing

ابتدا بار تولید کنید. در ترمینال دوم:

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 300 --interval 0.1
```

هم‌زمان در ترمینال سوم نام Podها را ببینید و یکی از Podهای Analytics را حذف کنید:

```cmd
kubectl -n banking-a4 get pods -l app=analytics-consumer
kubectl -n banking-a4 delete pod POD_NAME
kubectl -n banking-a4 get pods -l app=analytics-consumer -w
```

به‌جای `POD_NAME` نام واقعی یکی از Podها را قرار دهید.

انتظار: Deployment یک Pod جایگزین می‌سازد، Consumer Group دوباره Rebalance می‌شود و عضو باقی‌مانده پردازش Partitionهای لازم را ادامه می‌دهد. شواهد را از لاگ و وضعیت Group بررسی کنید، نه صرفاً وضعیت Pod.

### آزمایش 3 ـ Repeated Event / Replay

اسکریپت زیر دقیقاً یک event_id و payload یکسان را دو بار ارسال می‌کند:

```cmd
python scripts\replay.py --base-url http://127.0.0.1:8000
timeout /t 10
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin verify
kubectl -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
```

انتظار: دو پیام ممکن است در Kafka با Offsetهای متفاوت وجود داشته باشند؛ اما در جدول خروجی Analytics فقط یک ردیف با `event_id=replay-demo-event-0001` ایجاد شود. جدول Fraud نیز همین قاعده را مستقل اجرا می‌کند.

### آزمایش 4 ـ Partition Key و Ordering

```cmd
python scripts\ordering.py --base-url http://127.0.0.1:8000
timeout /t 10
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin order ACC-ORDER-A
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin order ACC-ORDER-B
```

انتظار: تمام پیام‌های هر حساب به‌دلیل یکسان بودن کلید `account_id` به یک Partition بروند. ترتیب Offsetهای هر حساب باید ترتیب انتشار همان حساب را نشان دهد. ترتیب بین دو حساب مستقل از یکدیگر تضمین نمی‌شود.

### آزمایش 5 ـ Invalid Event و DLQ

یک پیام JSON ناقص مستقیماً به Topic اصلی ارسال کنید:

```cmd
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin send-invalid
```

سپس لاگ Consumer و محتوای DLQ را بررسی کنید:

```cmd
kubectl -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-bootstrap:9092 --topic financial-events-dlq --from-beginning --max-messages 5 --timeout-ms 10000
```

انتظار: پیام نامعتبر در جدول‌های خروجی ذخیره نشود، اطلاعات خطا و مبدأ پیام در DLQ ثبت شود و Offset پیام اصلی پس از موفقیت ارسال به DLQ Commit شود.

### آزمایش 6 ـ Offset Restart

**هشدار:** این آزمایش Offset گروه Analytics را به ابتدای Topic برمی‌گرداند. فقط در محیط آزمایش انجام دهید.

ابتدا Consumerهای Analytics را متوقف کنید:

```cmd
kubectl -n banking-a4 scale deployment/analytics-consumer --replicas=0
```

سپس Offset را از ابتدا Reset کنید:

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --group analytics-group --topic financial-events --reset-offsets --to-earliest --execute
```

Consumerها را دوباره راه‌اندازی کنید:

```cmd
kubectl -n banking-a4 scale deployment/analytics-consumer --replicas=2
kubectl -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
kubectl -n banking-a4 logs -l app=analytics-consumer --prefix --tail=150
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin verify
```

انتظار: پیام‌های قدیمی دوباره خوانده شوند، اما `ON CONFLICT DO NOTHING` از ایجاد اثر تکراری در PostgreSQL جلوگیری کند. این رفتار نشان می‌دهد تحویل پیام و اثر تجاری در DB با Deduplication مدیریت شده‌اند؛ این به معنی Exactly-once اتمیک بین Kafka و PostgreSQL نیست.

## 8. بونوس ـ Kafka Broker Replication و Failure

### تنظیمات بونوس

- تعداد Brokerها: 3
- Topic replication factor: 3
- `min.insync.replicas=2`
- Producer `acks=all`
- `unclean.leader.election.enable=false`
- ذخیره پایدار هر Broker در PVC مستقل

ابتدا وضعیت Topic را ثبت کنید:

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
```

### مرحله A ـ تولید پیوسته رویداد

در ترمینال دوم:

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 500 --interval 0.1
```

### مرحله B ـ خارج کردن یک Broker

در حین تولید بار، در ترمینال سوم تعداد Replicaهای StatefulSet را از 3 به 2 کاهش دهید:

```cmd
kubectl -n banking-a4 scale statefulset/kafka --replicas=2
kubectl -n banking-a4 get pods -l app=kafka -o wide
```

در این پیاده‌سازی StatefulSet، Pod با Ordinal برابر 2 حذف می‌شود. Quorum سه‌عضوی KRaft با دو عضو باقی‌مانده اکثریت خود را حفظ می‌کند. اگر دو Replica هم‌زمان از دست بروند، تضمین ادامه کار وجود ندارد.

### مرحله C ـ بررسی وضعیت در زمان خرابی

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
kubectl -n banking-a4 get pods -o wide
```

انتظار: با باقی‌ماندن دو Replica در ISR و تنظیم `min.insync.replicas=2`، انتشار با `acks=all` می‌تواند ادامه یابد. ممکن است هنگام Election یا تغییر Metadata چند درخواست موقتاً Retry شوند؛ اسکریپت Load این خطاهای موقت را دوباره امتحان می‌کند.

### مرحله D ـ بازگرداندن Broker

```cmd
kubectl -n banking-a4 scale statefulset/kafka --replicas=3
kubectl -n banking-a4 rollout status statefulset/kafka --timeout=600s
kubectl -n banking-a4 get pods -l app=kafka -o wide
```

پس از آماده‌شدن Broker سوم، وضعیت Replicaها را دوباره بررسی کنید:

```cmd
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
```

انتظار: Replica بازگشته داده‌های عقب‌مانده را دریافت کند و ISR به سه عضو بازگردد. برای اثبات، `Replicas` و `Isr` را در خروجی Topic بررسی و خروجی قبل، حین و بعد از خرابی را ذخیره کنید.

**نکته تفسیر:** `acks=all` همراه با `min.insync.replicas=2` به معنی انتظار برای تأیید همه Replicaهای موجود در ISR است، نه الزاماً هر سه Replica در تمام لحظات. این تنظیم با خرابی یک Broker می‌تواند نوشتن را حفظ کند، ولی خرابی هم‌زمان دو Broker یا از دست رفتن quorum خارج از این سناریو است.

## 9. بررسی‌های نهایی و جمع‌آوری شواهد

```cmd
kubectl -n banking-a4 get pods -o wide
kubectl -n banking-a4 get services
kubectl -n banking-a4 get pvc
kubectl -n banking-a4 get statefulsets
kubectl -n banking-a4 get deployments
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
kubectl -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group fraud-group
kubectl -n banking-a4 exec deployment/producer -- python -m app.admin verify
```

فهرست مدارک پیشنهادی در `evidence/README.md` قرار دارد.

## 10. گزارش و Demo Video

گزارش فارسی Word و سناریوی پیشنهادی ویدئوی Demo همراه این مخزن در مسیر `docs/` قرار دارند. سقف گزارش طبق صورت تمرین 10 صفحه A4 است. نتایج واقعی آزمایش‌ها، Screenshotها و خروجی دستورات باید پس از اجرای پروژه به آن افزوده شوند.

برای ویدئوی حداکثر 15 دقیقه‌ای:

1. معماری و منابع Kubernetes را معرفی کنید.
2. Topic، سه Partition، Message Key و دو Consumer Group را نشان دهید.
3. تولید رویداد و ذخیره مستقل دو Consumer را نشان دهید.
4. Parallel processing و خرابی Consumer Pod را اجرا کنید.
5. Replay، Deduplication، Ordering و DLQ را نشان دهید.
6. Offset restart را اجرا و اثر Deduplication را توضیح دهید.
7. در پایان بونوس Broker failure و بازیابی ISR را نمایش دهید.

## 11. توقف و پاک‌سازی

برای توقف Minikube:

```cmd
minikube stop
```

برای حذف منابع Namespace (داده PVCها نیز با حذف Claimها ممکن است از دست برود):

```cmd
kubectl delete namespace banking-a4
```

برای حذف کامل کلاستر محلی:

```cmd
minikube delete
```

## 12. نکات طراحی و محدودیت‌ها

1. Kafka فقط لایه توزیع رویداد است؛ این نمونه، دفترکل مرجع بانکی یا سامانه نهایی انتقال وجه نیست.
2. ترتیب فقط برای پیام‌های دارای کلید یکسان و درون همان Partition تضمین می‌شود.
3. درج DB و Commit Offset یک تراکنش اتمیک مشترک نیستند. اگر Consumer پس از Commit دیتابیس و قبل از Commit Offset از کار بیفتد، پیام مجدداً می‌رسد؛ کلید اصلی `event_id` اثر تکراری را حذف می‌کند.
4. Retry در این پروژه درون Consumer و با Backoff انجام می‌شود. پس از اتمام تلاش‌ها، پیام به DLQ می‌رود.
5. DLQ باید بررسی و در صورت اصلاح علت خطا، با ابزار عملیاتی مناسب دوباره منتشر شود؛ بازپخش خودکار DLQ در این نسخه فعال نیست.
6. Minikube معمولاً یک Node دارد؛ بنابراین سه Broker از نظر Pod و PVC مستقل‌اند، اما خرابی فیزیکی Node واحد را شبیه‌سازی نمی‌کنند.
7. تنظیمات امنیتی برای محیط آموزشی ساده شده‌اند و برای Production کافی نیستند.

---

**نسخه نمونه:** 1.0.0  
**Kafka image:** `apache/kafka:3.9.1` (پایه Image سفارشی KRaft)  
**PostgreSQL image:** `postgres:16.6-alpine`  
**Application image:** `bank-event-app:1.0`

## 13. انتشار در GitHub و Container Registry

برای تحویل نهایی، مخزن GitHub و Imageهای برنامه را در GitHub Container Registry (GHCR) منتشر کنید. این مرحله برای اجرای محلی با Imageهای Minikube الزامی نیست، اما جزو Deliverableهای صورت تمرین است.

### 13-۱. ساخت Repository در GitHub

ابتدا در GitHub یک Repository خالی با نام `distributed-financial-events-a4` بسازید. سپس در CMD و داخل پوشه پروژه:

```cmd
git init
git add .
git commit -m "Initial implementation of distributed financial event processing"
git branch -M main
git remote add origin https://github.com/YOUR_GITHUB_USERNAME/distributed-financial-events-a4.git
git push -u origin main
```

`YOUR_GITHUB_USERNAME` را با نام کاربری واقعی خود جایگزین کنید. اگر `origin` از قبل وجود دارد، به‌جای `git remote add` از `git remote set-url origin ...` استفاده کنید.

### ۱۳-۲. انتشار Imageها در GHCR

در GitHub یک Personal Access Token با دسترسی لازم برای انتشار Package بسازید. سپس در CMD:

```cmd
set GH_USER=YOUR_GITHUB_USERNAME
docker login ghcr.io -u %GH_USER%
docker build -t ghcr.io/%GH_USER%/distributed-financial-events-app:1.0 .
docker build -t ghcr.io/%GH_USER%/distributed-financial-events-kafka:3.9.1 .\kafka
docker push ghcr.io/%GH_USER%/distributed-financial-events-app:1.0
docker push ghcr.io/%GH_USER%/distributed-financial-events-kafka:3.9.1
```

هنگام `docker login`، Token را به‌عنوان Password وارد کنید. پس از Push، در GitHub بخش Packages را بررسی کنید و Visibility پکیج‌ها را متناسب با روش ارزیابی تنظیم کنید.

### ۱۳-۳. Image referenceهای دقیق

Imageهای محلی پیش‌فرض Manifestها:

- `bank-event-app:1.0`
- `bank-kafka:3.9.1`

برای استفاده از Registry، مقدار `image` را در فایل‌های زیر به آدرس کامل GHCR تغییر دهید:

- `k8s/applications.yaml`: `ghcr.io/YOUR_GITHUB_USERNAME/distributed-financial-events-app:1.0`
- `k8s/kafka.yaml`: `ghcr.io/YOUR_GITHUB_USERNAME/distributed-financial-events-kafka:3.9.1`
- `k8s/kafka-topics-job.yaml`: همان Image مربوط به Kafka

پس از تغییر Manifestها:

```cmd
kubectl apply -k k8s
kubectl -n banking-a4 rollout status statefulset/kafka --timeout=600s
kubectl -n banking-a4 rollout status deployment/producer --timeout=300s
```

برای Minikube محلی، مسیر ساده‌تر و پیش‌فرض همین README یعنی `minikube image build` است؛ در آن حالت نیازی به Login یا Pull از GHCR نیست.

## نکته نسخه kubectl در ویندوز

در بعضی نصب‌های Docker Desktop، `kubectl.exe` همراه Docker ممکن است از نسخه Kubernetes کلاستر قدیمی‌تر باشد. در خروجی این پروژه، Client نسخه 1.31.4 و کلاستر نسخه 1.37.0 گزارش شده‌اند؛ این اختلاف از محدوده پشتیبانی نسخه‌ای خارج است. برای دستورات دستی README در CMD می‌توانید از این Macro در همان پنجره استفاده کنید:

```cmd
doskey kubectl=minikube kubectl -- $*
```

پس از آن، دستورهای `kubectl ...` در همان پنجره CMD با Client متناسب با Minikube اجرا می‌شوند. اسکریپت `setup-minikube.cmd` نیز مستقیماً از `minikube kubectl --` استفاده می‌کند.



## اجرای مجدد فقط آزمایش اول (بدون تکرار سایر تست‌ها)

اگر لازم است فقط Parallel Consumer Processing را دوباره اجرا کنید:

```cmd
run-test-01.cmd
```

یا:

```cmd
py -3 scripts\automated_tests.py --suite core --test 01
```

در نسخه به‌روزشده، تخصیص Partition و Commit با خروجی معتبر `kafka-consumer-groups --describe` بررسی می‌شوند (هر سه Partition و `LAG=0`). لاگ‌های `PARTITION_ASSIGNMENT` و `OFFSET_COMMITTED` نیز برای شواهد ثبت می‌شوند، اما نبودن آن‌ها در پنجره محدود `--since/--tail` به‌تنهایی باعث FAIL کاذب نمی‌شود. همچنان هر دو Replica در هر گروه باید لاگ `PROCESSED` داشته باشند و تعداد رکوردهای PostgreSQL باید به اندازه بار آزمایش افزایش پیدا کند.

### اصلاح نسخه V3 موتور تست خودکار

در `scripts/automated_tests.py` الگوی Regex استخراج نام Pod از لاگ‌ها اصلاح شده است. این الگو با پیشوند واقعی `kubectl logs --prefix` آزمایش و از نظر Syntax و الگوهای Regex ثابت بررسی شده است. برای به‌روزرسانی، فایل را جایگزین کنید؛ نیازی به Build مجدد Image یا استقرار مجدد Kubernetes نیست.
