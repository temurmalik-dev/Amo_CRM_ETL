# Amo CRM ETL

amoCRM'dan **kompaniyalar (companies)**, **kontaktlar (contacts)** va **bitimlar (leads)** ma'lumotlarini API orqali olib, tozalab, **PostgreSQL** bazasiga yuklaydigan ETL loyihasi. Jarayon **Apache Airflow 3.4.1** (Docker Compose) yordamida har kuni avtomatik ishga tushadi.

---

## Mundarija

1. [Loyiha nima qiladi](#1-loyiha-nima-qiladi)
2. [Qanday ishlaydi](#2-qanday-ishlaydi)
3. [Loyiha tuzilmasi](#3-loyiha-tuzilmasi)
4. [Talablar](#4-talablar)
5. [O'rnatish va ishga tushirish](#5-ornatish-va-ishga-tushirish)
6. [Sozlash fayllari: qayerga nima yoziladi](#6-sozlash-fayllari-qayerga-nima-yoziladi)
7. [Airflow'dan foydalanish](#7-airflowdan-foydalanish)
8. [Natijani tekshirish](#8-natijani-tekshirish)
9. [Ishga tushish vaqtini o'zgartirish](#9-ishga-tushish-vaqtini-ozgartirish)
10. [Skriptlarni Airflow'siz ishga tushirish](#10-skriptlarni-airflowsiz-ishga-tushirish)
11. [Xatolar va yechimlari](#11-xatolar-va-yechimlari)
12. [Foydali buyruqlar](#12-foydali-buyruqlar)
13. [Xavfsizlik](#13-xavfsizlik)

---

## 1. Loyiha nima qiladi

Loyiha klassik **ETL** jarayonini bajaradi:

| Bosqich | Nima qilinadi |
|---|---|
| **Extract** (olish) | amoCRM API v4 dan sahifa-sahifa (har sahifada 250 ta yozuv) ma'lumot olinadi. Ulanish uzilsa, har sahifa uchun 5 martagacha qayta uriniladi |
| **Transform** (o'zgartirish) | Ma'lumot `pandas` DataFrame'ga o'tkaziladi. Keraksiz ustunlar olib tashlanadi. Sanalar (`created_at`, `updated_at`) unix vaqtdan **Toshkent vaqtiga** (`Asia/Tashkent`) o'tkaziladi. Ichma-ich ma'lumotlar (teglar, bog'langan kompaniyalar, qo'shimcha maydonlar) alohida jadvallarga ajratiladi |
| **Load** (yuklash) | Natija PostgreSQL jadvallariga yoziladi |

### Bazada hosil bo'ladigan jadvallar

| Skript | Jadvallar | Mazmuni |
|---|---|---|
| `companies.py` | `companies` | Kompaniyalar |
| | `company_tags` | Kompaniya teglari |
| | `company_fields` | Kompaniyaning qo'shimcha (custom) maydonlari |
| `contacts.py` | `contacts` | Kontaktlar |
| | `contact_tags` | Kontakt teglari |
| | `contact_companies` | Kontakt va kompaniya bog'lanishi (`contact_id`, `company_id`) |
| | `contact_fields` | Kontaktning qo'shimcha maydonlari |
| `leads.py` | `leads` | Bitimlar |
| | `lead_tags` | Bitim teglari |
| | `lead_companies` | Bitim va kompaniya bog'lanishi (`lead_id`, `company_id`) |

Jami **10 ta jadval**.

### Jadvallar qanday yoziladi

- Jadvallarni **oldindan yaratish shart emas**: skript ularni o'zi yaratadi (`pandas.to_sql`).
- Yozish rejimi **`replace`**: har ishga tushganda jadval o'chirilib, amoCRM'dagi hozirgi ma'lumot bilan qaytadan yoziladi. Shuning uchun **dublikat bo'lmaydi**, baza har doim amoCRM'ning hozirgi holatini aks ettiradi.
- Ustun nomlaridagi nuqta `_` ga almashtiriladi (masalan `_embedded.tags` → `embedded_tags`).
- Muhim: `replace` jadvalni qayta yaratgani uchun, jadvallarga qo'lda qo'shilgan indeks, kalit yoki izohlar har ishga tushishda yo'qoladi.

---

## 2. Qanday ishlaydi

```
 amoCRM API (v4)
      |
      v
 companies.py   contacts.py   leads.py      (Python + pandas, parallel)
      |              |             |
      +--------------+-------------+
                     |
                     v
          PostgreSQL (kompyuterdagi lokal baza)
                     ^
                     |
     Airflow DAG "amo_etl" (Docker konteynerida)
     har kuni belgilangan vaqtda 3 ta task'ni ishga tushiradi
```

- DAG `dags/etl.py` faylida. U 3 ta task'dan iborat: `load_companies`, `load_contacts`, `load_leads`.
- Uchala task **parallel** (bir vaqtda) ishlaydi.
- Har bir task loyiha papkasiga kirib, tegishli Python skriptini ishga tushiradi (`BashOperator`).
- Task xato bersa, 5 daqiqa kutib, **2 marta** qayta uriniladi.
- Loyiha papkasi Airflow konteyneriga `/opt/airflow/project` yo'li bilan ulangan (`docker-compose.yaml` dagi volume).
- Konteyner ichidan kompyuterdagi Postgres'ga `host.docker.internal` manzili orqali ulaniladi.
- Vaqt zonasi: **Asia/Tashkent**.

---

## 3. Loyiha tuzilmasi

```
Amo_CRM_ETL/
├── dags/
│   └── etl.py                # Airflow DAG (amo_etl)
├── companies.py              # Kompaniyalar ETL skripti
├── contacts.py               # Kontaktlar ETL skripti
├── leads.py                  # Bitimlar ETL skripti
├── config.py                 # Umumiy sozlamalar va funksiyalar
├── docker-compose.yaml       # Airflow xizmatlari
├── auth_example.json         # auth.json namunasi
├── .env.example              # .env namunasi
├── .gitignore
└── README.md
```

### `config.py` ichida nima bor

| Nomi | Vazifasi |
|---|---|
| `BASE_URL` | `https://<subdomain>.amocrm.ru` manzili (`auth.json` dagi `subdomain` dan olinadi) |
| `get_header()` | `Authorization: Bearer <token>` sarlavhasini beradi |
| `get_data(url, key)` | API'dan barcha sahifalarni oladi (limit=250), uzilsa qayta urinadi, DataFrame qaytaradi |
| `to_dt(s)` | Unix vaqtni Toshkent vaqtidagi datetime'ga o'tkazadi |
| `db_url`, `engine` | PostgreSQL'ga ulanish (host: `host.docker.internal`) |
| `load_data(df, table_name)` | DataFrame'ni jadvalga `replace` rejimida yozadi |

### GitHub'da bo'lmaydigan, lekin siz yaratadigan fayl va papkalar

| Nomi | Nima uchun |
|---|---|
| `auth.json` | Haqiqiy parol va token (maxfiy, `.gitignore` da) |
| `.env` | Airflow sozlamalari (`.gitignore` da) |
| `logs/`, `config/`, `plugins/` | Airflow ishlashi uchun bo'sh papkalar |

---

## 4. Talablar

1. **Docker Desktop** (Windows'da WSL2 bilan), ishga tushirilgan bo'lishi kerak.
2. **PostgreSQL** (shu kompyuterda o'rnatilgan va ishlab turgan, port 5432).
3. **Git**.
4. **amoCRM** akkaunti va **uzoq muddatli token** (long-lived token).
5. Kamida **6-8 GB bo'sh RAM** (Airflow uchun).
6. Internet. `docker.io` va `airflow.apache.org` ochilishi kerak (ba'zi tarmoqlarda VPN kerak bo'ladi).

Barcha buyruqlar **Windows PowerShell** uchun yozilgan.

---

## 5. O'rnatish va ishga tushirish

### 1-qadam. Loyihani yuklab oling

```powershell
git clone https://github.com/temurmalik-dev/Amo_CRM_ETL.git
cd Amo_CRM_ETL
```

### 2-qadam. Bo'sh papkalarni yarating

```powershell
mkdir logs, config, plugins
```

(`dags` papkasi repo bilan birga keladi.)

### 3-qadam. `.env` faylini yarating

```powershell
copy .env.example .env
```

`.env` ichida quyidagi ikki qator bo'lishi kerak:

```
AIRFLOW_UID=50000
_PIP_ADDITIONAL_REQUIREMENTS=pandas requests sqlalchemy psycopg2-binary
```

> `_PIP_ADDITIONAL_REQUIREMENTS` Airflow ishga tushganda kerakli Python kutubxonalarini o'rnatadi. Shuning uchun birinchi ishga tushish 1-2 daqiqa uzoqroq ketishi mumkin.

### 4-qadam. PostgreSQL'da bo'sh baza yarating

`pgAdmin` (Query Tool) yoki `psql` orqali:

```sql
CREATE DATABASE amo_etl;
```

Faqat **bo'sh baza** kerak. Jadvallarni skript o'zi yaratadi.

### 5-qadam. `auth.json` faylini yarating

```powershell
copy auth_example.json auth.json
```

`auth.json` ni ochib, haqiqiy qiymatlar bilan to'ldiring. Har bir kalit izohi [6.1-bo'limda](#61-authjson).

### 6-qadam. Airflow'ni tayyorlang (faqat birinchi marta)

```powershell
docker compose up airflow-init
```

Birinchi marta Docker image'larni yuklaydi, bir necha daqiqa ketadi. Oxirida `airflow-init ... exited with code 0` chiqsa, hammasi joyida.

### 7-qadam. Airflow'ni ishga tushiring

```powershell
docker compose up -d
```

1-2 daqiqadan keyin holatni tekshiring, hamma konteyner `Healthy` yoki `Started` bo'lishi kerak:

```powershell
docker compose ps
```

### 8-qadam. Konteyner Postgres'ni ko'rishini tekshiring

```powershell
docker compose exec airflow-worker python -c "import socket; s=socket.create_connection(('host.docker.internal',5432),5); print('OK')"
```

Oxirida **`OK`** chiqishi kerak (`FERNET_KEY` haqidagi ogohlantirishlarga e'tibor bermang). Chiqmasa, [11-bo'limga](#11-xatolar-va-yechimlari) qarang.

### 9-qadam. Brauzerda oching

`http://localhost:8080`

- Login: `airflow`
- Parol: `airflow`

---

## 6. Sozlash fayllari: qayerga nima yoziladi

### 6.1. `auth.json`

Loyiha papkasining **ildizida** turadi (`config.py` bilan bir joyda). Namuna:

```json
{
  "subdomain": "kompaniyangiz",
  "amo_token": "UZOQ_MUDDATLI_TOKEN",
  "db_user": "postgres",
  "db_password": "POSTGRES_PAROLI",
  "db_port": 5432,
  "db_name": "amo_etl"
}
```

| Kalit | Nima yoziladi |
|---|---|
| `subdomain` | amoCRM manzilining boshi. Masalan, akkaunt manzili `mycompany.amocrm.ru` bo'lsa, `mycompany` yoziladi |
| `amo_token` | amoCRM **uzoq muddatli token** (long-lived) |
| `db_user` | PostgreSQL foydalanuvchi nomi |
| `db_password` | PostgreSQL paroli |
| `db_port` | PostgreSQL porti (odatda `5432`) |
| `db_name` | 5-bo'lim 4-qadamda yaratilgan baza nomi |

**amoCRM tokenini qayerdan olish:** amoCRM → **Sozlamalar → Integratsiyalar** → yangi (maxfiy) integratsiya yaratish → **Kalitlar va kirish** bo'limida **uzoq muddatli token** yaratish. Integratsiyaga kompaniyalar, kontaktlar va bitimlarni o'qish huquqi berilgan bo'lishi kerak.

> Bazaning **host** manzili `auth.json` da emas, `config.py` da qattiq yozilgan: `host.docker.internal`.
> Faylda JSON sintaksisiga rioya qiling: oxirgi qatordan keyin vergul bo'lmasin, qiymatlar qo'shtirnoq ichida bo'lsin (`db_port` bundan mustasno).
> Agar amoCRM akkaunti `amocrm.ru` emas, boshqa domenda (masalan `kommo.com`) bo'lsa, `config.py` dagi `BASE_URL` qatorini o'zgartiring.

### 6.2. `.env`

| O'zgaruvchi | Ma'nosi |
|---|---|
| `AIRFLOW_UID` | Konteynerdagi foydalanuvchi ID'si. Windows'da `50000` qoldiring |
| `_PIP_ADDITIONAL_REQUIREMENTS` | Konteynerga qo'shimcha o'rnatiladigan Python kutubxonalari |

### 6.3. `dags/etl.py`

Asosiy sozlamalar:

```python
PROJECT_DIR = "/opt/airflow/project"                       # konteyner ichidagi yo'l
start_date = pendulum.datetime(2025, 1, 1, tz="Asia/Tashkent")
schedule = "0 8 * * *"                                     # har kuni 08:00 (Toshkent)
catchup = False                                            # o'tkazib yuborilgan run'lar qaytarilmaydi
max_active_runs = 1                                        # bir vaqtda faqat bitta run
retries = 2, retry_delay = 5 daqiqa
```

> `PROJECT_DIR` ga Windows yo'lini (`D:\...`) **yozmang**. U konteyner ichidagi yo'l va `docker-compose.yaml` dagi volume orqali sizning loyiha papkangizga bog'langan.

### 6.4. `docker-compose.yaml`

Airflow 3.4.1 uchun rasmiy fayl asosida. Loyihaga xos o'zgarishlar:

- `AIRFLOW__CORE__LOAD_EXAMPLES: 'false'`: Airflow'ning namunaviy DAG'lari yuklanmaydi.
- `x-airflow-common` → `volumes:` ichida loyiha papkasini konteynerga ulaydigan qator:
  ```yaml
  - ./:/opt/airflow/project
  ```

### 6.5. `config.py`

Bazaga ulanish manzili `host="host.docker.internal"`: Airflow konteyneridan kompyuterdagi Postgres'ga shu orqali ulaniladi. O'zgartirmang (faqat [10-bo'lim](#10-skriptlarni-airflowsiz-ishga-tushirish) holatidan tashqari).

---

## 7. Airflow'dan foydalanish

1. `http://localhost:8080` ga kiring.
2. **Dag-lar** ro'yxatida **`amo_etl`** ni toping.
3. Chapdagi **toggle**'ni bosib DAG'ni **yoqing**. Yoqilmasa, jadval bo'yicha ishlamaydi.
4. Hoziroq sinash uchun **▷ (Trigger)** tugmasini **bir marta** bosing. Qayta-qayta bosmang.
5. `amo_etl` nomini bosib, **Graph** yoki **Runs** bo'limida kuzating:

| Rang | Ma'nosi |
|---|---|
| Yashil | Muvaffaqiyatli |
| Qizil | Xato |
| Ko'k | Ishlayapti |
| Sariq | Qayta urinish kutilmoqda |

6. Xato bo'lsa: task'ni bosing → **Логи (Logs)** → eng pastdagi qatorlarni o'qing.

Muvaffaqiyatli `load_companies` logida shunga o'xshash qatorlar chiqadi:

```
companies: 1000 qator yuklandi
company_tags: 2378 qator yuklandi
company_fields: 4000 qator yuklandi
Command exited with return code 0
```

(Qatorlar soni amoCRM'dagi ma'lumotga qarab o'zgaradi. "ulanish uzildi, qayta urinish" xabari chiqsa va keyin davom etsa, bu normal.)

---

## 8. Natijani tekshirish

PostgreSQL'da (`pgAdmin` yoki `psql`, `amo_etl` bazasida):

```sql
SELECT 'companies' AS jadval, COUNT(*) FROM companies
UNION ALL SELECT 'company_tags', COUNT(*) FROM company_tags
UNION ALL SELECT 'company_fields', COUNT(*) FROM company_fields
UNION ALL SELECT 'contacts', COUNT(*) FROM contacts
UNION ALL SELECT 'contact_tags', COUNT(*) FROM contact_tags
UNION ALL SELECT 'contact_companies', COUNT(*) FROM contact_companies
UNION ALL SELECT 'contact_fields', COUNT(*) FROM contact_fields
UNION ALL SELECT 'leads', COUNT(*) FROM leads
UNION ALL SELECT 'lead_tags', COUNT(*) FROM lead_tags
UNION ALL SELECT 'lead_companies', COUNT(*) FROM lead_companies;

SELECT * FROM companies LIMIT 10;
```

Jadvallar paydo bo'lib, qatorlar soni noldan katta bo'lsa, ETL ishlagan.

---

## 9. Ishga tushish vaqtini o'zgartirish

`dags/etl.py` dagi `schedule` **cron** formatida: `daqiqa soat kun oy hafta_kuni`.

| Qiymat | Ma'nosi |
|---|---|
| `0 8 * * *` | Har kuni 08:00 (standart) |
| `30 6 * * *` | Har kuni 06:30 |
| `0 */6 * * *` | Har 6 soatda |
| `0 8 * * 1-5` | Dushanba-Juma 08:00 |

Vaqt **Toshkent vaqti** bo'yicha. Faylni saqlang, 30-60 soniyadan keyin Airflow o'zi yangilaydi, qayta ishga tushirish shart emas. Airflow'dagi **Следующий запуск** ustunida keyingi ishga tushish vaqti ko'rinadi.

> DAG **faqat Docker Desktop va konteynerlar ishlab turganda** ishlaydi. Kompyuter o'chiq bo'lsa, o'sha vaqtdagi run o'tkazib yuboriladi (`catchup=False`).

Uchala skriptni ketma-ket ishga tushirish kerak bo'lsa (masalan, amoCRM `429 Too Many Requests` bersa), `dags/etl.py` oxiriga qo'shing:

```python
companies >> contacts >> leads
```

---

## 10. Skriptlarni Airflow'siz ishga tushirish

Tez sinash uchun skriptlarni to'g'ridan-to'g'ri ishga tushirish mumkin:

1. Python 3.10+ o'rnating va kutubxonalarni o'rnating:
   ```powershell
   pip install pandas requests sqlalchemy psycopg2-binary
   ```
2. `config.py` da `host="host.docker.internal"` ni `host="localhost"` ga almashtiring.
3. Loyiha papkasida ishga tushiring:
   ```powershell
   python companies.py
   python contacts.py
   python leads.py
   ```

> Airflow bilan ishlatishdan oldin `host` ni yana `host.docker.internal` ga qaytaring.

---

## 11. Xatolar va yechimlari

| Xato | Sabab | Yechim |
|---|---|---|
| `failed to fetch anonymous token ... auth.docker.io` | Docker Hub'ga ulanish bloklangan | VPN yoqing yoki Docker Desktop → Settings → Docker Engine'ga `{"dns": ["8.8.8.8","1.1.1.1"]}` qo'shib, Apply & restart qiling |
| `airflow-apiserver is unhealthy` | Konfiguratsiya xatosi yoki RAM yetishmasligi | `docker compose logs airflow-apiserver --tail 60` ni o'qing. RAM kam bo'lsa, `C:\Users\<ism>\.wslconfig` ga `[wsl2]` va `memory=6GB` yozing, `wsl --shutdown` qiling, Docker'ni qayta yoqing |
| DAG Import Error: `NameError: PROJECT_DIR is not defined` | `etl.py` da o'zgaruvchi yo'q | `PROJECT_DIR = "/opt/airflow/project"` qatorini qo'shing |
| `cd: /opt/airflow/project: No such file or directory` | Loyiha papkasi konteynerga ulanmagan | `docker-compose.yaml` da `- ./:/opt/airflow/project` borligini tekshiring, so'ng `docker compose down` va `docker compose up -d` |
| `ModuleNotFoundError: No module named '...'` | Kutubxona o'rnatilmagan | `.env` dagi `_PIP_ADDITIONAL_REQUIREMENTS` ni tekshiring, so'ng `docker compose down` va `docker compose up -d` |
| `FileNotFoundError: auth.json` | `auth.json` yaratilmagan | 5-bo'lim 5-qadam. Fayl `config.py` bilan bir papkada bo'lsin |
| `KeyError: 'subdomain'` (yoki boshqa kalit) | `auth.json` to'liq emas | `auth_example.json` dagi barcha kalitlar `auth.json` da bo'lsin |
| `connection to server at "localhost" ... Connection refused` | Konteynerda `localhost` konteynerning o'zi | `config.py` da `host="host.docker.internal"` bo'lsin |
| `host.docker.internal` ga ham ulanmayapti | Postgres tashqi ulanishni qabul qilmayapti | 1) `postgresql.conf` da `listen_addresses = '*'` 2) `pg_hba.conf` ga `host all all 172.16.0.0/12 scram-sha-256` qo'shing 3) `services.msc` da Postgres'ni Restart qiling 4) Firewall'da 5432 portga ruxsat bering |
| `password authentication failed` | `auth.json` da baza foydalanuvchisi yoki paroli noto'g'ri | `db_user`, `db_password` ni tekshiring |
| `database "..." does not exist` | Baza yaratilmagan | 5-bo'lim 4-qadam. `db_name` baza nomiga mos bo'lsin |
| amoCRM `401` / `403` | Token noto'g'ri, o'chirilgan yoki huquq yetarli emas | Yangi uzoq muddatli token yarating, `auth.json` ga yozing |
| amoCRM `429 Too Many Requests` | So'rovlar chegarasi oshgan | 9-bo'limdagi ketma-ket ishga tushirish usulini qo'llang |
| `RuntimeError: ...-sahifani 5 marta urinib ham olib bo'lmadi` | amoCRM yoki internet uzilgan | Task o'zi qayta uriniladi. Doimiy bo'lsa, internet va amoCRM holatini tekshiring |
| Bir nechta run bir vaqtda ishlayapti | Trigger ko'p marta bosilgan | `etl.py` da `max_active_runs=1` borligini tekshiring, eski run'larni Runs bo'limidan o'chiring |
| `FERNET_KEY variable is not set` | Zararsiz ogohlantirish | E'tibor bermang |

---

## 12. Foydali buyruqlar

```powershell
# Konteynerlar holati
docker compose ps

# To'xtatish
docker compose down

# Qayta ishga tushirish
docker compose up -d

# Loglar
docker compose logs airflow-worker --tail 50
docker compose logs airflow-apiserver --tail 50

# Loyiha fayllari konteynerda ko'rinayotganini tekshirish
docker compose exec airflow-scheduler ls /opt/airflow/project

# DAG fayllarini majburan qayta o'qitish
docker compose restart airflow-dag-processor

# Airflow'ni noldan boshlash (Airflow'ning o'z bazasi tozalanadi, ETL bazangizga tegmaydi)
docker compose down -v
```

---

## 13. Xavfsizlik

- `auth.json` va `.env` fayllarini **hech qachon** GitHub'ga yuklamang. Ular `.gitignore` da turibdi. Tekshirish: `git ls-files` ro'yxatida bu fayllar bo'lmasligi kerak.
- Token yoki parol tasodifan GitHub'ga tushib qolsa, uni darhol almashtiring (faylni o'chirish yetarli emas, tarixda qoladi).
- Airflow'ning `airflow` / `airflow` paroli faqat lokal sinov uchun. Serverga qo'yilsa, o'zgartiring.
- amoCRM tokeniga faqat o'qish huquqini bering.

---

## Muallif

Temurmalik: [github.com/temurmalik-dev](https://github.com/temurmalik-dev)
