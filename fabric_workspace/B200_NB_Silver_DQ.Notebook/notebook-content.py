# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5ad0bad8-d365-47c3-b51a-d26a58afaee8",
# META       "default_lakehouse_name": "A200_LH_Silver",
# META       "default_lakehouse_workspace_id": "cf28debb-4c91-4092-82c5-6ca5e8ed2988",
# META       "known_lakehouses": [
# META         {
# META           "id": "5ad0bad8-d365-47c3-b51a-d26a58afaee8"
# META         },
# META         {
# META           "id": "2ed269a9-332d-4eec-8044-e3967e158aca"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # B200_NB_Silver_DQ: Silver veri kalitesi kapısı
# 
# Silver tablolarını denetler, sonuçları `silver.etl_dq_result` tablosuna yazar. **ERROR** seviyesinde bir kontrol başarısızsa notebook hata verir, pipeline Gold'a geçmez. WARN seviyesindekiler raporlanır, akışı durdurmaz.
# 
# **Önkoşul:** `A200_LH_silver` varsayılan lakehouse; `RECONCILE_WITH_BRONZE=True` ise `A100_LH_bronze` de eklenmiş olmalı.
# 
# **Kontroller:** (A) tablo var mı, satır sayısı, anahtar NULL ve tekrar; (B) Bronze ile mutabakat; (C) referans bütünlüğü (yetim kayıt); (D) alan kontrolleri (takvim sürekliliği, snapshot tarihleri, müşteri tipi / ürün uygunluğu).

# MARKDOWN ********************

# ### 1. Parametreler
# `RECONCILE_WITH_BRONZE = True` Bronze ile satır mutabakatı yapar (ek bir tarama, yaklaşık 1–2 dakika). Hızlı bir deneme için `False` yapabilirsin.

# PARAMETERS CELL ********************

# PARAMETERS
SILVER_SCHEMA = "silver"
BRONZE_PREFIX = "A100_LH_bronze.src"
RUN_ID = ""                       # pipeline: @pipeline().RunId
RECONCILE_WITH_BRONZE = True      # Bronze ile satır mutabakatı (ek tarama, ~1-2 dk)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2. Kurulum, anahtarlar ve alt sınırlar
# Sonuç kayıt fonksiyonunu (`rec`) ve Silver anahtar listesini tanımlar. `MIN_ROWS` tam ölçekli veri için hacim koruma sınırlarıdır; örneklemle çalışıyorsan düşür. Bir tablonun boş ya da çok küçük kalması (örneğin bir filtrenin her şeyi silmesi) bu sınırla yakalanır.

# CELL ********************

import uuid, json
from functools import reduce
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

RUN_ID = RUN_ID or str(uuid.uuid4())
spark.conf.set("spark.sql.shuffle.partitions", "64")
RESULTS = []

def rec(check, table, severity, status, metric=None, detail=""):
    RESULTS.append((RUN_ID, check, table, severity, status, None if metric is None else float(metric),
                    str(detail)[:500], datetime.utcnow()))

def T(name):
    return spark.table("%s.%s" % (SILVER_SCHEMA, name))

def exists(name):
    return spark.catalog.tableExists("%s.%s" % (SILVER_SCHEMA, name))

# Silver anahtarları (B100 CONFIG ile aynı). None = _row_hash
KEYS = {
    "dim_end_reason": ["end_reason_id"], "dim_event_type": ["event_type_id"], "dim_segment": ["segment_id"],
    "dim_segment_threshold": ["sector_group", "segment_id"], "dim_industry": ["nace_code"],
    "dim_macro_monthly": ["month_end"], "dim_date": ["date"], "dim_product": ["sub_product_id"],
    "dim_branch": ["branch_code"], "dim_portfolio": ["portfolio_code"], "dim_staff": ["staff_id"],
    "dim_security": ["upn"], "dim_group": ["group_code"], "dim_segment_exception": ["customer_id", "valid_from"],
    "dim_customer_portfolio": ["customer_id", "portfolio_code", "valid_from"], "dim_customer_legal": ["customer_id"],
    "bridge_ownership": ["owner_id", "owned_id"], "dim_customer": ["customer_id"], "dim_account": ["account_id"],
    "fact_legal_financials": ["customer_id", "fiscal_year"],
    "fact_fin_balances": ["snapshot_date", "customer_id", "sub_product_id"],
    "fact_fin_collateral": ["_row_hash"], "fact_product_events": ["_row_hash"],
}
# Alt sınırlar (hacim koruması). Üretici tam ölçekte bu sayıların üstünde veri verir.
MIN_ROWS = {"dim_customer": 900000, "dim_account": 2500000, "fact_fin_balances": 10000000,
            "dim_branch": 150, "dim_segment": 7, "dim_event_type": 16}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3. Kontrol A: tablo, satır, anahtar
# Her tablo için tek geçişte satır sayısı, anahtar NULL sayısı ve tekrar eden anahtar sayısı hesaplanır. Tablo yoksa, boşsa, NULL ya da tekrar varsa kontrol başarısız olur.

# CELL ********************

# (A) Tablo var mı, satır, anahtar NULL ve tekrar
for name, keys in KEYS.items():
    if not exists(name):
        rec("table_exists", name, "ERROR", "FAIL", detail="Silver tablosu yok")
        continue
    df = T(name)
    miss = [k for k in keys if k not in df.columns]
    if miss:
        rec("key_columns", name, "ERROR", "FAIL", detail="Eksik anahtar sütun: %s" % miss)
        continue
    any_null = reduce(lambda a, b: a | b, [F.col("`%s`" % k).isNull() for k in keys])
    m = df.agg(F.count(F.lit(1)).alias("n"),
               F.countDistinct(*[F.col("`%s`" % k) for k in keys]).alias("d"),
               F.sum(F.when(any_null, 1).otherwise(0)).alias("nulls")).collect()[0]
    n, d, nulls = m["n"], m["d"], (m["nulls"] or 0)
    dup = (n - nulls) - d
    rec("row_count", name, "ERROR", "PASS" if n > 0 else "FAIL", n, "tablo boş" if n == 0 else "")
    if name in MIN_ROWS:
        rec("min_rows", name, "ERROR", "PASS" if n >= MIN_ROWS[name] else "FAIL", n, "alt sınır %d" % MIN_ROWS[name])
    rec("key_nulls", name, "ERROR", "PASS" if nulls == 0 else "FAIL", nulls, "anahtar: %s" % keys)
    rec("key_duplicates", name, "ERROR", "PASS" if dup == 0 else "FAIL", dup, "anahtar: %s" % keys)
print("A tamam:", len(RESULTS), "kayıt")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4. Kontrol B: Bronze ile mutabakat
# Silver satır sayısı, Bronze'daki tekil ve NULL olmayan anahtar sayısına eşit olmalıdır. Fark varsa veri yüklenirken kaybolmuş ya da fazladan satır oluşmuştur.

# CELL ********************

# (B) Bronze ile mutabakat: Silver satırı = Bronze'daki tekil, NULL olmayan anahtar sayısı
if RECONCILE_WITH_BRONZE:
    for name, keys in KEYS.items():
        if not exists(name):
            continue
        try:
            b = spark.table("%s.%s" % (BRONZE_PREFIX, name.upper()))
            b = b.toDF(*[c.strip().lower() for c in b.columns])
            if keys == ["_row_hash"]:
                bn = b.drop("updated_at").distinct().count()
            else:
                nn = reduce(lambda a, c: a & c, [F.col("`%s`" % k).isNotNull() for k in keys])
                bn = b.filter(nn).select(*[F.col("`%s`" % k) for k in keys]).distinct().count()
            sn = T(name).count()
            rec("bronze_reconcile", name, "ERROR", "PASS" if sn == bn else "FAIL", sn - bn,
                "silver=%d bronze_tekil=%d" % (sn, bn))
        except Exception as e:
            rec("bronze_reconcile", name, "WARN", "SKIPPED", detail=str(e)[:300])
print("B tamam")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5. Kontrol C: referans bütünlüğü (yetim kayıt)
# Çocuk tablodaki her anahtar ana tabloda var mı? Örneğin bakiye tablosundaki her `customer_id`, `dim_customer` içinde olmalı. Eşleşmeyen değerler sayılır. Liste `RI` içindedir, satır ekleyerek genişletebilirsin. WARN seviyesindekiler akışı durdurmaz.

# CELL ********************

# (C) Referans bütünlüğü: çocuk tablodaki değerler ana tabloda var mı?
# (çocuk_tablo, çocuk_sütun, ana_tablo, ana_sütun, seviye)
RI = [
    ("fact_fin_balances", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("fact_fin_balances", "sub_product_id", "dim_product", "sub_product_id", "ERROR"),
    ("fact_fin_balances", "snapshot_date", "dim_date", "date", "ERROR"),
    ("fact_product_events", "account_id", "dim_account", "account_id", "ERROR"),
    ("fact_product_events", "event_type_id", "dim_event_type", "event_type_id", "ERROR"),
    ("fact_product_events", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("fact_fin_collateral", "account_id", "dim_account", "account_id", "ERROR"),
    ("fact_legal_financials", "customer_id", "dim_customer_legal", "customer_id", "ERROR"),
    ("dim_account", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("dim_account", "sub_product_id", "dim_product", "sub_product_id", "ERROR"),
    ("dim_account", "end_reason", "dim_end_reason", "end_reason", "ERROR"),
    ("dim_customer_portfolio", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("dim_customer_portfolio", "portfolio_code", "dim_portfolio", "portfolio_code", "ERROR"),
    ("dim_customer_legal", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("bridge_ownership", "owner_id", "dim_customer", "customer_id", "ERROR"),
    ("bridge_ownership", "owned_id", "dim_customer", "customer_id", "ERROR"),
    ("dim_segment_exception", "customer_id", "dim_customer", "customer_id", "ERROR"),
    ("dim_portfolio", "branch_code", "dim_branch", "branch_code", "ERROR"),
    ("dim_staff", "branch_code", "dim_branch", "branch_code", "WARN"),
    ("dim_security", "staff_id", "dim_staff", "staff_id", "WARN"),
]
for child, ccol, parent, pcol, sev in RI:
    label = "%s.%s -> %s.%s" % (child, ccol, parent, pcol)
    try:
        if not (exists(child) and exists(parent)):
            rec("ref_integrity", child, "WARN", "SKIPPED", detail="%s (tablo yok)" % label)
            continue
        c, p = T(child), T(parent)
        if ccol not in c.columns or pcol not in p.columns:
            rec("ref_integrity", child, "WARN", "SKIPPED", detail="%s (sütun yok)" % label)
            continue
        orphans = (c.select(F.col("`%s`" % ccol).alias("k")).where(F.col("k").isNotNull()).distinct()
                    .join(p.select(F.col("`%s`" % pcol).alias("k")).distinct(), "k", "left_anti").count())
        rec("ref_integrity", child, sev, "PASS" if orphans == 0 else "FAIL", orphans, label)
    except Exception as e:
        rec("ref_integrity", child, sev, "FAIL", detail="%s hata: %s" % (label, str(e)[:250]))
print("C tamam")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6. Kontrol D: alan kontrolleri
# - Takvim (`dim_date`) boşluksuz günlük mü?
# - Bakiye tablosundaki snapshot tarihleri takvimde `is_snapshot` olarak işaretli mi? Henüz yüklenmemiş snapshot'lar (30.11, 31.12) WARN olarak listelenir.
# - `customer_type` yalnızca `natural` / `legal` mı?
# - Ürün uygunluğu: bireysel müşteri yalnızca tüzel ürününe, tüzel müşteri yalnızca bireysel ürününe sahip olmamalı.

# CELL ********************

# (D) Alan kontrolleri
try:
    d = T("dim_date")
    r = d.agg(F.min("date").alias("a"), F.max("date").alias("b"), F.countDistinct("date").alias("n")).collect()[0]
    expected = (r["b"] - r["a"]).days + 1
    rec("date_continuity", "dim_date", "ERROR", "PASS" if expected == r["n"] else "FAIL", expected - r["n"],
        "%s .. %s, gün=%d" % (r["a"], r["b"], r["n"]))
except Exception as e:
    rec("date_continuity", "dim_date", "ERROR", "FAIL", detail=str(e)[:250])

try:
    snaps = {x[0] for x in T("fact_fin_balances").select("snapshot_date").distinct().collect()}
    flagged = {x[0] for x in T("dim_date").filter(F.col("is_snapshot") == True).select("date").collect()}
    not_flagged = sorted(str(s) for s in snaps - flagged)
    not_loaded = sorted(str(s) for s in flagged - snaps)
    rec("snapshot_in_calendar", "fact_fin_balances", "ERROR", "PASS" if not not_flagged else "FAIL", len(not_flagged),
        "takvimde is_snapshot değil: %s" % not_flagged)
    rec("snapshot_not_yet_loaded", "fact_fin_balances", "WARN", "PASS" if not not_loaded else "FAIL", len(not_loaded),
        "yüklenmemiş snapshot: %s | yüklü: %d" % (not_loaded, len(snaps)))
except Exception as e:
    rec("snapshot_in_calendar", "fact_fin_balances", "WARN", "SKIPPED", detail=str(e)[:250])

try:
    ct = {x[0] for x in T("dim_customer").select("customer_type").distinct().collect()}
    bad = sorted(str(x) for x in ct - {"natural", "legal"})
    rec("customer_type_domain", "dim_customer", "ERROR", "PASS" if not bad else "FAIL", len(bad), "beklenmeyen değerler: %s" % bad)
except Exception as e:
    rec("customer_type_domain", "dim_customer", "WARN", "SKIPPED", detail=str(e)[:250])

try:
    # Ürün uygunluğu: bireysel müşteri yalnız 'legal' ürüne, tüzel müşteri yalnız 'natural' ürüne sahip olmamalı
    pairs = T("fact_fin_balances").select("customer_id", "sub_product_id").distinct()
    cust = T("dim_customer").select("customer_id", "customer_type")
    prod = T("dim_product").select("sub_product_id", "allowed_customer_type")
    viol = (pairs.join(cust, "customer_id").join(prod, "sub_product_id")
                 .filter((F.col("allowed_customer_type") != "both") & (F.col("allowed_customer_type") != F.col("customer_type"))).count())
    rec("product_eligibility", "fact_fin_balances", "ERROR", "PASS" if viol == 0 else "FAIL", viol, "uygunsuz müşteri-ürün çifti")
except Exception as e:
    rec("product_eligibility", "fact_fin_balances", "WARN", "SKIPPED", detail=str(e)[:250])
print("D tamam")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 7. Sonuçları yaz ve kapıyı uygula
# Tüm sonuçları `silver.etl_dq_result` tablosuna ekler, PASS olmayanları listeler. **ERROR** seviyesinde başarısız kontrol varsa notebook hata verir (pipeline Gold'a geçmez). Yalnızca WARN varsa kapı açıktır.

# CELL ********************

# Sonuçları yaz ve kapıyı uygula
schema = StructType([
    StructField("run_id", StringType()), StructField("check_name", StringType()), StructField("table_name", StringType()),
    StructField("severity", StringType()), StructField("status", StringType()), StructField("metric", DoubleType()),
    StructField("detail", StringType()), StructField("checked_at", TimestampType())])
res = spark.createDataFrame(RESULTS, schema)
res.write.format("delta").mode("append").saveAsTable("%s.etl_dq_result" % SILVER_SCHEMA)

summary = {r[0]: r[1] for r in res.groupBy("status").count().collect()}
print(json.dumps({"run_id": RUN_ID, "summary": summary}))
display(res.filter("status != 'PASS'").orderBy("severity", "table_name"))

errors = [r for r in RESULTS if r[4] == "FAIL" and r[3] == "ERROR"]
if errors:
    lines = ["%s | %s | %s" % (e[2], e[1], e[6][:100]) for e in errors[:15]]
    raise ValueError("DQ KAPISI KAPALI: %d ERROR seviyesinde kontrol başarısız.\n" % len(errors) + "\n".join(lines))
print("DQ kapısı açık: ERROR seviyesinde başarısız kontrol yok.")
print("\n🦅🦅🦅  Veri kalitesi testi geçti, kartallar yüksek uçar!  🦅🦅🦅")
print("    Siyah-beyaz bir disiplin: kuralına uyan veri Gold'a geçer. Hep ileri Beşiktaş!")
try:
    notebookutils.notebook.exit(json.dumps({"run_id": RUN_ID, "summary": summary}))
except NameError:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
