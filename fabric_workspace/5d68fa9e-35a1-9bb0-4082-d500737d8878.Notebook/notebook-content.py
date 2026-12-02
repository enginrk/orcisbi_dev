# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "caf5b91a-6bd7-4e51-a646-b33473aa0ace",
# META       "default_lakehouse_name": "A300_LH_Gold",
# META       "default_lakehouse_workspace_id": "cf28debb-4c91-4092-82c5-6ca5e8ed2988",
# META       "known_lakehouses": [
# META         {
# META           "id": "caf5b91a-6bd7-4e51-a646-b33473aa0ace"
# META         },
# META         {
# META           "id": "5ad0bad8-d365-47c3-b51a-d26a58afaee8"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # C100_NB_Gold_Core: Silver to Gold (yıldız şema)
# **Amaç:** Silver tablolarından semantic model'in okuyacağı Gold tablolarını üretir: boyutlar, olgular ve `dim_snapshot`.
# 
# **Girdi:** `A200_LH_silver.silver.*` (Silver ekli olmalı) | **Çıktı:** `A300_LH_Gold` (varsayılan lakehouse) şema `gold`
# 
# **Kurulum:** Sol panelde `A200_LH_Silver` ekli, `A300_LH_Gold` varsayılan (iğne simgesi) olmalı.
# 
# **Yöntem:** Gold her çalışmada Silver'dan baştan üretilir (tam yeniden yazma, tekrar çalıştırılabilir). Teknik sütunlar (`updated_at`, `_row_hash`, `_silver_loaded_at`, `_run_id`) Gold'a taşınmaz. Çalışma sonunda her tablo Silver ile satır sayısı olarak karşılaştırılır; fark varsa notebook hata verir.
# 
# **Önemli tasarım notu:** Snapshot'lar aylık değil. `gold.dim_snapshot` her snapshot için bir önceki snapshot tarihini (`prev_snapshot_date`) taşır. Rapordaki "önceki döneme göre değişim" bu tablo üzerinden hesaplanır (DATEADD ile bir ay geri gitmek çalışmaz).

# MARKDOWN ********************

# ### 1. Parametreler
# Pipeline bu değerleri ezebilir (`RUN_ID` için `@pipeline().RunId`). İlk denemede `DRY_RUN = True` yapabilirsin: hiçbir şey yazılmaz, yalnızca satır sayıları görünür.

# PARAMETERS CELL ********************

# PARAMETERS: pipeline bu değerleri ezebilir
SILVER_PREFIX = "A200_LH_silver.silver"   # silver lakehouse.schema
GOLD_SCHEMA = "gold"                      # varsayılan lakehouse (A300_LH_Gold) içindeki şema
RUN_ID = ""                               # pipeline: @pipeline().RunId
REF_YEAR = 2026                           # yaş hesabı için referans yıl (veri kurgusal)
DRY_RUN = False                           # True = yazma, sadece plan ve satır sayıları

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2. Kurulum ve yazma fonksiyonu
# `silver()` Silver tablosunu okuyup teknik sütunları atar. `write_gold()` Gold tablosunu baştan yazar, satır sayısını Silver ile karşılaştırır ve sonucu kaydeder. Tek tablo hata verse bile diğerleri devam eder; hata en sonda toplu raporlanır.

# CELL ********************

import uuid, time
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window

RUN_ID = RUN_ID or str(uuid.uuid4())
spark.conf.set("spark.sql.shuffle.partitions", "64")
TECH_COLS = ["updated_at", "_row_hash", "_silver_loaded_at", "_run_id"]
RESULTS = []          # her tablo için bir sonuç satırı
if not DRY_RUN:
    spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % GOLD_SCHEMA)   # şema yoksa oluşturur


def silver(name):
    """Silver tablosunu okur, teknik sütunları atar."""
    df = spark.table("%s.%s" % (SILVER_PREFIX, name))
    return df.drop(*[c for c in TECH_COLS if c in df.columns])


def write_gold(df, name, src_count=None, note=""):
    """Gold tablosunu yazar (tam yeniden yazma), satır sayısını Silver ile karşılaştırır."""
    t0 = time.time()
    tgt = "%s.%s" % (GOLD_SCHEMA, name)
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    status, err, n = "OK", "", 0
    try:
        if DRY_RUN:
            n = df.count()
            status = "DRY_RUN"
        else:
            (df.write.format("delta").mode("overwrite")
               .option("overwriteSchema", "true").saveAsTable(tgt))
            n = spark.table(tgt).count()
            if src_count is not None and n != src_count:
                status, err = "FAIL", "satır farkı: gold=%d beklenen=%d" % (n, src_count)
    except Exception as e:
        status, err = "FAIL", str(e)[:500]
    RESULTS.append(dict(table_name=name, status=status, rows=n, expected=src_count,
                        seconds=round(time.time() - t0, 1), note=note, started_at=started, error=err))
    print("%-24s %-8s rows=%-10s %6.1fs %s" % (name, status, n, time.time() - t0, err))
    return n

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3. Doğrudan kopyalanan boyutlar
# 16 küçük boyut tablosu (tarih, ürün, şube, segment, portföy, personel, güvenlik, sahiplik vb.) Silver'dan Gold'a olduğu gibi kopyalanır.

# CELL ********************

# Doğrudan kopyalanan boyutlar (şekil değişmez, yalnızca teknik sütunlar atılır)
COPY = ["dim_end_reason", "dim_event_type", "dim_segment", "dim_segment_threshold", "dim_industry",
        "dim_macro_monthly", "dim_date", "dim_product", "dim_branch", "dim_portfolio",
        "dim_staff", "dim_security", "dim_group", "dim_segment_exception",
        "dim_customer_portfolio", "bridge_ownership"]
for t in COPY:
    d = silver(t)
    write_gold(d, t, src_count=spark.table("%s.%s" % (SILVER_PREFIX, t)).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4. Müşteri ve hesap boyutları
# `dim_customer` müşteri, tüzel bilgi ve grup adını tek geniş tabloda birleştirir; yaş ve yaş bandı ile aktiflik bayrağı eklenir (gerçek kişiler için `age`, tüzeller için NULL). `dim_account` açık/kapalı bayrağını (`is_open`) alır.

# CELL ********************

# dim_customer: gerçek/tüzel bilgisi tek geniş tabloda (rapor ve filtre için kolaylık)
c = silver("dim_customer")
l = silver("dim_customer_legal").drop("nace_name_en")   # nace_name_en dim_industry'de zaten var
l = l.drop(*[x for x in l.columns if x in c.columns and x != "customer_id"])   # iki tabloda ortak sütunlar (örn. created_at) yalnızca müşteri tablosundan gelir
g = silver("dim_group").select("group_code", "group_name_en")
dc = (c.join(l, "customer_id", "left")
        .join(g, "group_code", "left")
        .withColumn("age", F.when(F.col("birth_year").isNotNull(), F.lit(REF_YEAR) - F.col("birth_year")))
        .withColumn("age_band", F.when(F.col("age").isNull(), F.lit(None))
                                 .when(F.col("age") < 30, "<30").when(F.col("age") < 45, "30-44")
                                 .when(F.col("age") < 60, "45-59").otherwise("60+"))
        .withColumn("is_active", F.col("close_date").isNull()))
write_gold(dc, "dim_customer", src_count=spark.table("%s.dim_customer" % SILVER_PREFIX).count(),
           note="customer+legal+group birleşik")

# dim_account: açık/kapalı bayrağı eklenir
a = silver("dim_account").withColumn("is_open", F.col("end_date").isNull())
write_gold(a, "dim_account", src_count=spark.table("%s.dim_account" % SILVER_PREFIX).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5. Olgu tabloları
# Bakiye, tüzel finansal, teminat ve ürün olayları yazılır. Olaylara ay sonu anahtarı (`event_month`) eklenir; aylık toplamlar ve köprü grafiği bunu kullanır.

# CELL ********************

# Olgular
fb = silver("fact_fin_balances")
write_gold(fb, "fact_fin_balances", src_count=spark.table("%s.fact_fin_balances" % SILVER_PREFIX).count())

fl = silver("fact_legal_financials")
write_gold(fl, "fact_legal_financials", src_count=spark.table("%s.fact_legal_financials" % SILVER_PREFIX).count())

fc = silver("fact_fin_collateral")
write_gold(fc, "fact_fin_collateral", src_count=spark.table("%s.fact_fin_collateral" % SILVER_PREFIX).count())

# Olaylar: ay anahtarı eklenir (aylık toplamlar ve köprü/şelale grafiği için)
fe = silver("fact_product_events").withColumn("event_month", F.last_day("event_date"))
write_gold(fe, "fact_product_events", src_count=spark.table("%s.fact_product_events" % SILVER_PREFIX).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6. Snapshot boyutu
# Snapshot'lar aylık olmadığı için her tarihin bir önceki snapshot'ı (`prev_snapshot_date`) ve varsa 12 ay önceki snapshot'ı (`yoy_snapshot_date`) hesaplanır. Rapordaki değişim ölçüleri buna dayanır.

# CELL ********************

# dim_snapshot: her snapshot için sıra no ve bir önceki snapshot tarihi.
# Rapordaki "önceki döneme göre" hesapları bu tablodan yapılır (snapshot'lar aylık değildir).
snaps = (spark.table("%s.fact_fin_balances" % GOLD_SCHEMA if not DRY_RUN else "%s.fact_fin_balances" % SILVER_PREFIX)
              .select("snapshot_date").distinct())
w = Window.orderBy("snapshot_date")
ds = (snaps.withColumn("snapshot_seq", F.row_number().over(w))
           .withColumn("prev_snapshot_date", F.lag("snapshot_date").over(w))
           .withColumn("yoy_snapshot_date", F.add_months("snapshot_date", -12))
           .withColumn("is_latest", F.col("snapshot_seq") == F.max("snapshot_seq").over(Window.partitionBy())))
# yoy: 12 ay önceki tarih gerçekten bir snapshot ise kalır, değilse NULL
ds = (ds.alias("a").join(snaps.alias("b"), F.col("a.yoy_snapshot_date") == F.col("b.snapshot_date"), "left")
        .select("a.snapshot_date", "a.snapshot_seq", "a.prev_snapshot_date",
                F.col("b.snapshot_date").alias("yoy_snapshot_date"), "a.is_latest"))
write_gold(ds, "dim_snapshot", note="önceki ve yıllık snapshot")
ds.orderBy("snapshot_seq").show(20, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 7. Günlük ve sonuç
# Sonuçları `gold.etl_run_log` tablosuna ekler. Başarısız tablo varsa notebook **hata verir**, pipeline sonraki adıma geçmez.

# CELL ********************

# Günlük ve sonuç
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType
schema = StructType([
    StructField("run_id", StringType()), StructField("table_name", StringType()),
    StructField("status", StringType()), StructField("rows", LongType()),
    StructField("expected", LongType()), StructField("seconds", DoubleType()),
    StructField("note", StringType()), StructField("started_at", TimestampType()),
    StructField("error", StringType())])
rows = [(RUN_ID, r["table_name"], r["status"], r["rows"], r["expected"], r["seconds"],
         r["note"], r["started_at"], r["error"]) for r in RESULTS]
if not DRY_RUN:
    (spark.createDataFrame(rows, schema).write.format("delta").mode("append")
          .option("mergeSchema", "true").saveAsTable("%s.etl_run_log" % GOLD_SCHEMA))

fails = [r for r in RESULTS if r["status"] == "FAIL"]
summary = dict(run_id=RUN_ID, tables=len(RESULTS), failed=len(fails),
               rows_total=sum(r["rows"] for r in RESULTS), dry_run=DRY_RUN)
print(summary)
if fails:
    raise Exception("Gold yükleme başarısız: %s" % [(f["table_name"], f["error"]) for f in fails])

print("\nKartallar yüksek uçar, Gold da parlar. 🦅")
import json
try:
    mssparkutils.notebook.exit(json.dumps(summary))
except Exception:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for t in ["dim_segment", "dim_segment_threshold", "dim_segment_exception",
          "bridge_ownership", "dim_customer_portfolio"]:
    d = spark.table("gold." + t)
    print("=== %s | %d satır" % (t, d.count()))
    d.printSchema()
    d.limit(8).show(8, False)

spark.table("gold.dim_customer").groupBy("customer_type").count().show()
spark.table("gold.dim_branch").filter("branch_code = 993").show(1, False)
spark.table("gold.fact_fin_balances").groupBy("snapshot_date").count().orderBy("snapshot_date").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
