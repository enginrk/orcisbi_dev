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
# META           "id": "2ed269a9-332d-4eec-8044-e3967e158aca"
# META         },
# META         {
# META           "id": "5ad0bad8-d365-47c3-b51a-d26a58afaee8"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # B100_NB_Silver_Load: Bronze to Silver (metadata-driven)
# 
# **Kaynak:** `A100_LH_bronze.src.*` (23 tablo) → **Hedef:** `A200_LH_silver.silver.*` (küçük harf, snake_case)
# 
# **Önkoşul (bir kez):** Sol panelde *Lakehouses* → **Add** ile `A100_LH_bronze` eklenir, **A200_LH_silver varsayılan (default) lakehouse** olur.
# 
# **Mantık**
# - Sütun adları küçük harfe çevrilir. Anahtarlar `CONFIG` tablosundan okunur (kodda tek tek tablo yok).
# - İlk çalıştırma: tam yükleme. Sonrakiler: Silver'daki en büyük `updated_at` değerinden itibaren artımlı okuma + Delta MERGE.
# - Bronze FACT tabloları Append olduğu için aynı anahtardan en son `updated_at` satırı seçilerek tekilleştirilir.
# - Anahtarı NULL olan satırlar silinmez, `silver._quarantine` tablosuna yazılır.
# - Anahtarsız tablolarda (`FACT_FIN_COLLATERAL`, `FACT_PRODUCT_EVENTS`) satır özeti (`_row_hash`) anahtar olur.
# - Her tablo için sonuç `silver.etl_run_log` tablosuna yazılır. Bir tablo hata verirse diğerleri devam eder, sonunda notebook **hata verir** (pipeline durur).


# MARKDOWN ********************

# ### 1. Parametreler
# Pipeline bu hücredeki değerleri ezebilir (`RUN_ID` için `@pipeline().RunId` ver). İlk denemede `DRY_RUN = True` yap: hiçbir şey yazılmaz, her tablo için yalnızca plan ve süre görünür. `TABLES` ile tek tabloyu test edebilirsin (örn. `DIM_BRANCH`). `FULL_REFRESH = True` Silver'ı baştan yazar.

# PARAMETERS CELL ********************

# PARAMETERS: pipeline bu değerleri ezebilir
BRONZE_PREFIX = "A100_LH_bronze.src"   # bronze lakehouse.schema
SILVER_SCHEMA = "silver"               # varsayılan lakehouse (A200_LH_silver) içindeki şema
RUN_ID = ""                            # pipeline: @pipeline().RunId
TABLES = ""                            # virgülle ayrılmış liste; boş = hepsi
FULL_REFRESH = False                   # True = Silver'ı baştan yaz
DRY_RUN = False                        # True = yazma, sadece planı göster

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2. Ayarlar ve tablo listesi (CONFIG)
# Kütüphaneleri yükler, Spark ayarlarını yapar ve 23 tablonun anahtarlarını tanımlar. Yeni tablo eklemek için yalnızca bu listeye bir satır eklenir. `keys: None` olan tablolarda anahtar yoktur, satır özeti kullanılır. Sıra küçükten büyüğe doğrudur.

# CELL ********************

import uuid, time, json
from datetime import datetime
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType
from delta.tables import DeltaTable

RUN_ID = RUN_ID or str(uuid.uuid4())
spark.conf.set("spark.sql.shuffle.partitions", "64")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

# keys=None  ->  anahtar yok, satır özeti (_row_hash) kullanılır.
# Sıra: küçük tablolar önce, büyükler sonra.
CONFIG = {
    "DIM_END_REASON":         {"keys": ["end_reason_id"]},
    "DIM_EVENT_TYPE":         {"keys": ["event_type_id"]},
    "DIM_SEGMENT":            {"keys": ["segment_id"]},
    "DIM_SEGMENT_THRESHOLD":  {"keys": ["sector_group", "segment_id"]},
    "DIM_INDUSTRY":           {"keys": ["nace_code"]},
    "DIM_MACRO_MONTHLY":      {"keys": ["month_end"]},
    "DIM_DATE":               {"keys": ["date"]},
    "DIM_PRODUCT":            {"keys": ["sub_product_id"]},
    "DIM_BRANCH":             {"keys": ["branch_code"]},
    "DIM_PORTFOLIO":          {"keys": ["portfolio_code"]},
    "DIM_STAFF":              {"keys": ["staff_id"]},
    "DIM_SECURITY":           {"keys": ["upn"]},
    "DIM_GROUP":              {"keys": ["group_code"]},
    "DIM_SEGMENT_EXCEPTION":  {"keys": ["customer_id", "valid_from"]},
    "DIM_CUSTOMER_PORTFOLIO": {"keys": ["customer_id", "portfolio_code", "valid_from"]},
    "DIM_CUSTOMER_LEGAL":     {"keys": ["customer_id"]},
    "BRIDGE_OWNERSHIP":       {"keys": ["owner_id", "owned_id"]},
    "DIM_CUSTOMER":           {"keys": ["customer_id"]},
    "DIM_ACCOUNT":            {"keys": ["account_id"]},
    "FACT_LEGAL_FINANCIALS":  {"keys": ["customer_id", "fiscal_year"]},
    "FACT_FIN_BALANCES":      {"keys": ["snapshot_date", "customer_id", "sub_product_id"]},
    "FACT_FIN_COLLATERAL":    {"keys": None},
    "FACT_PRODUCT_EVENTS":    {"keys": None},
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3. Yardımcı fonksiyonlar
# - `normalize`: sütun adlarını küçük harfe çevirir.
# - `add_row_hash`: anahtarsız tablolar için `updated_at` dışındaki sütunlardan SHA-256 satır özeti üretir.
# - `prepare`: NULL anahtarlı satırları ayırır ve aynı anahtardan yalnızca en son `updated_at` satırını tutar (Bronze FACT tabloları Append olduğu için gerekli).

# CELL ********************

def normalize(df):
    """Sütun adlarını küçük harfe çevirir ve boşlukları temizler."""
    return df.toDF(*[c.strip().lower() for c in df.columns])


def add_row_hash(df):
    """updated_at dışındaki tüm sütunlardan SHA-256 satır özeti üretir."""
    cols = [c for c in df.columns if c != "updated_at"]
    parts = [F.coalesce(F.col("`%s`" % c).cast("string"), F.lit("~null~")) for c in cols]
    return df.withColumn("_row_hash", F.sha2(F.concat_ws("||", *parts), 256))


def prepare(df, keys):
    """Normalize + (gerekirse) hash anahtarı + NULL anahtar ayrımı + tekilleştirme.
    Döner: (temiz_df, karantina_df, kullanilan_anahtarlar)"""
    df = normalize(df)
    if not keys:
        df = add_row_hash(df)
        keys = ["_row_hash"]
    missing = [k for k in keys if k not in df.columns]
    if missing:
        raise ValueError("Anahtar sütun(lar) kaynakta yok: %s | var olanlar: %s" % (missing, df.columns))
    null_cond = None
    for k in keys:
        c = F.col("`%s`" % k).isNull()
        null_cond = c if null_cond is None else (null_cond | c)
    bad = df.filter(null_cond)
    good = df.filter(~null_cond)
    order = F.col("updated_at").desc_nulls_last() if "updated_at" in df.columns else F.lit(1)
    w = Window.partitionBy(*[F.col("`%s`" % k) for k in keys]).orderBy(order)
    good = good.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    return good, bad, keys

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4. Tablo yükleyici
# `load_table` tek bir tabloyu yükler. Silver'da tablo yoksa tam yükleme yapar. Varsa Silver'daki en büyük `updated_at` değerinden itibaren artımlı okur ve Delta MERGE ile ekler/günceller (yalnızca gerçekten değişen satırlar yazılır). NULL anahtarlı satırlar `silver._quarantine` tablosuna gider. Satır sayıları Delta işlem geçmişinden okunur, ek tarama yapılmaz.

# CELL ********************

def last_metrics(fq):
    try:
        m = DeltaTable.forName(spark, fq).history(1).select("operationMetrics").collect()[0][0] or {}
    except Exception:
        m = {}
    return m


def to_int(x):
    try:
        return int(x)
    except Exception:
        return 0


def load_table(name, keys):
    tgt = "%s.%s" % (SILVER_SCHEMA, name.lower())
    src = "%s.%s" % (BRONZE_PREFIX, name)
    t0 = time.time()
    started = datetime.utcnow()
    df = normalize(spark.table(src))
    exists = spark.catalog.tableExists(tgt)
    mode = "full" if (FULL_REFRESH or not exists) else "incremental"
    if mode == "incremental":
        if "updated_at" in df.columns:
            wm = spark.table(tgt).agg(F.max("updated_at")).collect()[0][0]
            if wm is not None:
                df = df.filter(F.col("updated_at") >= F.lit(wm))   # >= : sınırdaki satırlar kaybolmasın, MERGE tekrarı zararsız
        else:
            mode = "full"
    good, bad, mkeys = prepare(df, keys)
    good = (good.withColumn("_silver_loaded_at", F.current_timestamp())
                .withColumn("_run_id", F.lit(RUN_ID)))
    res = dict(table_name=name, mode=mode, status="OK", rows_inserted=0, rows_updated=0,
               rows_total=0, rows_quarantined=0, seconds=0.0, started_at=started, error="")
    if DRY_RUN:
        res["status"] = "DRY_RUN"
        res["seconds"] = round(time.time() - t0, 2)
        return res
    if mode == "full":
        (good.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt))
        m = last_metrics(tgt)
        res["rows_inserted"] = to_int(m.get("numOutputRows"))
    else:
        cond = " AND ".join("t.`%s` = s.`%s`" % (k, k) for k in mkeys)
        upd_cond = "s.updated_at > t.updated_at" if "updated_at" in good.columns else None
        (DeltaTable.forName(spark, tgt).alias("t").merge(good.alias("s"), cond)
            .whenMatchedUpdateAll(condition=upd_cond)
            .whenNotMatchedInsertAll()
            .execute())
        m = last_metrics(tgt)
        res["rows_inserted"] = to_int(m.get("numTargetRowsInserted"))
        res["rows_updated"] = to_int(m.get("numTargetRowsUpdated"))
    # NULL anahtarlı satırlar: sil değil, karantinaya yaz
    if bad.limit(1).count() > 0:
        q = (bad.select(F.lit(name).alias("table_name"), F.lit(RUN_ID).alias("run_id"),
                        F.lit("null_key").alias("reason"),
                        F.to_json(F.struct(*[F.col("`%s`" % c) for c in bad.columns])).alias("payload"),
                        F.current_timestamp().alias("quarantined_at")))
        q.write.format("delta").mode("append").saveAsTable("%s._quarantine" % SILVER_SCHEMA)
        res["rows_quarantined"] = q.count()
    res["rows_total"] = spark.table(tgt).count()
    res["seconds"] = round(time.time() - t0, 2)
    return res

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5. Çalıştırma
# Önce ön kontrol yapar: Bronze okunamıyorsa neyin eksik olduğunu söyleyen açık bir hata verir (lakehouse eklenmemiş olabilir). Sonra tabloları sırayla yükler ve her tablo için bir satır yazdırır. Bir tablo hata verse bile diğerleri devam eder.

# CELL ********************

# Ön kontrol: Bronze okunabiliyor mu, Silver şeması var mı?
try:
    spark.table("%s.DIM_END_REASON" % BRONZE_PREFIX).limit(1).count()
except Exception as e:
    raise RuntimeError("Bronze okunamadı (%s). Sol panelden A100_LH_bronze lakehouse'unu ekle ve A200_LH_silver'ı varsayılan yap. Hata: %s" % (BRONZE_PREFIX, e))
spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % SILVER_SCHEMA)

wanted = [t.strip().upper() for t in TABLES.split(",") if t.strip()] or list(CONFIG.keys())
unknown = [t for t in wanted if t not in CONFIG]
if unknown:
    raise ValueError("CONFIG'de olmayan tablo(lar): %s" % unknown)

print("RUN_ID:", RUN_ID, "| tablo sayısı:", len(wanted), "| FULL_REFRESH:", FULL_REFRESH, "| DRY_RUN:", DRY_RUN)
results = []
for name in [t for t in CONFIG if t in wanted]:
    try:
        r = load_table(name, CONFIG[name]["keys"])
    except Exception as e:
        r = dict(table_name=name, mode="?", status="FAILED", rows_inserted=0, rows_updated=0, rows_total=0,
                 rows_quarantined=0, seconds=0.0, started_at=datetime.utcnow(), error=str(e)[:1500])
    results.append(r)
    print("%-26s %-12s %-8s ins=%-9d upd=%-8d total=%-10d quar=%-5d %6.1fs %s" % (
        r["table_name"], r["mode"], r["status"], r["rows_inserted"], r["rows_updated"],
        r["rows_total"], r["rows_quarantined"], r["seconds"], r["error"][:120]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6. Günlük ve sonuç
# Her tablonun sonucunu `silver.etl_run_log` tablosuna yazar. Başarısız tablo varsa notebook **hata verir**, böylece pipeline bir sonraki adıma geçmez. Başarılıysa özet bilgiyi pipeline'a döndürür.

# CELL ********************

# Çalıştırma günlüğü
log_schema = StructType([
    StructField("run_id", StringType()), StructField("table_name", StringType()),
    StructField("mode", StringType()), StructField("status", StringType()),
    StructField("rows_inserted", LongType()), StructField("rows_updated", LongType()),
    StructField("rows_total", LongType()), StructField("rows_quarantined", LongType()),
    StructField("seconds", DoubleType()), StructField("started_at", TimestampType()),
    StructField("error", StringType())])
rows = [(RUN_ID, r["table_name"], r["mode"], r["status"], int(r["rows_inserted"]), int(r["rows_updated"]),
         int(r["rows_total"]), int(r["rows_quarantined"]), float(r["seconds"]), r["started_at"], r["error"]) for r in results]
if not DRY_RUN:
    spark.createDataFrame(rows, log_schema).write.format("delta").mode("append").saveAsTable("%s.etl_run_log" % SILVER_SCHEMA)

failed = [r["table_name"] for r in results if r["status"] == "FAILED"]
summary = {"run_id": RUN_ID, "tables": len(results), "failed": failed,
           "inserted": sum(r["rows_inserted"] for r in results), "updated": sum(r["rows_updated"] for r in results)}
print(json.dumps(summary))
if failed:
    raise RuntimeError("Silver yüklemesi başarısız tablolar: %s" % failed)
print("\n🦅🦅🦅  Silver yüklemesi tamam, kartallar zirvede!  🦅🦅🦅")
print("    Siyah-beyaz bir akış: temiz veri, yüksek uçuş. Hep ileri Beşiktaş!")
try:
    notebookutils.notebook.exit(json.dumps(summary))
except NameError:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
