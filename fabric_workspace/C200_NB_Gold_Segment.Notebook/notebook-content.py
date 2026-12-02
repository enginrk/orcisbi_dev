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
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # C200_NB_Gold_Segment: kural tabanlı segmentasyon (SEGMENT_RULES_v1)
# **Amaç:** Her snapshot için her müşterinin segmentini kurallarla hesaplar ve `gold.fact_customer_monthly` tablosunu üretir.
# 
# **Girdi:** `gold.*` (C100 tamamlanmış olmalı) | **Çıktı:** `gold.fact_customer_monthly`, `gold.fact_segment_migration`, `gold.segment_params`
# 
# **Hiyerarşi (üstten alta):** R1 istisna → R2 şube 993 (Kurumsal) → R3 grup (ana firmanın segmenti tüm üyelere) → R4 tekil firma → R5 ortaklık yükseltmesi (ortak, bağlı firmaların en yükseğini alır; döngü güvenli sabit nokta) → R6 gerçek kişi (ilişki hacmi).
# 
# **Önemli kurallar**
# - **Zamana duyarlı:** Ciro, `reporting_date <= snapshot` olan en son mali yıldır. Grup cirosu üyelerin dış cirolarının (ciro − grup içi satış) toplamıdır.
# - **İlişki hacmi (gerçek kişi):** varlık + `FINANCING_WEIGHT` × çekilmiş finansman (`risk_stage > 0` satırları; kart limiti sayılmaz).
# - **Gölge ve resmî segment:** `segment_calc` her snapshot'ta hesaplanır. `segment_official` yalnızca gözden geçirme snapshot'larında (aralık ayı) değişir, arada taşınır.
# - Bireysel ve tüzel aileler arasında tek büyüklük sırası yoktur. Gerçek kişi bir firmaya ortaksa firmanın segmentini alır; kendi hacmi Özel ise `service_tier = Private service recipient` ile görünür.


# MARKDOWN ********************

# ### 1. Parametreler
# Eşikler ve ağırlıklar burada. `FINANCING_WEIGHT` gerçek kişi hacminde finansmanın payını ayarlar (varsayılan 1,0). Kural eşikleri tüzel için `gold.dim_segment_threshold` tablosundan, gerçek kişi için bu hücreden gelir. İlk denemede `DRY_RUN = True` yapabilirsin: sonuç tablosu yazılmaz.

# PARAMETERS CELL ********************

# PARAMETERS: pipeline bu değerleri ezebilir
GOLD_SCHEMA = "gold"
RUN_ID = ""                  # pipeline: @pipeline().RunId
FINANCING_WEIGHT = 0.5      # gerçek kişi hacminde çekilmiş finansmanın ağırlığı
NAT_AFFLUENT_MIN = 25000.0   # Varlıklı alt sınırı (EUR)
NAT_PRIVATE_MIN = 300000.0   # Özel alt sınırı (EUR)
REVIEW_MONTH = 12            # resmî segment bu aydaki snapshot'ta güncellenir
MAX_ITER = 8                 # ortaklık yükseltmesi için en çok yineleme
DRY_RUN = False              # True = sonuç tablolarını yazma

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2. Kurulum ve eşik tablosu
# Segment kimliklerini `dim_segment` üzerinden adlarıyla (`family`, `rank_in_family`) çözer, 993 şube kuralını eşik tablosundan okur ve parametreleri `gold.segment_params` tablosuna yazar. Eşik tablosundaki metrik ve sektör adları yazdırılır: beklenmedik bir ad varsa burada görürsün.

# CELL ********************

import uuid, time
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window

RUN_ID = RUN_ID or str(uuid.uuid4())
spark.conf.set("spark.sql.shuffle.partitions", "64")
G = lambda t: "%s.%s" % (GOLD_SCHEMA, t)

seg = spark.table(G("dim_segment")).select("segment_id", "segment_en", "family", "rank_in_family").collect()
SEG = {(r["family"], r["rank_in_family"]): r["segment_id"] for r in seg}
SEG_NAME = {r["segment_id"]: r["segment_en"] for r in seg}
NAT_IND, NAT_AFF, NAT_PRV = SEG[("natural", 1)], SEG[("natural", 2)], SEG[("natural", 3)]
LEG_RET = SEG[("legal", 1)]
LEGAL_MIN = min(r["segment_id"] for r in seg if r["family"] == "legal")
th_all = spark.table(G("dim_segment_threshold"))
hq = th_all.filter(F.col("metric") == "branch_code").collect()
HQ_BRANCH, HQ_SEG = (int(hq[0]["min_value"]), hq[0]["segment_id"]) if hq else (None, None)
TH = th_all.filter(F.col("metric") != "branch_code").select("sector_group", "metric", "segment_id", "min_value")

# Parametre tablosu (rapor ve denetim için)
FINANCING_WEIGHT, NAT_AFFLUENT_MIN, NAT_PRIVATE_MIN = float(FINANCING_WEIGHT), float(NAT_AFFLUENT_MIN), float(NAT_PRIVATE_MIN)
params = [("financing_weight", FINANCING_WEIGHT), ("nat_affluent_min_eur", NAT_AFFLUENT_MIN),
          ("nat_private_min_eur", NAT_PRIVATE_MIN), ("review_month", float(REVIEW_MONTH)),
          ("hq_branch_code", float(HQ_BRANCH or 0)), ("max_iter", float(MAX_ITER))]
if not DRY_RUN:
    spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % GOLD_SCHEMA)
    (spark.createDataFrame(params, "param string, value double").write.format("delta")
          .mode("overwrite").option("overwriteSchema", "true").saveAsTable(G("segment_params")))
print("Segmentler:", SEG_NAME)
print("HQ şube:", HQ_BRANCH, "-> segment", HQ_SEG)
print("Eşik tablosu metrikleri:", [r[0] for r in TH.select("metric").distinct().collect()])
print("Eşik tablosu sektörleri:", sorted(r[0] for r in TH.select("sector_group").distinct().collect()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3. Müşteri x snapshot popülasyonu
# Her snapshot için o tarihte aktif müşterileri (açılış ≤ snapshot ≤ kapanış) seçer. O tarihte geçerli şube/portföy (SCD2), geçerli istisna ve müşteri başına varlık / finansman bakiyesi hazırlanır. Finansman, `risk_stage > 0` olan satırlardır; kart limiti bakiye olmadığı için sayılmaz.

# CELL ********************

# Müşteri x snapshot popülasyonu ve zamana duyarlı yardımcı veriler
snaps = spark.table(G("dim_snapshot")).select("snapshot_date")
cust = (spark.table(G("dim_customer"))
        .select("customer_id", "customer_type", F.to_date("open_date").alias("open_date"),
                F.to_date("close_date").alias("close_date"), "group_code", "sector_group",
                "is_group_flagship", "capacity_mw", "beds"))
base = (cust.crossJoin(snaps)
        .filter((F.col("open_date") <= F.col("snapshot_date")) &
                (F.col("close_date").isNull() | (F.col("close_date") >= F.col("snapshot_date")))))

def valid_at(df, snap="snapshot_date"):
    return df.filter((F.to_date("valid_from") <= F.col(snap)) &
                     (F.col("valid_to").isNull() | (F.to_date("valid_to") >= F.col(snap))))

# Şube / portföy (SCD2): snapshot tarihinde geçerli kayıt
cp = valid_at(base.select("customer_id", "snapshot_date").join(spark.table(G("dim_customer_portfolio")), "customer_id"))
w = Window.partitionBy("customer_id", "snapshot_date").orderBy(F.to_date("valid_from").desc())
cp = (cp.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
        .select("customer_id", "snapshot_date", "branch_code", "portfolio_code"))

# İstisna: snapshot tarihinde geçerli kayıt
ex = valid_at(base.select("customer_id", "snapshot_date").join(spark.table(G("dim_segment_exception")), "customer_id"))
ex = (ex.withColumn("_rn", F.row_number().over(
          Window.partitionBy("customer_id", "snapshot_date").orderBy(F.to_date("valid_from").desc())))
        .filter("_rn = 1").select("customer_id", "snapshot_date", F.col("segment_id").alias("ex_seg")))

# Bakiyeler: varlık (kredi olmayan) ve finansman (risk_stage > 0) ayrı
bal = (spark.table(G("fact_fin_balances")).groupBy("snapshot_date", "customer_id").agg(
          F.sum(F.when(F.coalesce(F.col("risk_stage"), F.lit(0)) == 0, F.col("balance_eur")).otherwise(0.0)).alias("assets_eur"),
          F.sum(F.when(F.coalesce(F.col("risk_stage"), F.lit(0)) > 0, F.abs(F.col("balance_eur"))).otherwise(0.0)).alias("financing_eur")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4. Tüzel birimler ve eşik değerlendirmesi
# Grup üyeleri tek birim sayılır (`GROUP_CODE != 0`), diğerleri tekil firmadır. Ciro, snapshot tarihinde yayımlanmış en son mali yıldan alınır (`reporting_date <= snapshot`), dış ciro = ciro − grup içi satış, grupta üyelerin toplamı. Sektör, grupta ana firmanın (flagship) sektörüdür. Her sektörün metriği (ciro, MW, yatak) eşik tablosuyla karşılaştırılır; sağlanan en yüksek segment alınır.

# CELL ********************

# Tüzel birim: grup (GROUP_CODE != 0) ya da tekil firma. Ciro = dış ciro (ciro - grup içi satış), en son yayımlanmış mali yıl.
legal = base.filter(F.col("customer_type") == "legal")
fl = (legal.select("customer_id", "snapshot_date").join(spark.table(G("fact_legal_financials")), "customer_id")
           .filter(F.to_date("reporting_date") <= F.col("snapshot_date")))
fl = (fl.withColumn("_rn", F.row_number().over(
          Window.partitionBy("customer_id", "snapshot_date").orderBy(F.col("fiscal_year").desc())))
        .filter("_rn = 1")
        .select("customer_id", "snapshot_date",
                (F.col("turnover_eur") - F.coalesce(F.col("intragroup_sales_eur"), F.lit(0.0))).alias("ext_turnover_eur")))
lm = (legal.join(fl, ["customer_id", "snapshot_date"], "left")
           .withColumn("unit_key", F.when(F.coalesce(F.col("group_code"), F.lit(0)) != 0,
                                          F.concat(F.lit("G"), F.col("group_code").cast("string")))
                                    .otherwise(F.concat(F.lit("C"), F.col("customer_id").cast("string")))))
units = (lm.groupBy("unit_key", "snapshot_date").agg(
            F.sum(F.coalesce("ext_turnover_eur", F.lit(0.0))).alias("unit_turnover_eur"),
            F.sum(F.coalesce("capacity_mw", F.lit(0.0))).alias("unit_capacity_mw"),
            F.sum(F.coalesce("beds", F.lit(0.0))).alias("unit_beds"),
            F.max_by("sector_group", F.coalesce(F.col("is_group_flagship").cast("int"), F.lit(0))).alias("unit_sector"),
            F.count("*").alias("unit_members")))
u = units.join(TH, units["unit_sector"] == TH["sector_group"], "left")
val = (F.when(F.col("metric") == "turnover_eur", F.col("unit_turnover_eur"))
        .when(F.col("metric") == "capacity_mw", F.col("unit_capacity_mw"))
        .when(F.col("metric") == "beds", F.col("unit_beds")))
unit_seg = (u.withColumn("_ok", (val >= F.col("min_value")))
             .groupBy("unit_key", "snapshot_date", "unit_turnover_eur", "unit_capacity_mw", "unit_beds", "unit_sector", "unit_members")
             .agg(F.max(F.when(F.col("_ok"), F.col("segment_id"))).alias("_best"),
                  F.count("metric").alias("_n_th"))
             .withColumn("unit_seg", F.coalesce(F.col("_best"), F.lit(LEG_RET)))
             .withColumn("unit_reason", F.when(F.col("_n_th") == 0, F.lit("no threshold for sector"))
                                         .when(F.col("_best").isNull(), F.lit("below all thresholds"))
                                         .otherwise(F.lit("meets threshold")))
             .drop("_best", "_n_th"))
legal_seg = (lm.select("customer_id", "snapshot_date", "unit_key", "group_code")
               .join(unit_seg, ["unit_key", "snapshot_date"], "left"))
print("Tüzel birim x snapshot:", unit_seg.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 5. Taban segment (R1, R2, R3, R4, R6)
# Hiyerarşi sırasıyla uygulanır: istisna, şube 993, grup, tekil firma, gerçek kişi hacmi. Ortaklık yükseltmesinden önceki segment `seg_base` sütunudur.

# CELL ********************

# R1/R2/R3/R4/R6: ortaklık öncesi taban segment
b = (base.select("customer_id", "customer_type", "snapshot_date")
         .join(cp, ["customer_id", "snapshot_date"], "left")
         .join(ex, ["customer_id", "snapshot_date"], "left")
         .join(bal, ["customer_id", "snapshot_date"], "left")
         .join(legal_seg, ["customer_id", "snapshot_date"], "left")
         .na.fill({"assets_eur": 0.0, "financing_eur": 0.0}))
b = b.withColumn("relationship_volume_eur", F.col("assets_eur") + F.lit(FINANCING_WEIGHT) * F.col("financing_eur"))
nat_seg = (F.when(F.col("relationship_volume_eur") >= NAT_PRIVATE_MIN, F.lit(NAT_PRV))
            .when(F.col("relationship_volume_eur") >= NAT_AFFLUENT_MIN, F.lit(NAT_AFF)).otherwise(F.lit(NAT_IND)))
is_hq = (F.col("branch_code") == F.lit(HQ_BRANCH)) if HQ_BRANCH is not None else F.lit(False)
b = (b.withColumn("nat_seg", F.when(F.col("customer_type") == "natural", nat_seg))
      .withColumn("seg_base",
          F.when(F.col("ex_seg").isNotNull(), F.col("ex_seg"))
           .when(is_hq, F.lit(HQ_SEG))
           .when(F.col("customer_type") == "legal", F.col("unit_seg"))
           .otherwise(F.col("nat_seg")))
      .withColumn("rule_id",
          F.when(F.col("ex_seg").isNotNull(), F.lit("R1"))
           .when(is_hq, F.lit("R2"))
           .when((F.col("customer_type") == "legal") & (F.col("group_code").isNotNull()) & (F.col("group_code") != 0), F.lit("R3"))
           .when(F.col("customer_type") == "legal", F.lit("R4"))
           .otherwise(F.lit("R6")))
      .withColumn("locked", F.col("ex_seg").isNotNull() | is_hq))
b = b.cache()
print("Taban segment dağılımı (tüm snapshot'lar):")
b.groupBy("rule_id").count().orderBy("rule_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6. Ortaklık yükseltmesi (R5)
# Ortak, sahip olduğu tüzel firmaların en yüksek segmentini alır (gerçek kişi ortak firmanın segmentine geçer). Sahiplik tablosunda döngü olabilir; bu yüzden değişim kalmayana kadar yinelenir (en çok `MAX_ITER`). Her yineleme ara tabloya yazılıp yeniden okunur (sorgu planı büyümesin diye). İstisna ve 993 müşterileri kilitlidir.

# CELL ********************

# R5: ortaklık yükseltmesi. Ortak, bağlı (sahip olduğu) tüzel firmaların en yüksek segmentini alır.
# Sabit noktaya kadar yinelenir (döngüsel sahiplik güvenli: max tek yönlü artar). İstisna ve 993 kilitlidir.
bo = (snaps.crossJoin(spark.table(G("bridge_ownership")).select("owner_id", "owned_id", "valid_from", "valid_to")))
bo = valid_at(bo).select("owner_id", "owned_id", "snapshot_date")
spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % GOLD_SCHEMA)
cur = b.select("customer_id", "snapshot_date", "locked", F.col("seg_base").alias("seg_cur"))
tmp_names = [G("_tmp_seg_a"), G("_tmp_seg_b")]
cur.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tmp_names[0])
src_i = 0
for it in range(1, MAX_ITER + 1):
    cur = spark.table(tmp_names[src_i])
    owned = (cur.filter(F.col("seg_cur") >= LEGAL_MIN)
                .select(F.col("customer_id").alias("owned_id"), "snapshot_date", F.col("seg_cur").alias("owned_seg")))
    mo = (bo.join(owned, ["owned_id", "snapshot_date"]).groupBy("owner_id", "snapshot_date")
            .agg(F.max("owned_seg").alias("max_owned")))
    new = (cur.join(mo, (cur["customer_id"] == mo["owner_id"]) & (cur["snapshot_date"] == mo["snapshot_date"]), "left")
              .select(cur["customer_id"], cur["snapshot_date"], cur["locked"], cur["seg_cur"], mo["max_owned"])
              .withColumn("seg_new",
                  F.when(F.col("locked") | F.col("max_owned").isNull(), F.col("seg_cur"))
                   .otherwise(F.greatest(F.when(F.col("seg_cur") >= LEGAL_MIN, F.col("seg_cur")).otherwise(F.lit(0)),
                                         F.col("max_owned"))))
              .select("customer_id", "snapshot_date", "locked", F.col("seg_new").alias("seg_cur"),
                      (F.col("seg_new") != F.col("seg_cur")).alias("_chg")))
    dst_i = 1 - src_i
    new.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tmp_names[dst_i])
    changed = spark.table(tmp_names[dst_i]).filter("_chg").count()
    print("Yineleme %d: değişen müşteri-snapshot = %d" % (it, changed))
    src_i = dst_i
    if changed == 0:
        break
else:
    print("UYARI: MAX_ITER içinde sabit noktaya ulaşılmadı")
final_seg = spark.table(tmp_names[src_i]).select("customer_id", "snapshot_date", F.col("seg_cur").alias("segment_calc"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 7. Çıktı tablosu: gölge ve resmî segment
# `segment_calc` her snapshot'ta hesaplanan gölge segmenttir. `segment_official` yalnızca gözden geçirme snapshot'ında (`REVIEW_MONTH`, varsayılan aralık) ya da müşterinin ilk snapshot'ında güncellenir, arada taşınır. Gerekçe (`rule_reason`) ve hizmet katmanı (`service_tier`) eklenir.

# CELL ********************

# Çıktı tablosu: segment_calc, segment_official, kural kimliği, gerekçe, hizmet katmanı
o = b.join(final_seg, ["customer_id", "snapshot_date"], "left")
o = o.withColumn("rule_id", F.when((~F.col("locked")) & (F.col("segment_calc") != F.col("seg_base")), F.lit("R5"))
                              .otherwise(F.col("rule_id")))
o = o.withColumn("rule_reason",
    F.when(F.col("rule_id") == "R1", F.lit("exception on file"))
     .when(F.col("rule_id") == "R2", F.lit("HQ branch customer"))
     .when(F.col("rule_id") == "R3", F.concat(F.lit("group "), F.col("unit_reason")))
     .when(F.col("rule_id") == "R4", F.col("unit_reason"))
     .when(F.col("rule_id") == "R5", F.lit("uplifted by owned company segment"))
     .otherwise(F.lit("relationship volume")))
o = o.withColumn("service_tier",
    F.when((F.col("customer_type") == "natural") & (F.col("nat_seg") == NAT_PRV) & (F.col("segment_calc") >= LEGAL_MIN),
           F.lit("Private service recipient")).otherwise(F.lit("Standard")))

# Gözden geçirme: resmî segment yalnızca gözden geçirme snapshot'ında (veya müşterinin ilk snapshot'ında) güncellenir
wv = Window.partitionBy("customer_id").orderBy("snapshot_date")
o = (o.withColumn("is_review", F.month("snapshot_date") == REVIEW_MONTH)
      .withColumn("_first", F.row_number().over(wv) == 1)
      .withColumn("_off", F.when(F.col("is_review") | F.col("_first"), F.col("segment_calc")))
      .withColumn("segment_official", F.last("_off", ignorenulls=True).over(
            wv.rowsBetween(Window.unboundedPreceding, Window.currentRow))))
names = spark.createDataFrame([(k, v) for k, v in SEG_NAME.items()], "segment_id long, segment_name string")
out = (o.join(names.withColumnRenamed("segment_id", "segment_calc").withColumnRenamed("segment_name", "segment_calc_name"), "segment_calc", "left")
        .select("snapshot_date", "customer_id", "customer_type", "branch_code", "portfolio_code",
                F.col("unit_key"), F.col("unit_sector").alias("sector_group"), "unit_members",
                "assets_eur", "financing_eur", "relationship_volume_eur", "unit_turnover_eur",
                F.col("seg_base").alias("segment_base"), "segment_calc", "segment_calc_name", "segment_official",
                "rule_id", "rule_reason", "service_tier", "is_review"))
out = out.withColumn("segment_changed_vs_official", F.col("segment_calc") != F.col("segment_official"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 8. Yaz ve dağılımı göster
# `gold.fact_customer_monthly` yazılır, ara tablolar silinir. Snapshot x segment dağılımı ve kural başına satır sayısı yazdırılır: dağılımı SEGMENT_RULES_v1'deki beklentiyle karşılaştır, gerekirse eşikleri ya da `FINANCING_WEIGHT`'i ayarlarız.

# CELL ********************

# Yaz, sabit nokta geçici tablolarını sil ve dağılımı göster
t0 = time.time()
if not DRY_RUN:
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G("fact_customer_monthly"))
    for t in tmp_names:
        spark.sql("DROP TABLE IF EXISTS %s" % t)
    fcm = spark.table(G("fact_customer_monthly"))
else:
    fcm = out
n = fcm.count()
print("fact_customer_monthly satır:", n, "| %.0f sn" % (time.time() - t0))
(fcm.groupBy("snapshot_date", "segment_calc_name").count()
    .groupBy("snapshot_date").pivot("segment_calc_name").sum("count").orderBy("snapshot_date").show(10, False))
fcm.groupBy("rule_id").count().orderBy("rule_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 9. Segment geçişleri
# Her snapshot'ın bir önceki snapshot'a göre segment geçiş sayıları (gölge ve resmî) `gold.fact_segment_migration` tablosuna yazılır. Rapordaki geçiş matrisi ve akış grafiği bunu kullanır.

# CELL ********************

# Segment geçişi (snapshot -> bir önceki snapshot): gölge ve resmî segment için
ds = spark.table(G("dim_snapshot")).select("snapshot_date", "prev_snapshot_date")
a = fcm.select("customer_id", "snapshot_date", "segment_calc", "segment_official")
p = fcm.select("customer_id", F.col("snapshot_date").alias("prev_snapshot_date"),
               F.col("segment_calc").alias("from_calc"), F.col("segment_official").alias("from_official"))
mig = (a.join(ds, "snapshot_date").join(p, ["customer_id", "prev_snapshot_date"])
        .groupBy("snapshot_date", "prev_snapshot_date", "from_calc", "segment_calc", "from_official", "segment_official")
        .count().withColumnRenamed("segment_calc", "to_calc").withColumnRenamed("segment_official", "to_official")
        .withColumnRenamed("count", "customers"))
if not DRY_RUN:
    mig.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G("fact_segment_migration"))
print("fact_segment_migration satır:", mig.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 10. Kontroller ve sonuç
# Satır sayısı, boş segment, aile kuralları, 993 kuralı ve tekrar kontrolleri yapılır, sonuçlar `gold.etl_dq_result` tablosuna eklenir. **ERROR** varsa notebook hata verir, pipeline durur.

# CELL ********************

# Kontroller (ERROR olursa notebook hata verir)
checks = []
def chk(name, level, bad, detail=""):
    checks.append((name, level, bad, detail))
    print("%-5s %-4s %-52s %s" % ("PASS" if bad == 0 else "FAIL", level, name, ("bad=%d %s" % (bad, detail)) if bad else ""))

pop = base.count()
chk("her aktif müşteri-snapshot için satır var", "ERROR", abs(pop - n))
chk("segment_calc boş yok", "ERROR", fcm.filter("segment_calc is null").count())
chk("segment_official boş yok", "ERROR", fcm.filter("segment_official is null").count())
chk("gerçek kişi yalnız 1-3 ya da ortaklıkla tüzel segmentte (R5)", "ERROR",
    fcm.filter((F.col("customer_type") == "natural") & (F.col("segment_calc") >= LEGAL_MIN) &
               (~F.col("rule_id").isin("R1", "R5"))).count())
chk("tüzel yalnız 4-7 (istisna hariç)", "ERROR",
    fcm.filter((F.col("customer_type") == "legal") & (F.col("segment_calc") < LEGAL_MIN) & (F.col("rule_id") != "R1")).count())
chk("şube 993 müşterileri Kurumsal (istisna hariç)", "ERROR",
    fcm.filter((F.col("branch_code") == HQ_BRANCH) & (F.col("rule_id") != "R1") & (F.col("segment_calc") != HQ_SEG)).count()
    if HQ_BRANCH is not None else 0)
chk("tekrar eden müşteri-snapshot yok", "ERROR",
    fcm.groupBy("customer_id", "snapshot_date").count().filter("count > 1").count())
chk("tüzelde eşiği olmayan sektör", "WARN",
    fcm.filter(F.col("rule_reason").contains("no threshold")).count(), "sektör adlarını eşik tablosuyla karşılaştır")
chk("şubesi bulunamayan müşteri", "WARN", fcm.filter("branch_code is null").count())
chk("kural kapsamı: R6 dışında bir tüzel R6 almamalı", "ERROR",
    fcm.filter((F.col("customer_type") == "legal") & (F.col("rule_id") == "R6")).count())

log_rows = [(RUN_ID, c[0], c[1], "PASS" if c[2] == 0 else "FAIL", int(c[2]), c[3],
             datetime.now(timezone.utc).replace(tzinfo=None)) for c in checks]
if not DRY_RUN:
    (spark.createDataFrame(log_rows, "run_id string, check_name string, level string, status string, bad_rows long, detail string, ts timestamp")
          .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(G("etl_dq_result")))
errs = [c for c in checks if c[1] == "ERROR" and c[2] != 0]
print("\nSonuç: %d kontrol, %d ERROR, %d WARN" % (len(checks), len(errs), len([c for c in checks if c[1] == "WARN" and c[2] != 0])))
if errs:
    raise Exception("Segmentasyon kontrolü başarısız: %s" % [(e[0], e[2]) for e in errs])
print("\nKartallar yüksek uçar, segmentler yerli yerinde. 🦅")
import json
try:
    mssparkutils.notebook.exit(json.dumps(dict(run_id=RUN_ID, rows=n, errors=len(errs))))
except Exception:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
fb = spark.table("gold.fact_fin_balances").filter("coalesce(risk_stage,0) = 0")
nat = spark.table("gold.dim_customer").filter("customer_type = 'natural'").select("customer_id")
dp = spark.table("gold.dim_product").select("sub_product_id", "sub_product_en")
x = fb.join(nat, "customer_id").join(dp, "sub_product_id")
(x.groupBy("sub_product_en").pivot("snapshot_date")
   .agg(F.round(F.sum("balance_eur") / 1e6)).orderBy("sub_product_en").show(30, False))

a = x.groupBy("customer_id", "snapshot_date").agg(F.sum("balance_eur").alias("v"))
p = a.filter("snapshot_date = '2026-06-30'").select("customer_id", F.col("v").alias("v0"))
q = a.filter("snapshot_date = '2026-10-31'").select("customer_id", F.col("v").alias("v1"))
j = p.join(q, "customer_id", "left").fillna(0, ["v1"])
j.agg(F.count("*").alias("musteri"),
      F.sum((F.col("v1") < 0.5 * F.col("v0")).cast("int")).alias("yariya_dusen"),
      F.sum((F.col("v1") == 0).cast("int")).alias("sifirlanan"),
      F.round(F.sum("v0") / 1e6).alias("v0_Mio"), F.round(F.sum("v1") / 1e6).alias("v1_Mio")).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT segment_calc_name AS seg, COUNT(*) AS musteri
FROM gold.fact_customer_monthly
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM gold.fact_customer_monthly)
GROUP BY 1 ORDER BY 1
""").show()
spark.sql("""
SELECT status, COUNT(*) AS n FROM gold.etl_dq_result
WHERE run_id = (SELECT run_id FROM gold.etl_dq_result ORDER BY ts DESC LIMIT 1)
GROUP BY 1
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
