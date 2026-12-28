# =============================================================================
# Databricks Environment Health Check  (PySpark, read-only)
# -----------------------------------------------------------------------------
# Varre um catálogo (ou schemas específicos) e reporta sinais de saúde de
# tabelas Delta: small files, layout (partição/clustering), deletion vectors,
# Predictive Optimization, CDF, retenção, churn e frescor de estatísticas.
#
# NÃO escreve nada. Só DESCRIBE / SHOW / information_schema.
# Cole num notebook Databricks e rode. Use display(df) pra ver as tabelas.
# =============================================================================

from pyspark.sql import functions as F, Row

# ------------------------- parâmetros -------------------------
CATALOG = "workspace"
SCHEMAS = None          # None = todos os schemas do catálogo; ou ["estudos","gold"]
SKIP_SCHEMAS = {"information_schema"}

# limiares de triagem (ajuste ao seu ambiente)
SMALL_FILE_MB   = 32     # arquivo médio abaixo disso + muitos arquivos = small files
MIN_FILES_FLAG  = 16     # só sinaliza small files se houver ao menos este nº de arquivos
BIG_TABLE_MB    = 1024   # tabela "grande" que merece layout (clustering) se não tiver
STALE_OPT_DAYS  = 7      # sem OPTIMIZE há mais dias que isso + churn alto = atenção


# ------------------------- 1) inventário (rápido) -------------------------
def inventory(catalog=CATALOG, schemas=SCHEMAS):
    """Lista tabelas via information_schema (uma query só)."""
    df = (spark.table(f"{catalog}.information_schema.tables")
          .filter(~F.col("table_schema").isin(list(SKIP_SCHEMAS))))
    if schemas:
        df = df.filter(F.col("table_schema").isin(schemas))
    return (df.select(
                F.concat_ws(".", "table_catalog", "table_schema", "table_name").alias("fqn"),
                "table_schema", "table_name", "table_type",
                F.col("data_source_format").alias("format"), "last_altered")
            .orderBy("table_schema", "table_name"))


def _delta_fqns(catalog=CATALOG, schemas=SCHEMAS):
    """FQNs só de tabelas Delta gerenciadas/externas (ignora views e não-Delta)."""
    inv = inventory(catalog, schemas).filter(
        (F.col("table_type").isin("MANAGED", "EXTERNAL")) & (F.col("format") == "DELTA"))
    return [r["fqn"] for r in inv.collect()]


# ------------------------- helpers por tabela -------------------------
def _detail(fqn):
    return spark.sql(f"DESCRIBE DETAIL {fqn}").first().asDict()

def _props(fqn):
    return {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {fqn}").collect()}

def _po_status(fqn):
    for r in spark.sql(f"DESCRIBE EXTENDED {fqn}").collect():
        if (r["col_name"] or "").strip() == "Predictive Optimization":
            return (r["data_type"] or r["comment"] or "").strip()
    return "?"

def _history_signals(fqn):
    h = spark.sql(f"DESCRIBE HISTORY {fqn}").select(
            "version", "timestamp", "operation", "operationMetrics").cache()
    try:
        num_commits = h.count()
        last = h.orderBy(F.col("version").desc()).first()
        last_opt = (h.filter(F.col("operation") == "OPTIMIZE")
                      .agg(F.max("timestamp")).first()[0])
        # linhas que entraram desde sempre (dentro da janela de histórico retida)
        churn = h.agg(
            F.sum(F.coalesce(F.col("operationMetrics")["numDeletionVectorsAdded"].cast("long"), F.lit(0))).alias("dv_added"),
            F.sum(F.coalesce(F.col("operationMetrics")["numDeletionVectorsRemoved"].cast("long"), F.lit(0))).alias("dv_removed"),
        ).first()
        return dict(
            num_commits=num_commits,
            last_op=last["operation"],
            last_op_ts=last["timestamp"],
            last_optimize_ts=last_opt,
            dv_pending=(churn["dv_added"] or 0) - (churn["dv_removed"] or 0),
        )
    finally:
        h.unpersist()


# ------------------------- 2) relatório consolidado -------------------------
def health_report(catalog=CATALOG, schemas=SCHEMAS):
    """Uma linha por tabela Delta, com físico + config + churn + flags."""
    rows = []
    for fqn in _delta_fqns(catalog, schemas):
        try:
            d = _detail(fqn)
            p = _props(fqn)
            hs = _history_signals(fqn)
            nf = d.get("numFiles") or 0
            size = d.get("sizeInBytes") or 0
            size_mb = round(size / 1024 / 1024, 1)
            avg_mb = round(size / nf / 1024 / 1024, 2) if nf else None
            part = d.get("partitionColumns") or []
            clus = d.get("clusteringColumns") or []

            # ---- flags de triagem ----
            flags = []
            if nf >= MIN_FILES_FLAG and avg_mb is not None and avg_mb < SMALL_FILE_MB:
                flags.append(f"SMALL_FILES({nf}x~{avg_mb}MB)")
            if size_mb >= BIG_TABLE_MB and not part and not clus:
                flags.append("SEM_LAYOUT")
            if hs["dv_pending"] and hs["dv_pending"] > 0:
                flags.append(f"DV_PENDENTE({hs['dv_pending']})")
            if hs["last_optimize_ts"] is None and nf >= MIN_FILES_FLAG:
                flags.append("NUNCA_OTIMIZADA")
            if part:
                flags.append("PARTICIONADA(avaliar->clustering)")

            rows.append(Row(
                fqn=fqn, size_MB=size_mb, numFiles=nf, avg_file_MB=avg_mb,
                partition=str(part), clustering=str(clus),
                deletion_vectors=p.get("delta.enableDeletionVectors", "false"),
                cdf=p.get("delta.enableChangeDataFeed", "OFF"),
                predictive_opt=_po_status(fqn),
                log_retention=p.get("delta.logRetentionDuration", "30 days (default)"),
                file_retention=p.get("delta.deletedFileRetentionDuration", "7 days (default)"),
                last_op=hs["last_op"], last_op_ts=hs["last_op_ts"],
                last_optimize_ts=hs["last_optimize_ts"], commits=hs["num_commits"],
                flags=", ".join(flags) if flags else "OK",
            ))
        except Exception as e:
            rows.append(Row(fqn=fqn, size_MB=None, numFiles=None, avg_file_MB=None,
                            partition=None, clustering=None, deletion_vectors=None,
                            cdf=None, predictive_opt=None, log_retention=None,
                            file_retention=None, last_op=None, last_op_ts=None,
                            last_optimize_ts=None, commits=None,
                            flags="ERRO: " + str(e)[:120]))
    return spark.createDataFrame(rows)


# ------------------------- 3) checagens de governança (nível schema/catalogo) ----
def governance_overview(catalog=CATALOG):
    """PO e defaults no nível do catálogo e de cada schema."""
    out = []
    def po_of(obj, name):
        for r in spark.sql(f"DESCRIBE {obj} EXTENDED {name}").collect():
            key = r[0] if obj == "SCHEMA" else r["info_name"]
            val = r[1] if obj == "SCHEMA" else r["info_value"]
            if (key or "").strip() == "Predictive Optimization":
                return (val or "").strip()
        return "?"
    out.append(Row(level="CATALOG", name=catalog, predictive_opt=po_of("CATALOG", catalog)))
    schemas = [r["schema_name"] for r in
               spark.sql(f"SELECT schema_name FROM {catalog}.information_schema.schemata").collect()
               if r["schema_name"] not in SKIP_SCHEMAS]
    for s in schemas:
        try:
            out.append(Row(level="SCHEMA", name=f"{catalog}.{s}",
                           predictive_opt=po_of("SCHEMA", f"{catalog}.{s}")))
        except Exception as e:
            out.append(Row(level="SCHEMA", name=f"{catalog}.{s}", predictive_opt="ERRO:" + str(e)[:60]))
    return spark.createDataFrame(out)


# =============================================================================
# EXECUÇÃO  (descomente / ajuste no notebook)
# =============================================================================
if __name__ == "__main__" or True:
    print(">>> Inventário")
    display(inventory())

    print(">>> Governança (Predictive Optimization por catálogo/schema)")
    display(governance_overview())

    print(">>> Saúde das tabelas Delta  (olhe a coluna 'flags')")
    rep = health_report()          # para todo o catálogo; ou health_report(schemas=["estudos"])
    display(rep.orderBy(F.col("size_MB").desc_nulls_last()))

    print(">>> Só o que precisa de atenção")
    display(rep.filter(F.col("flags") != "OK"))
