"""Étape 3 : Exploration et audit qualité du dataset CIC-IDS-2017 avec PySpark."""

import json
import sys
from pathlib import Path
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.spark_utils import DATA_PROCESSED_DIR, DATA_RAW_DIR, OUTPUTS_DIR, create_spark_session


def get_clean_columns_from_csv(csv_path: Path) -> list[str]:
    """Lit l'en-tête d'un CSV, supprime les espaces et déduplique les noms."""
    with csv_path.open("r", encoding="utf-8", errors="replace") as f:
        raw_cols = f.readline().strip().split(",")

    seen: dict[str, int] = {}
    clean_cols: list[str] = []
    for col in raw_cols:
        name = col.strip()
        if name in seen:
            seen[name] += 1
            clean_cols.append(f"{name}_dup_{seen[name]}")
        else:
            seen[name] = 0
            clean_cols.append(name)
    return clean_cols


def load_and_parse_csvs(spark) -> DataFrame:
    """Charge les 8 CSV bruts, nettoie les noms et caste les features en DoubleType."""
    csv_files = sorted(DATA_RAW_DIR.glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"Aucun fichier CSV trouvé dans {DATA_RAW_DIR}")

    clean_cols = get_clean_columns_from_csv(csv_files[0])
    schema = StructType(
        [
            StructField(c, StringType() if c == "Label" else DoubleType(), True)
            for c in clean_cols
        ]
    )

    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv([str(p) for p in csv_files])
    )
    df = df.withColumn("Label", F.trim(F.col("Label"))).filter(F.col("Label").isNotNull())
    return df


def run_eda() -> dict:
    """Exécute l'audit complet du dataset et sauvegarde le rapport dans outputs/."""
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    spark = create_spark_session("CIC-IDS-2017-EDA", driver_memory="4g")

    try:
        parquet_path = DATA_PROCESSED_DIR / "cicids2017_parsed.parquet"
        if not parquet_path.exists() or "--rebuild" in sys.argv:
            print("Chargement des CSV bruts et conversion en Parquet...", flush=True)
            df_parsed = load_and_parse_csvs(spark)
            df_parsed.write.mode("overwrite").parquet(str(parquet_path))
        else:
            print(f"Lecture du Parquet existant : {parquet_path}", flush=True)

        df = spark.read.parquet(str(parquet_path))
        total_rows = df.count()
        total_cols = len(df.columns)
        print(f"Total lignes valides : {total_rows:,} | Colonnes : {total_cols}", flush=True)

        # Vérification colonne dupliquée Fwd Header Length
        dup_identical = None
        if "Fwd Header Length" in df.columns and "Fwd Header Length_dup_1" in df.columns:
            diff_count = df.filter(
                ~F.col("Fwd Header Length").eqNullSafe(F.col("Fwd Header Length_dup_1"))
            ).count()
            dup_identical = diff_count == 0
            print(f"Fwd Header Length == Fwd Header Length_dup_1 : {dup_identical} (diffs={diff_count})", flush=True)

        # Distribution des labels
        label_rows = (
            df.groupBy("Label")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
        label_counts = {row["Label"]: int(row["count"]) for row in label_rows}
        benign_count = label_counts.get("BENIGN", 0)
        attack_count = total_rows - benign_count
        print("\nDistribution des classes :", flush=True)
        for lbl, cnt in label_counts.items():
            print(f"  {lbl:<35} {cnt:>10,} ({cnt / total_rows * 100:6.2f}%)", flush=True)
        print(
            f"\nBinaire -> BENIGN (0): {benign_count:,} ({benign_count / total_rows * 100:.2f}%) | "
            f"ATTACK (1): {attack_count:,} ({attack_count / total_rows * 100:.2f}%)",
            flush=True,
        )

        # Audit NULL / NaN / Infinity et colonnes constantes / négatives
        feature_cols = [c for c in df.columns if c != "Label"]
        agg_exprs = []
        for c in feature_cols:
            col_ref = F.col(c)
            is_bad = (
                col_ref.isNull()
                | F.isnan(col_ref)
                | (col_ref == float("inf"))
                | (col_ref == float("-inf"))
            )
            agg_exprs.append(F.sum(F.when(is_bad, 1).otherwise(0)).alias(f"{c}__bad"))
            finite_col = F.when(~is_bad, col_ref)
            agg_exprs.append(F.min(finite_col).alias(f"{c}__min"))
            agg_exprs.append(F.max(finite_col).alias(f"{c}__max"))

        stats_row = df.agg(*agg_exprs).collect()[0].asDict()

        bad_value_cols = {}
        constant_cols = []
        negative_cols = {}
        for c in feature_cols:
            bad_cnt = int(stats_row[f"{c}__bad"] or 0)
            c_min = stats_row[f"{c}__min"]
            c_max = stats_row[f"{c}__max"]
            if bad_cnt > 0:
                bad_value_cols[c] = bad_cnt
            if c_min is not None and c_max is not None and c_min == c_max:
                constant_cols.append(c)
            if c_min is not None and c_min < 0:
                negative_cols[c] = float(c_min)

        print(f"\nColonnes avec NULL/NaN/Inf ({len(bad_value_cols)}) : {bad_value_cols}", flush=True)
        print(f"Colonnes constantes ({len(constant_cols)}) : {constant_cols}", flush=True)
        print(f"Colonnes avec valeurs négatives ({len(negative_cols)}) : {list(negative_cols.keys())}", flush=True)

        # Lignes dupliquées exactes (via hash 64-bit pour éviter un shuffle de 79 colonnes)
        distinct_rows = df.select(F.xxhash64(*df.columns).alias("row_hash")).distinct().count()
        duplicate_rows = total_rows - distinct_rows
        print(
            f"\nLignes dupliquées estimées (xxhash64) : {duplicate_rows:,} ({duplicate_rows / total_rows * 100:.2f}%)",
            flush=True,
        )

        summary = {
            "total_rows": total_rows,
            "total_columns": total_cols,
            "fwd_header_length_dup_identical": dup_identical,
            "binary_counts": {
                "BENIGN_0": benign_count,
                "ATTACK_1": attack_count,
            },
            "label_counts": label_counts,
            "bad_value_columns": bad_value_cols,
            "constant_columns": constant_cols,
            "negative_min_columns": negative_cols,
            "duplicate_rows": duplicate_rows,
            "distinct_rows": distinct_rows,
        }

        out_json = OUTPUTS_DIR / "eda_summary.json"
        out_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"\nRésumé EDA sauvegardé dans {out_json}", flush=True)
        return summary
    finally:
        spark.stop()


if __name__ == "__main__":
    run_eda()
