"""Étape 3 & 4 : Prétraitement sans fuite de données et feature engineering réseau (CIC-IDS-2017)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

ENGINEERED_FEATURES = [
    "Total_Packets",
    "Total_Bytes",
    "Fwd_Bwd_Packet_Ratio",
    "Fwd_Bwd_Byte_Ratio",
    "Bytes_Per_Packet",
    "SYN_ACK_Ratio",
    "Is_Well_Known_Port",
    "Log_Flow_Duration",
]

DUPLICATE_RAW_COLS = ["Fwd Header Length_dup_1", "Fwd Header Length.1"]


def clean_column_names(df: DataFrame) -> DataFrame:
    """Nettoie les espaces des noms de colonnes et déduplique les noms identiques."""
    seen: dict[str, int] = {}
    new_cols: list[str] = []
    for col in df.columns:
        name = col.strip()
        if name in seen:
            seen[name] += 1
            new_cols.append(f"{name}_dup_{seen[name]}")
        else:
            seen[name] = 0
            new_cols.append(name)
    return df.toDF(*new_cols)


def apply_stateless_preprocessing(df: DataFrame, include_label: bool = True) -> DataFrame:
    """
    Applique uniquement des transformations déterministes ligne par ligne (zéro fuite de données) :
    - suppression de la colonne dupliquée Fwd Header Length_dup_1 / Fwd Header Length.1
    - conversion des features en DoubleType et remplacement de NaN/Inf/-Inf par NULL
    - ajout de features réseau métier (ratios, débit, ports système, log durée)
    - création de la cible binaire label (BENIGN -> 0.0, ATTACK -> 1.0) si include_label=True
    """
    df_out = df
    for dup_col in DUPLICATE_RAW_COLS:
        if dup_col in df_out.columns:
            df_out = df_out.drop(dup_col)

    raw_feature_cols = [c for c in df_out.columns if c != "Label"]

    # Cast en DoubleType et neutralisation des NaN / +Inf / -Inf -> NULL
    select_exprs = []
    for c in raw_feature_cols:
        col_d = F.col(f"`{c}`").cast(DoubleType())
        clean_col = F.when(
            col_d.isNull()
            | F.isnan(col_d)
            | (col_d == float("inf"))
            | (col_d == float("-inf")),
            F.lit(None).cast(DoubleType()),
        ).otherwise(col_d)
        select_exprs.append(clean_col.alias(c))

    if include_label and "Label" in df_out.columns:
        label_col = F.when(F.trim(F.col("`Label`")) == "BENIGN", 0.0).otherwise(1.0).alias("label")
        select_exprs.append(label_col)

    df_out = df_out.select(*select_exprs)

    # Feature engineering réseau (stateless)
    total_packets = F.coalesce(F.col("Total Fwd Packets"), F.lit(0.0)) + F.coalesce(
        F.col("Total Backward Packets"), F.lit(0.0)
    )
    total_bytes = F.coalesce(F.col("Total Length of Fwd Packets"), F.lit(0.0)) + F.coalesce(
        F.col("Total Length of Bwd Packets"), F.lit(0.0)
    )

    df_out = (
        df_out.withColumn("Total_Packets", total_packets)
        .withColumn("Total_Bytes", total_bytes)
        .withColumn(
            "Fwd_Bwd_Packet_Ratio",
            (F.coalesce(F.col("Total Fwd Packets"), F.lit(0.0)) + F.lit(1.0))
            / (F.coalesce(F.col("Total Backward Packets"), F.lit(0.0)) + F.lit(1.0)),
        )
        .withColumn(
            "Fwd_Bwd_Byte_Ratio",
            (F.coalesce(F.col("Total Length of Fwd Packets"), F.lit(0.0)) + F.lit(1.0))
            / (F.coalesce(F.col("Total Length of Bwd Packets"), F.lit(0.0)) + F.lit(1.0)),
        )
        .withColumn(
            "Bytes_Per_Packet",
            total_bytes / (total_packets + F.lit(1.0)),
        )
        .withColumn(
            "SYN_ACK_Ratio",
            (F.coalesce(F.col("SYN Flag Count"), F.lit(0.0)) + F.lit(1.0))
            / (F.coalesce(F.col("ACK Flag Count"), F.lit(0.0)) + F.lit(1.0)),
        )
        .withColumn(
            "Is_Well_Known_Port",
            F.when(F.col("Destination Port") <= 1023.0, 1.0).otherwise(0.0),
        )
        .withColumn(
            "Log_Flow_Duration",
            F.log1p(F.greatest(F.coalesce(F.col("Flow Duration"), F.lit(0.0)), F.lit(0.0))),
        )
    )
    return df_out


def find_constant_columns(train_df: DataFrame, feature_cols: list[str]) -> list[str]:
    """Identifie les colonnes constantes UNIQUEMENT sur le jeu d'entraînement (sans fuite)."""
    agg_exprs = []
    for c in feature_cols:
        agg_exprs.append(F.min(F.col(c)).alias(f"{c}__min"))
        agg_exprs.append(F.max(F.col(c)).alias(f"{c}__max"))

    stats = train_df.agg(*agg_exprs).collect()[0].asDict()
    constant_cols = []
    for c in feature_cols:
        c_min = stats[f"{c}__min"]
        c_max = stats[f"{c}__max"]
        if c_min is None or c_max is None or c_min == c_max:
            constant_cols.append(c)
    return constant_cols


def stratified_train_test_split(
    df: DataFrame, train_ratio: float = 0.8, seed: int = 42
) -> tuple[DataFrame, DataFrame]:
    """Découpe train/test de manière stratifiée sur la colonne binaire `label`."""
    df_0 = df.filter(F.col("label") == 0.0)
    df_1 = df.filter(F.col("label") == 1.0)

    train_0, test_0 = df_0.randomSplit([train_ratio, 1.0 - train_ratio], seed=seed)
    train_1, test_1 = df_1.randomSplit([train_ratio, 1.0 - train_ratio], seed=seed)

    train_df = train_0.unionByName(train_1)
    test_df = test_0.unionByName(test_1)
    return train_df, test_df


def add_class_weights(train_df: DataFrame) -> tuple[DataFrame, dict[str, float]]:
    """Calcule des poids de classes inverses sur train_df pour compenser le déséquilibre."""
    counts = {
        row["label"]: int(row["count"])
        for row in train_df.groupBy("label").count().collect()
    }
    n_total = sum(counts.values())
    n_classes = len(counts)
    weights = {
        lbl: n_total / (n_classes * cnt) for lbl, cnt in counts.items()
    }
    w0 = weights.get(0.0, 1.0)
    w1 = weights.get(1.0, 1.0)
    weighted_df = train_df.withColumn(
        "classWeight", F.when(F.col("label") == 1.0, F.lit(w1)).otherwise(F.lit(w0))
    )
    return weighted_df, {"weight_0": w0, "weight_1": w1}
