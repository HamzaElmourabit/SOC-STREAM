"""Leakage-safe feature engineering and stratified CIC-IDS-2017 splitting."""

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
PASSTHROUGH_COLUMNS = {"event_id"}


def clean_column_names(dataframe: DataFrame) -> DataFrame:
    """Trim names and deterministically disambiguate duplicate CSV headers."""
    seen: dict[str, int] = {}
    names = []
    for column in dataframe.columns:
        name = column.strip()
        if name in seen:
            seen[name] += 1
            names.append(f"{name}_dup_{seen[name]}")
        else:
            seen[name] = 0
            names.append(name)
    return dataframe.toDF(*names)


def apply_stateless_preprocessing(
    dataframe: DataFrame,
    include_label: bool = True,
) -> DataFrame:
    """Clean finite numeric inputs and derive network features row by row."""
    result = dataframe
    for column in DUPLICATE_RAW_COLS:
        if column in result.columns:
            result = result.drop(column)

    expressions = []
    for column in (
        name
        for name in result.columns
        if name != "Label" and name not in PASSTHROUGH_COLUMNS
    ):
        value = F.col(f"`{column}`").cast(DoubleType())
        clean = F.when(
            value.isNull()
            | F.isnan(value)
            | (value == float("inf"))
            | (value == float("-inf")),
            F.lit(None).cast(DoubleType()),
        ).otherwise(value)
        expressions.append(clean.alias(column))

    if include_label and "Label" in result.columns:
        expressions.append(
            F.when(F.upper(F.trim("Label")) == "BENIGN", 0.0)
            .otherwise(1.0)
            .alias("label")
        )

    expressions.extend(
        F.col(f"`{column}`")
        for column in PASSTHROUGH_COLUMNS
        if column in result.columns
    )
    result = result.select(*expressions)

    fwd_packets = F.coalesce(F.col("`Total Fwd Packets`"), F.lit(0.0))
    bwd_packets = F.coalesce(F.col("`Total Backward Packets`"), F.lit(0.0))
    fwd_bytes = F.coalesce(F.col("`Total Length of Fwd Packets`"), F.lit(0.0))
    bwd_bytes = F.coalesce(F.col("`Total Length of Bwd Packets`"), F.lit(0.0))
    total_packets = fwd_packets + bwd_packets
    total_bytes = fwd_bytes + bwd_bytes

    return (
        result.withColumn("Total_Packets", total_packets)
        .withColumn("Total_Bytes", total_bytes)
        .withColumn("Fwd_Bwd_Packet_Ratio", (fwd_packets + 1.0) / (bwd_packets + 1.0))
        .withColumn("Fwd_Bwd_Byte_Ratio", (fwd_bytes + 1.0) / (bwd_bytes + 1.0))
        .withColumn("Bytes_Per_Packet", total_bytes / (total_packets + 1.0))
        .withColumn(
            "SYN_ACK_Ratio",
            (F.coalesce(F.col("`SYN Flag Count`"), F.lit(0.0)) + 1.0)
            / (F.coalesce(F.col("`ACK Flag Count`"), F.lit(0.0)) + 1.0),
        )
        .withColumn(
            "Is_Well_Known_Port",
            F.when(F.col("`Destination Port`") <= 1023.0, 1.0).otherwise(0.0),
        )
        .withColumn(
            "Log_Flow_Duration",
            F.log1p(
                F.greatest(
                    F.coalesce(F.col("`Flow Duration`"), F.lit(0.0)),
                    F.lit(0.0),
                )
            ),
        )
    )


def find_constant_columns(train_df: DataFrame, feature_cols: list[str]) -> list[str]:
    """Identify constant features from the training split only."""
    expressions = []
    for column in feature_cols:
        quoted = F.col(f"`{column}`")
        expressions.extend(
            [F.min(quoted).alias(f"{column}__min"), F.max(quoted).alias(f"{column}__max")]
        )
    stats = train_df.agg(*expressions).collect()[0].asDict()
    return [
        column
        for column in feature_cols
        if stats[f"{column}__min"] is None
        or stats[f"{column}__min"] == stats[f"{column}__max"]
    ]


def stratified_train_test_split(
    dataframe: DataFrame,
    train_ratio: float = 0.8,
    seed: int = 42,
) -> tuple[DataFrame, DataFrame]:
    """Split each class independently so both labels appear in train and test."""
    train_parts = []
    test_parts = []
    for label in (0.0, 1.0):
        train, test = dataframe.filter(F.col("label") == label).randomSplit(
            [train_ratio, 1.0 - train_ratio],
            seed=seed,
        )
        train_parts.append(train)
        test_parts.append(test)
    train_df = train_parts[0].unionByName(train_parts[1])
    test_df = test_parts[0].unionByName(test_parts[1])
    return train_df, test_df


def add_class_weights(train_df: DataFrame) -> tuple[DataFrame, dict[str, float]]:
    """Calculate inverse-frequency class weights from training data only."""
    counts = {
        float(row["label"]): int(row["count"])
        for row in train_df.groupBy("label").count().collect()
    }
    if set(counts) != {0.0, 1.0}:
        raise ValueError(f"Le train doit contenir les deux classes; reçues: {counts}")
    total = sum(counts.values())
    weights = {label: total / (2.0 * count) for label, count in counts.items()}
    weighted = train_df.withColumn(
        "classWeight",
        F.when(F.col("label") == 1.0, F.lit(weights[1.0])).otherwise(
            F.lit(weights[0.0])
        ),
    )
    return weighted, {"weight_0": weights[0.0], "weight_1": weights[1.0]}
