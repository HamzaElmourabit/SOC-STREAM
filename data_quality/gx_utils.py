from pathlib import Path

import great_expectations as gx
import pandas as pd

from great_expectations.checkpoint import Checkpoint
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.core.validation_definition import ValidationDefinition


REPORT_COLUMNS = ("check", "column", "success", "unexpected_count")


def run_expectations(
    dataframe: pd.DataFrame,
    expectations: list,
    suite_name: str,
) -> tuple[list[dict], bool]:
    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_or_update_pandas(
        name=f"{suite_name}_datasource"
    )
    asset = datasource.add_dataframe_asset(name=f"{suite_name}_data")
    batch_definition = asset.add_batch_definition_whole_dataframe(
        name=f"{suite_name}_batch"
    )
    suite = ExpectationSuite(name=suite_name, expectations=expectations)
    context.suites.add(suite)

    validation = ValidationDefinition(
        name=f"{suite_name}_validation",
        data=batch_definition,
        suite=suite,
    )
    context.validation_definitions.add(validation)

    checkpoint = Checkpoint(
        name=f"{suite_name}_checkpoint",
        validation_definitions=[validation],
        result_format="SUMMARY",
    )
    context.checkpoints.add(checkpoint)
    checkpoint_result = checkpoint.run(
        batch_parameters={"dataframe": dataframe}
    )
    validation_result = next(iter(checkpoint_result.run_results.values()))

    report_rows = []
    for result in validation_result.results:
        kwargs = result.expectation_config.kwargs
        result_details = result.result or {}
        column = kwargs.get("column")
        if column is None and "column_list" in kwargs:
            column = ", ".join(kwargs["column_list"])
        if column is None and "column_A" in kwargs:
            column = f"{kwargs['column_A']}, {kwargs['column_B']}"

        report_rows.append(
            {
                "check": result.expectation_config.type,
                "column": column or "",
                "success": bool(result.success),
                "unexpected_count": result_details.get("unexpected_count", ""),
            }
        )

    return report_rows, bool(checkpoint_result.success)


def write_validation_report(
    report_rows: list[dict],
    report_path: Path,
) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(report_rows, columns=REPORT_COLUMNS).to_csv(
        report_path,
        index=False,
    )
