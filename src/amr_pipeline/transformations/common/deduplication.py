from pyspark.sql import DataFrame


def remove_exact_duplicates(
    source: DataFrame,
) -> tuple[DataFrame, int, int]:
    """Remove full-row exact duplicates from a source DataFrame."""
    input_rows = source.count()

    deduplicated = source.dropDuplicates()

    deduplicated_rows = deduplicated.count()
    duplicate_rows_removed = input_rows - deduplicated_rows

    return deduplicated, input_rows, duplicate_rows_removed