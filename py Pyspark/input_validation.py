import csv
import os
from pathlib import Path
from typing import Iterable, List, Optional


class InputValidationError(ValueError):
    """Raised when a pipeline input file fails pre-flight validation."""


def _display_name(file_path: Path) -> str:
    """Return only the file name so error messages do not expose internal paths."""
    return file_path.name or "input file"


def validate_csv_input(
    file_path: str,
    required_columns: Optional[Iterable[str]] = None,
) -> Path:
    """Validate that a local CSV input file exists, is readable, non-empty, and well-formed.

    Args:
        file_path: Path to the input CSV file.
        required_columns: Optional column names that must appear in the CSV header.

    Returns:
        Resolved Path object for the validated CSV file.

    Raises:
        InputValidationError: With a sanitized, user-friendly message on any validation failure.
    """
    if not isinstance(file_path, (str, os.PathLike)) or not str(file_path).strip():
        raise InputValidationError("Input CSV file path must be a non-empty string.")

    path = Path(file_path)
    name = _display_name(path)

    parent = path.parent
    if str(parent) and not parent.exists():
        raise InputValidationError(
            f"Input directory for '{name}' does not exist or is inaccessible."
        )
    if str(parent) and not parent.is_dir():
        raise InputValidationError(
            f"Input parent location for '{name}' is not a directory."
        )

    try:
        exists = path.exists()
        is_file = path.is_file()
    except OSError as exc:
        raise InputValidationError(
            f"Input CSV file '{name}' cannot be accessed."
        ) from exc

    if not exists:
        raise InputValidationError(f"Input CSV file '{name}' was not found.")
    if not is_file:
        raise InputValidationError(f"Input path for '{name}' is not a regular file.")

    try:
        file_size = path.stat().st_size
    except OSError as exc:
        raise InputValidationError(
            f"Input CSV file '{name}' cannot be accessed."
        ) from exc

    if file_size == 0:
        raise InputValidationError(f"Input CSV file '{name}' is empty.")

    try:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.reader(handle, strict=True)
            header = _read_header(reader, name)
            _validate_required_columns(header, required_columns, name)
            _validate_data_rows(reader, name)
    except InputValidationError:
        raise
    except (PermissionError, OSError) as exc:
        raise InputValidationError(
            f"Input CSV file '{name}' is not accessible."
        ) from exc
    except UnicodeDecodeError as exc:
        raise InputValidationError(
            f"Input CSV file '{name}' is not valid UTF-8 text."
        ) from exc
    except csv.Error as exc:
        raise InputValidationError(
            f"Input CSV file '{name}' has invalid CSV formatting."
        ) from exc

    return path


def _read_header(reader: "csv._reader", name: str) -> List[str]:
    """Read and validate the CSV header row."""
    for row in reader:
        if any("\x00" in cell for cell in row):
            raise InputValidationError(
                f"Input CSV file '{name}' has invalid CSV formatting."
            )
        if any(cell.strip() for cell in row):
            columns = [cell.strip() for cell in row]
            if any(not col for col in columns):
                raise InputValidationError(
                    f"Input CSV file '{name}' contains an empty column name in its header."
                )
            return columns
    raise InputValidationError(f"Input CSV file '{name}' is empty.")


def _validate_required_columns(
    header: List[str],
    required_columns: Optional[Iterable[str]],
    name: str,
) -> None:
    """Ensure all schema-dependent columns are present in the CSV header."""
    if not required_columns:
        return
    header_set = set(header)
    missing = [col for col in required_columns if col not in header_set]
    if missing:
        missing_list = ", ".join(missing)
        raise InputValidationError(
            f"Input CSV file '{name}' is missing required column(s): {missing_list}."
        )


def _validate_data_rows(reader: "csv._reader", name: str) -> None:
    """Scan CSV rows to verify formatting and ensure at least one data row exists."""
    has_data = False
    for row in reader:
        if any("\x00" in cell for cell in row):
            raise InputValidationError(
                f"Input CSV file '{name}' has invalid CSV formatting."
            )
        if any(cell.strip() for cell in row):
            has_data = True
    if not has_data:
        raise InputValidationError(
            f"Input CSV file '{name}' does not contain any data rows."
        )
