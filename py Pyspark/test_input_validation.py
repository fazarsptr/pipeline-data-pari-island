import importlib
import io
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

from input_validation import InputValidationError, validate_csv_input


class ValidateCsvInputTests(unittest.TestCase):
    def test_empty_path_string_raises(self):
        with self.assertRaises(InputValidationError):
            validate_csv_input("   ")

    def test_missing_directory_does_not_leak_full_path(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            missing_dir = Path(tmpdir) / "secret_parent_dir"
            target = missing_dir / "master_sample.csv"

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            msg = str(ctx.exception)
            self.assertIn("master_sample.csv", msg)
            self.assertNotIn("secret_parent_dir", msg)
            self.assertNotIn(str(tmpdir), msg)

    def test_missing_file_in_existing_directory(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "missing.csv"

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            msg = str(ctx.exception)
            self.assertIn("missing.csv", msg)
            self.assertIn("not found", msg)
            self.assertNotIn(str(tmpdir), msg)

    def test_directory_path_rejected_as_not_regular_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            folder = Path(tmpdir) / "folder.csv"
            folder.mkdir()

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(folder))

            self.assertIn("not a regular file", str(ctx.exception))

    def test_permission_error_is_handled_cleanly(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "restricted.csv"
            target.write_text("id_aktivitas,nama\nA1,Test\n", encoding="utf-8")

            with mock.patch.object(Path, "open", side_effect=PermissionError("denied")):
                with self.assertRaises(InputValidationError) as ctx:
                    validate_csv_input(str(target), required_columns=("id_aktivitas",))

            self.assertIn("not accessible", str(ctx.exception))
            self.assertNotIn(str(tmpdir), str(ctx.exception))

    def test_zero_byte_file_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "empty.csv"
            target.write_bytes(b"")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            self.assertIn("empty", str(ctx.exception))

    def test_whitespace_only_file_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "whitespace.csv"
            target.write_text("\n   \n\t\n", encoding="utf-8")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            self.assertIn("empty", str(ctx.exception))

    def test_header_only_csv_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "header_only.csv"
            target.write_text("id_aktivitas,nama_aktivitas\n", encoding="utf-8")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target), required_columns=("id_aktivitas",))

            self.assertIn("does not contain any data rows", str(ctx.exception))

    def test_empty_header_column_name_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "bad_header.csv"
            target.write_text("id_aktivitas,,nama\nA1,x,y\n", encoding="utf-8")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            self.assertIn("empty column name", str(ctx.exception))

    def test_invalid_utf8_file_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "binary.csv"
            target.write_bytes(b"\xff\xfe\x00\x80\x81")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target))

            self.assertIn("valid UTF-8", str(ctx.exception))

    def test_nul_byte_csv_error_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "corrupt.csv"
            target.write_bytes(b"id_aktivitas,nama\nA1,bad\x00value\n")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target), required_columns=("id_aktivitas",))

            self.assertIn("invalid CSV formatting", str(ctx.exception))

    def test_malformed_quoting_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "bad_quotes.csv"
            target.write_text('id_aktivitas,nama\nA1,"unclosed\n', encoding="utf-8")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(str(target), required_columns=("id_aktivitas",))

            self.assertIn("invalid CSV formatting", str(ctx.exception))

    def test_missing_required_columns_rejected(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "wrong_schema.csv"
            target.write_text("id_lain,nama\n1,Sample\n", encoding="utf-8")

            with self.assertRaises(InputValidationError) as ctx:
                validate_csv_input(
                    str(target),
                    required_columns=("id_pembayaran", "deskripsi"),
                )

            msg = str(ctx.exception)
            self.assertIn("id_pembayaran", msg)
            self.assertIn("deskripsi", msg)

    def test_valid_csv_with_bom_passes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "valid.csv"
            target.write_text(
                "\ufeffid_wisatawan,kategori\nIDW1,Keluarga\n",
                encoding="utf-8",
            )

            result = validate_csv_input(
                str(target),
                required_columns=("id_wisatawan",),
            )
            self.assertEqual(result, target)


class JoinScriptPreFlightTests(unittest.TestCase):
    def _import_with_stub_pyspark(self, module_name: str):
        fake_pyspark = types.ModuleType("pyspark")
        fake_sql = types.ModuleType("pyspark.sql")
        mock_spark_session = mock.MagicMock()
        fake_sql.SparkSession = mock_spark_session
        fake_pyspark.sql = fake_sql

        with mock.patch.dict(
            sys.modules,
            {"pyspark": fake_pyspark, "pyspark.sql": fake_sql},
        ):
            if module_name in sys.modules:
                del sys.modules[module_name]
            module = importlib.import_module(module_name)
        return module, mock_spark_session

    def test_join_scripts_exit_cleanly_before_spark_on_missing_input(self):
        cases = [
            ("join_aw", "master_aktivitas_wisata.csv"),
            ("join_rw", "master_profil_wisatawan.csv"),
            ("join_rw_sec", "master_jenis_pembayaran.csv"),
        ]
        for module_name, expected_filename in cases:
            with self.subTest(module=module_name):
                module, mock_spark = self._import_with_stub_pyspark(module_name)
                stderr_buf = io.StringIO()
                with mock.patch.object(
                    module,
                    "validate_csv_input",
                    side_effect=InputValidationError(
                        f"Input CSV file '{expected_filename}' was not found."
                    ),
                ):
                    with mock.patch("sys.stderr", stderr_buf):
                        with self.assertRaises(SystemExit) as exit_ctx:
                            module.main()

                self.assertEqual(exit_ctx.exception.code, 1)
                self.assertIn(expected_filename, stderr_buf.getvalue())
                mock_spark.builder.appName.assert_not_called()


if __name__ == "__main__":
    unittest.main()
