import importlib
import io
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

from db_config import ConfigurationError, load_jdbc_config


class LoadJdbcConfigTests(unittest.TestCase):
    def test_missing_all_env_vars_raises_configuration_error(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ConfigurationError) as ctx:
                load_jdbc_config()

        msg = str(ctx.exception)
        self.assertIn("POSTGRES_JDBC_URL", msg)
        self.assertIn("POSTGRES_USER", msg)
        self.assertIn("POSTGRES_PASSWORD", msg)

    def test_whitespace_env_var_rejected(self):
        env = {
            "POSTGRES_JDBC_URL": "jdbc:postgresql://localhost:5432/test_db",
            "POSTGRES_USER": "   ",
            "POSTGRES_PASSWORD": "test-placeholder-password",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(ConfigurationError) as ctx:
                load_jdbc_config()

        self.assertIn("POSTGRES_USER", str(ctx.exception))
        self.assertNotIn("test-placeholder-password", str(ctx.exception))

    def test_loads_env_vars_with_default_driver(self):
        env = {
            "POSTGRES_JDBC_URL": "jdbc:postgresql://localhost:5432/test_db",
            "POSTGRES_USER": "test_user",
            "POSTGRES_PASSWORD": "test-placeholder-password",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            url, props = load_jdbc_config()

        self.assertEqual(url, "jdbc:postgresql://localhost:5432/test_db")
        self.assertEqual(
            props,
            {
                "user": "test_user",
                "password": "test-placeholder-password",
                "driver": "org.postgresql.Driver",
            },
        )

    def test_allows_overriding_driver(self):
        env = {
            "POSTGRES_JDBC_URL": "jdbc:postgresql://localhost:5432/test_db",
            "POSTGRES_USER": "test_user",
            "POSTGRES_PASSWORD": "test-placeholder-password",
            "POSTGRES_DRIVER": "custom.Driver",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            _, props = load_jdbc_config()

        self.assertEqual(props["driver"], "custom.Driver")


class JoinScriptConfigPreFlightTests(unittest.TestCase):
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

    def test_join_scripts_exit_cleanly_on_missing_db_env(self):
        for module_name in ("join_aw", "join_rw", "join_rw_sec"):
            with self.subTest(module=module_name):
                module, mock_spark = self._import_with_stub_pyspark(module_name)
                stderr_buf = io.StringIO()
                with mock.patch.dict(os.environ, {}, clear=True):
                    with mock.patch.object(
                        module,
                        "validate_csv_input",
                        return_value=Path("validated.csv"),
                    ):
                        with mock.patch("sys.stderr", stderr_buf):
                            with self.assertRaises(SystemExit) as exit_ctx:
                                module.main()

                self.assertEqual(exit_ctx.exception.code, 1)
                self.assertIn("Configuration error:", stderr_buf.getvalue())
                mock_spark.builder.appName.assert_not_called()


if __name__ == "__main__":
    unittest.main()
