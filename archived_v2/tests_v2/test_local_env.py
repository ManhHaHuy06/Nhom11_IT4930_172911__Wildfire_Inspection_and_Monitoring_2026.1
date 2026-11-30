import unittest

from cryptography.fernet import Fernet

from scripts.generate_local_env import render_environment


class LocalEnvironmentTests(unittest.TestCase):
    def test_generated_environment_has_valid_secret_formats(self):
        template = "\n".join([
            "V2_MINIO_ROOT_USER=CHANGE_ME",
            "V2_MINIO_ROOT_PASSWORD=CHANGE_ME",
            "V2_MINIO_BOOTSTRAP_ACCESS_KEY=CHANGE_ME",
            "V2_MINIO_BOOTSTRAP_SECRET_KEY=CHANGE_ME",
            "V2_MINIO_RUNTIME_ACCESS_KEY=CHANGE_ME",
            "V2_MINIO_RUNTIME_SECRET_KEY=CHANGE_ME",
            "V2_AIRFLOW_DB_USER=CHANGE_ME",
            "V2_AIRFLOW_DB_PASSWORD=CHANGE_ME",
            "V2_AIRFLOW_DB_NAME=CHANGE_ME",
            "V2_AIRFLOW_FERNET_KEY=CHANGE_ME",
            "V2_AIRFLOW_WEBSERVER_SECRET_KEY=CHANGE_ME",
        ])
        rendered = render_environment(template)
        values = dict(line.split("=", 1) for line in rendered.splitlines())
        self.assertLessEqual(len(values["V2_MINIO_ROOT_USER"]), 20)
        self.assertLessEqual(len(values["V2_MINIO_BOOTSTRAP_ACCESS_KEY"]), 20)
        self.assertLessEqual(len(values["V2_MINIO_RUNTIME_ACCESS_KEY"]), 20)
        self.assertEqual(len(Fernet(values["V2_AIRFLOW_FERNET_KEY"].encode()).encrypt(b"ok")) > 0, True)
        self.assertNotIn("CHANGE_ME", rendered)


if __name__ == "__main__":
    unittest.main()
