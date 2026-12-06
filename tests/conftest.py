"""
Pytest configuration and isolated test database fixture setup.
Ensures tests run against a dedicated disposable *_test database and never
touch development or production databases.
"""

import os
import tempfile

# Force isolated disposable test SQLite DB unless caller explicitly provides a *_test DATABASE_URL
_existing_db_url = os.getenv("DATABASE_URL", "")
if not _existing_db_url or "_test" not in _existing_db_url.lower():
    _test_db_path = os.path.join(tempfile.gettempdir(), "ledgersync_pytest_test.db").replace("\\", "/")
    os.environ["DATABASE_URL"] = f"sqlite:///{_test_db_path}"

os.environ["ALLOW_TEST_DB_RESET"] = "true"
