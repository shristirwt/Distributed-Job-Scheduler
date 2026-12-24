import os
import pytest

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.engine import make_url
from fastapi.testclient import TestClient

load_dotenv()

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")

if not TEST_DATABASE_URL:
    raise RuntimeError(
        "TEST_DATABASE_URL is required"
    )

if make_url(TEST_DATABASE_URL).database != "job_scheduler_pytest":
    raise RuntimeError(
        "Tests must use job_scheduler_pytest database"
    )

os.environ["DATABASE_URL"] = TEST_DATABASE_URL

from app.database import engine, init_db
from app.main import app


@pytest.fixture(scope="session", autouse=True)
def initialize_test_database():

    with engine.connect() as connection:

        database_name = connection.execute(
            text("SELECT current_database()")
        ).scalar_one()

        assert database_name == "job_scheduler_pytest"

    init_db()

    yield

    engine.dispose()


@pytest.fixture(autouse=True)
def clean_database(initialize_test_database):

    with engine.begin() as connection:

        connection.execute(text("""
            TRUNCATE TABLE job_execution, jobs, workers
            RESTART IDENTITY
        """))

    yield


@pytest.fixture
def client():

    with TestClient(app) as test_client:

        yield test_client