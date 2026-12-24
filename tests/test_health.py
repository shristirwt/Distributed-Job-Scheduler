from fastapi.testclient import TestClient
from app.main import app

client = TestClient(app)


def test_health(client):

    response = client.get("/health")

    assert response.status_code == 200

    data = response.json()

    assert data["application"] == "running"
    assert data["database"] == "running"