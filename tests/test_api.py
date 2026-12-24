import pytest
from datetime import datetime, timezone, timedelta


def job_payload(**overrides):

    payload = {
        "name": "generate_report",
        "run_at": (
            datetime.now(timezone.utc)
            + timedelta(hours=1)
        ).isoformat(),
        "recurring": False,
        "max_retries": 0
    }

    payload.update(overrides)

    return payload


def test_create_job(client):

    response = client.post(
        "/jobs",
        json=job_payload()
    )

    assert response.status_code == 200

    job = response.json()["job"]

    assert job["name"] == "generate_report"
    assert job["status"] == "SCHEDULED"

    job_id = job["id"]

    response = client.get(f"/jobs/{job_id}")

    assert response.status_code == 200
    assert response.json()["job"]["id"] == job_id


def test_job_not_found(client):

    response = client.get("/jobs/999999")

    assert response.status_code == 404


@pytest.mark.parametrize(
    "changes",
    [
        {"max_retries": -1},
        {"max_retries": 11},
        {"recurring": True},
        {"run_at": "2026-12-22T10:00:00"}
    ]
)
def test_invalid_job(client, changes):

    response = client.post(
        "/jobs",
        json=job_payload(**changes)
    )

    assert response.status_code == 422


def test_unknown_task(client):

    response = client.post(
        "/jobs",
        json=job_payload(name="invalid_task")
    )

    assert response.status_code == 400


def test_job_lifecycle(client):

    response = client.post(
        "/jobs",
        json=job_payload()
    )

    assert response.status_code == 200

    job_id = response.json()["job"]["id"]

    # Pause the job
    response = client.put(
        f"/jobs/{job_id}/pause"
    )

    assert response.status_code == 200
    assert response.json()["job"]["status"] == "PAUSED"

    # Resume the job
    response = client.put(
        f"/jobs/{job_id}/resume"
    )

    assert response.status_code == 200
    assert response.json()["job"]["status"] == "SCHEDULED"

    # Update the job
    response = client.put(
        f"/jobs/{job_id}",
        json=job_payload(max_retries=2)
    )

    assert response.status_code == 200
    assert response.json()["job"]["max_retries"] == 2

    # Delete the job
    response = client.delete(f"/jobs/{job_id}")

    assert response.status_code == 200

    response = client.get(f"/jobs/{job_id}")

    assert response.status_code == 404


def test_pagination(client):

    for _ in range(2):

        response = client.post(
            "/jobs",
            json=job_payload()
        )

        assert response.status_code == 200

    response = client.get(
        "/jobs?skip=1&limit=1"
    )

    assert response.status_code == 200

    data = response.json()

    assert data["total_jobs"] == 2
    assert len(data["jobs"]) == 1
    assert data["jobs"][0]["id"] == 2