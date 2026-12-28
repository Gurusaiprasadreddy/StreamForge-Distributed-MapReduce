"""The API, without any workers."""
import pytest
from fastapi.testclient import TestClient

from streamforge import api
from streamforge.jobs import JOBS, run_map

client = TestClient(api.app)


def post_trace(**kw):
    return client.post("/api/trace", json={"job": "wordcount", "text": "the cat\nthe dog the", **kw})


def test_pages_are_served():
    assert "StreamForge" in client.get("/").text
    for name in ("style.css", "live.js", "algorithms.js", "simulator.js"):
        assert client.get(f"/static/{name}").status_code == 200


@pytest.mark.parametrize("per_task,parts", [(1, 1), (1, 3), (2, 6)])
def test_trace_equals_a_sequential_run(per_task, parts):
    d = post_trace(lines_per_task=per_task, partitions=parts).json()
    result = {row["key"]: row["result"] for rows in d["reducers"] for row in rows}
    assert result == run_map(JOBS["wordcount"], ["the cat", "the dog the"])
    assert all(d["crc"][k] % parts == p for k, p in d["partition"].items())


def test_trace_rejects_bad_input():
    assert post_trace(text=" \n").status_code == 422
    assert post_trace(job="nope").status_code == 422
    assert post_trace(job="factors", text="9" * 30).status_code == 422


def test_results_keep_bytes_and_hits_apart(store):
    job = store.submit("weblog", {"type": "generator"}, partitions=1)
    store.r.hset(f"sf:j:{job}:res:0", mapping={"bytes /": 90000, "hits /": 3, "status 200": 3})
    d = client.get(f"/api/jobs/{job}/results").json()
    assert [(g["name"], g["rows"]) for g in d["groups"]] == [
        ("bytes", [{"key": "/", "value": 90000}]), ("hits", [{"key": "/", "value": 3}]),
        ("status", [{"key": "200", "value": 3}])]


def test_submit_refuses_files_outside_the_data_folder(store):
    body = {"job": "wordcount", "source": {"type": "file", "path": "../README.md"}}
    assert client.post("/api/jobs", json=body).status_code == 422
