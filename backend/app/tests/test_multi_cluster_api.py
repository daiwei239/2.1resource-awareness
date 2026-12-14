from __future__ import annotations

import unittest

try:
    from fastapi import HTTPException, Response

    import multi.api as api_module
except ModuleNotFoundError:
    HTTPException = None
    Response = None
    api_module = None


class FakeMultiClusterService:
    def __init__(self, result: dict) -> None:
        self.result = result

    def latest_all(self) -> dict:
        return self.result


@unittest.skipIf(api_module is None, "FastAPI is not installed")
class MultiClusterApiTest(unittest.TestCase):
    def test_endpoint_returns_partial_result_and_headers(self) -> None:
        result = {
            "generated_time": "2026-07-22T00:00:00Z",
            "default_cluster_id": "C-AI-01",
            "cluster_count": 2,
            "available_cluster_count": 1,
            "clusters": [
                {"cluster_id": "C-AI-01", "status": "ready"},
                {"cluster_id": "C-AI-02", "status": "unavailable"},
            ],
            "errors": [{"cluster_id": "C-AI-02", "error": "warming up"}],
        }
        original = api_module.multi_cluster_service
        api_module.multi_cluster_service = FakeMultiClusterService(result)
        try:
            response = Response()
            actual = api_module.get_latest_multi_cluster_snapshots(response)
        finally:
            api_module.multi_cluster_service = original

        self.assertIs(result, actual)
        self.assertEqual("2", response.headers["X-Cluster-Count"])
        self.assertEqual(
            "1",
            response.headers["X-Available-Cluster-Count"],
        )
        self.assertEqual("no-store", response.headers["Cache-Control"])

    def test_endpoint_returns_503_only_when_all_clusters_unavailable(self) -> None:
        result = {
            "generated_time": "2026-07-22T00:00:00Z",
            "default_cluster_id": "C-AI-01",
            "cluster_count": 1,
            "available_cluster_count": 0,
            "clusters": [
                {"cluster_id": "C-AI-01", "status": "unavailable"}
            ],
            "errors": [{"cluster_id": "C-AI-01", "error": "warming up"}],
        }
        original = api_module.multi_cluster_service
        api_module.multi_cluster_service = FakeMultiClusterService(result)
        try:
            with self.assertRaises(HTTPException) as raised:
                api_module.get_latest_multi_cluster_snapshots(Response())
        finally:
            api_module.multi_cluster_service = original

        self.assertEqual(503, raised.exception.status_code)


if __name__ == "__main__":
    unittest.main()
