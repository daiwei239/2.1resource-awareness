from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import unittest
from unittest.mock import patch

from kubernetes import client
from isolated_exec import isolated_stream


class IsolatedExecTests(unittest.TestCase):
    def test_concurrent_exec_never_changes_shared_rest_transport(self):
        api_client = client.ApiClient()
        api = client.CoreV1Api(api_client=api_client)
        barrier = Barrier(2)
        request = api_client.request

        def racing_stream(method, **kwargs):
            temporary = method.__self__.api_client
            temporary.request = lambda *args: None
            barrier.wait(timeout=3)
            self.assertEqual(api_client.request, request)
            self.assertIsNot(temporary, api_client)
            return id(temporary)

        try:
            with patch('isolated_exec.original_stream', side_effect=racing_stream):
                with ThreadPoolExecutor(max_workers=2) as executor:
                    results = list(executor.map(lambda _: isolated_stream(api.connect_get_namespaced_pod_exec), range(2)))
            self.assertEqual(len(set(results)), 2)
        finally:
            api_client.close()


if __name__ == '__main__':
    unittest.main()
