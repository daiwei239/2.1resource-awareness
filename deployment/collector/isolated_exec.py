"""Keep Kubernetes 22.6 exec transport changes local to each request."""
from copy import deepcopy

from kubernetes import client
from kubernetes.stream import stream as original_stream


def isolated_stream(api_method, *args, **kwargs):
    owner = api_method.__self__
    # Kubernetes stream temporarily overwrites ApiClient.request. Sharing that
    # client with Pod-list requests or other exec workers races the HTTP transport.
    with client.ApiClient(configuration=deepcopy(owner.api_client.configuration)) as api_client:
        isolated_api = type(owner)(api_client=api_client)
        isolated_method = getattr(isolated_api, api_method.__name__)
        return original_stream(isolated_method, *args, **kwargs)


def install():
    import kubernetes.stream
    kubernetes.stream.stream = isolated_stream
