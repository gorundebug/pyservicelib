"""Temporal endpoint submission adapters."""

from .temporal import (
    EndpointHandler,
    make_direct_endpoint_consumer,
    make_direct_endpoint_consumer_with_result,
    make_endpoint_consumer,
    make_endpoint_consumer_with_result,
)

__all__ = [
    "EndpointHandler",
    "make_direct_endpoint_consumer",
    "make_direct_endpoint_consumer_with_result",
    "make_endpoint_consumer",
    "make_endpoint_consumer_with_result",
]
