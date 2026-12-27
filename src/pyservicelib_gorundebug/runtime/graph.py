#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.

from typing import TYPE_CHECKING, cast

from ..api.models.stream_app import StreamApp
from ..api.models.stream import Stream as ApiStream
from ..api.models.pool import Pool
from ..api.models.link import Link
from ..api.models.call_semantics import CallSemantics
from ..api.models.transformation_type import TransformationType
from .config.config import ServiceConfig, StreamConfig
from .config.config_to_api import (
    service_config_to_api,
    stream_config_to_api,
    data_connector_config_to_api,
    endpoint_config_to_api,
)

if TYPE_CHECKING:
    from .serviceapp import ServiceApp


def _runtime_stream_config_to_api(config: StreamConfig) -> ApiStream:
    """Convert runtime config without weakening the public graph model.

    Runtime error-output references use a negative owner ID.  The public API
    intentionally rejects those IDs when parsing authored graphs, while the
    live graph reconstruction needs the signed reference temporarily so
    ``app_to_yaml`` can turn it back into an explicit Error node.
    """
    references = [config.id_source, *(config.id_sources or [])]
    if all(reference >= 0 for reference in references):
        return stream_config_to_api(config)
    return ApiStream.model_construct(**config.model_dump())


def _runtime_error_value_type(owner: object) -> str:
    error_stream = getattr(owner, "error_stream", None)
    serde = getattr(error_stream, "serde", None)
    serializer = getattr(serde, "value_serializer", None)
    type_name = getattr(serializer, "type_name", None)
    return type_name if isinstance(type_name, str) and type_name else "error"


def runtime_to_stream_app(app: "ServiceApp") -> StreamApp:
    config = app.config

    services_from_config = [service_config_to_api(cast(ServiceConfig, svc))
                            for svc in config.services]

    pools: list[Pool] = []
    for pool_name in app._task_pools:
        pool_cfg = config.get_pool_by_name(pool_name)
        if pool_cfg is not None:
            pools.append(Pool(name=pool_name, executorsCount=pool_cfg.executors_count))
    for pool_name in app._priority_task_pools:
        pool_cfg = config.get_pool_by_name(pool_name)
        if pool_cfg is not None:
            pools.append(Pool(name=pool_name, executorsCount=pool_cfg.executors_count))

    registered_streams: set[int] = set(app._streams.keys())

    streams: list[ApiStream] = []
    virtual_error_ids: set[int] = set()
    for service_stream in app._streams.values():
        stream_config = cast(StreamConfig, service_stream.config)
        s = _runtime_stream_config_to_api(stream_config)
        streams.append(s)
        if stream_config.id_source < 0:
            virtual_error_ids.add(stream_config.id_source)
        if stream_config.id_sources:
            virtual_error_ids.update(
                source_id for source_id in stream_config.id_sources if source_id < 0
            )

    # Error outputs are virtual at runtime and share their owner's config.
    # Recreate the explicit graph nodes exactly as Go does so the status YAML
    # remains a valid authored graph.  ``model_construct`` above is confined to
    # this runtime-only bridge; normal Stream validation still rejects signed
    # source references supplied by users.
    for virtual_id in sorted(virtual_error_ids):
        owner = app._streams.get(-virtual_id)
        if owner is None:
            continue
        owner_config = cast(StreamConfig, owner.config)
        streams.append(ApiStream(
            id=virtual_id,
            name=f"{owner_config.name} Error",
            idSource=owner_config.id,
            type=TransformationType.Error,
            valueType=_runtime_error_value_type(owner),
            idService=owner_config.id_service,
            xPos=0,
            yPos=0,
            pipeline=owner_config.pipeline,
        ))

    data_connectors = []
    endpoints = []
    for ds in app._dataSources.values():
        data_connectors.append(data_connector_config_to_api(ds.data_connector))
        for ep in ds.endpoints:
            ep_api = endpoint_config_to_api(ep.config)
            endpoints.append(ep_api)

    for ds in app._dataSinks.values():  # type: ignore[assignment]
        data_connectors.append(data_connector_config_to_api(ds.data_connector))
        for ep in ds.endpoints:
            ep_api = endpoint_config_to_api(ep.config)
            endpoints.append(ep_api)

    # Query clients are managed resources rather than registered sources/sinks.
    connector_ids = {connector.id for connector in data_connectors}
    endpoint_ids = {endpoint.id for endpoint in endpoints}
    for stream in streams:
        if stream.type not in (TransformationType.Query, TransformationType.Transaction) or stream.id_endpoint is None:
            continue
        endpoint = app.config.get_endpoint_config_by_id(stream.id_endpoint)
        if endpoint is None:
            continue
        connector = app.config.get_data_connector_by_id(endpoint.id_data_connector)
        if connector is None:
            continue
        if connector.id not in connector_ids:
            data_connectors.append(data_connector_config_to_api(connector))
            connector_ids.add(connector.id)
        if endpoint.id not in endpoint_ids:
            endpoints.append(endpoint_config_to_api(endpoint))
            endpoint_ids.add(endpoint.id)

    app._graph_substream_calls().add_to_graph(streams, endpoints)

    default_cs = CallSemantics.Inherited
    svc_cfg = app.service_config
    if svc_cfg is not None and svc_cfg.default_call_semantics is not None:
        default_cs = svc_cfg.default_call_semantics

    links: list[Link] = []
    for li in app._runtime_links:
        if li.from_id not in registered_streams or li.to_id not in registered_streams:
            continue
        cs = li.call_semantics
        link_config = config.get_link(li.from_id, li.to_id)
        if (cs == CallSemantics.Inherited or cs == default_cs) and (link_config is None or link_config.order is None):
            continue
        link_data: dict[str, object] = {
            "from": li.from_id,
            "to": li.to_id,
            "callSemantics": cs,
        }
        if link_config is not None:
            source_config = config.get_stream_config_by_id(li.from_id)
            is_outgoing = (
                svc_cfg is not None and source_config.id_service == svc_cfg.id
            )
            if link_config.order is not None and is_outgoing:
                link_data["order"] = link_config.order
            if cs in (CallSemantics.TaskPool, CallSemantics.PriorityTaskPool):
                selected_pool_name = (
                    link_config.pool_name
                    if is_outgoing
                    else link_config.income_pool_name
                )
                if selected_pool_name is not None:
                    link_data["poolName"] = selected_pool_name
                if cs == CallSemantics.PriorityTaskPool:
                    priority = (
                        link_config.priority
                        if is_outgoing
                        else link_config.income_priority
                    )
                    if priority is not None:
                        link_data["priority"] = priority
        link = Link.model_validate(link_data)
        links.append(link)

    types = list(config.types)
    modules = config.modules

    return StreamApp(
        settings=config.settings,
        services=services_from_config,
        pools=pools,
        streams=streams,
        types=list(config.types),  # type: ignore[arg-type]
        modules=config.modules,
        dataConnectors=data_connectors,
        endpoints=endpoints,
        links=links,
    )
