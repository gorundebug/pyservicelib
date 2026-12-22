#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.

import json
from dataclasses import asdict, dataclass, field
from functools import lru_cache
from importlib import resources
from typing import TYPE_CHECKING, Any, TypeVar, get_args, get_origin

from aiohttp import web

from ..api.models.data_connector_type import DataConnectorType
from ..api.models.transformation_type import TransformationType
from ..api.models.temporal_execution_type import TemporalExecutionType
from .config.endpoint_types import TemporalEndpointConfig
from .config.app_to_yaml import app_to_yaml
from .graph import runtime_to_stream_app

if TYPE_CHECKING:
    from .serviceapp import ServiceApp

_MDI_DATABASE_ARROW_RIGHT = "M4 7C4 4.79 7.58 3 12 3S20 4.79 20 7 16.42 11 12 11 4 9.21 4 7M19.72 13.05C19.9 12.71 20 12.36 20 12V9C20 11.21 16.42 13 12 13S4 11.21 4 9V12C4 14.21 7.58 16 12 16C12.65 16 13.28 15.96 13.88 15.89C14.93 14.16 16.83 13 19 13C19.24 13 19.5 13 19.72 13.05M13.1 17.96C12.74 18 12.37 18 12 18C7.58 18 4 16.21 4 14V17C4 19.21 7.58 21 12 21C12.46 21 12.9 21 13.33 20.94C13.12 20.33 13 19.68 13 19C13 18.64 13.04 18.3 13.1 17.96M23 19L20 16V18H16V20H20V22L23 19Z"
_MDI_ARROW_LEFT_RIGHT = "M6.45,17.45L1,12L6.45,6.55L7.86,7.96L4.83,11H19.17L16.14,7.96L17.55,6.55L23,12L17.55,17.45L16.14,16.04L19.17,13H4.83L7.86,16.04L6.45,17.45Z"
_MDI_FILTER = "M14,12V19.88C14.04,20.18 13.94,20.5 13.71,20.71C13.32,21.1 12.69,21.1 12.3,20.71L10.29,18.7C10.06,18.47 9.96,18.16 10,17.87V12H9.97L4.21,4.62C3.87,4.19 3.95,3.56 4.38,3.22C4.57,3.08 4.78,3 5,3V3H19V3C19.22,3 19.43,3.08 19.62,3.22C20.05,3.56 20.13,4.19 19.79,4.62L14.03,12H14Z"
_MDI_CALL_MERGE = "M17,20.41L18.41,19L15,15.59L13.59,17M7.5,8H11V13.59L5.59,19L7,20.41L13,14.41V8H16.5L12,3.5"
_MDI_FUNCTION = "M15.6,5.29C14.5,5.19 13.53,6 13.43,7.11L13.18,10H16V12H13L12.56,17.07C12.37,19.27 10.43,20.9 8.23,20.7C6.92,20.59 5.82,19.86 5.17,18.83L6.67,17.33C6.91,18.07 7.57,18.64 8.4,18.71C9.5,18.81 10.47,18 10.57,16.89L11,12H8V10H11.17L11.44,6.93C11.63,4.73 13.57,3.1 15.77,3.3C17.08,3.41 18.18,4.14 18.83,5.17L17.33,6.67C17.09,5.93 16.43,5.36 15.6,5.29Z"
_MDI_TRANSIT_CONNECTION = "M18,11H14.82C14.4,9.84 13.3,9 12,9C10.7,9 9.6,9.84 9.18,11H6C5.67,11 4,10.9 4,9V8C4,6.17 5.54,6 6,6H16.18C16.6,7.16 17.7,8 19,8A3,3 0 0,0 22,5A3,3 0 0,0 19,2C17.7,2 16.6,2.84 16.18,4H6C4.39,4 2,5.06 2,8V9C2,11.94 4.39,13 6,13H9.18C9.6,14.16 10.7,15 12,15C13.3,15 14.4,14.16 14.82,13H18C18.33,13 20,13.1 20,15V16C20,17.83 18.46,18 18,18H7.82C7.4,16.84 6.3,16 5,16A3,3 0 0,0 2,19A3,3 0 0,0 5,22C6.3,22 7.4,21.16 7.82,20H18C19.61,20 22,18.93 22,16V15C22,12.07 19.61,11 18,11M19,4A1,1 0 0,1 20,5A1,1 0 0,1 19,6A1,1 0 0,1 18,5A1,1 0 0,1 19,4M5,20A1,1 0 0,1 4,19A1,1 0 0,1 5,18A1,1 0 0,1 6,19A1,1 0 0,1 5,20Z"
_MDI_KEY = "M7 14C5.9 14 5 13.1 5 12S5.9 10 7 10 9 10.9 9 12 8.1 14 7 14M12.6 10C11.8 7.7 9.6 6 7 6C3.7 6 1 8.7 1 12S3.7 18 7 18C9.6 18 11.8 16.3 12.6 14H16V18H20V14H23V10H12.6Z"
_MDI_MERGE = "M8 17L12 13H15.2C15.6 14.2 16.7 15 18 15C19.7 15 21 13.7 21 12S19.7 9 18 9C16.7 9 15.6 9.8 15.2 11H12L8 7V3H3V8H6L10.2 12L6 16H3V21H8V17Z"
_MDI_CALL_SPLIT = "M14,4L16.29,6.29L13.41,9.17L14.83,10.59L17.71,7.71L20,10V4M10,4H4V10L6.29,7.71L11,12.41V20H13V11.59L7.71,6.29"
_MDI_SOURCE_FORK = "M6,2A3,3 0 0,1 9,5C9,6.28 8.19,7.38 7.06,7.81C7.15,8.27 7.39,8.83 8,9.63C9,10.92 11,12.83 12,14.17C13,12.83 15,10.92 16,9.63C16.61,8.83 16.85,8.27 16.94,7.81C15.81,7.38 15,6.28 15,5A3,3 0 0,1 18,2A3,3 0 0,1 21,5C21,6.32 20.14,7.45 18.95,7.85C18.87,8.37 18.64,9 18,9.83C17,11.17 15,13.08 14,14.38C13.39,15.17 13.15,15.73 13.06,16.19C14.19,16.62 15,17.72 15,19A3,3 0 0,1 12,22A3,3 0 0,1 9,19C9,17.72 9.81,16.62 10.94,16.19C10.85,15.73 10.61,15.17 10,14.38C9,13.08 7,11.17 6,9.83C5.36,9 5.13,8.37 5.05,7.85C3.86,7.45 3,6.32 3,5A3,3 0 0,1 6,2M6,4A1,1 0 0,0 5,5A1,1 0 0,0 6,6A1,1 0 0,0 7,5A1,1 0 0,0 6,4M18,4A1,1 0 0,0 17,5A1,1 0 0,0 18,6A1,1 0 0,0 19,5A1,1 0 0,0 18,4M12,18A1,1 0 0,0 11,19A1,1 0 0,0 12,20A1,1 0 0,0 13,19A1,1 0 0,0 12,18Z"
_MDI_DATABASE_ARROW_LEFT = "M4 7C4 4.79 7.58 3 12 3S20 4.79 20 7 16.42 11 12 11 4 9.21 4 7M19.72 13.05C19.9 12.71 20 12.36 20 12V9C20 11.21 16.42 13 12 13S4 11.21 4 9V12C4 14.21 7.58 16 12 16C12.65 16 13.28 15.96 13.88 15.89C14.93 14.16 16.83 13 19 13C19.24 13 19.5 13 19.72 13.05M13.1 17.96C12.74 18 12.37 18 12 18C7.58 18 4 16.21 4 14V17C4 19.21 7.58 21 12 21C12.46 21 12.9 21 13.33 20.94C13.12 20.33 13 19.68 13 19C13 18.64 13.04 18.3 13.1 17.96M18 18V16L15 19L18 22V20H22V18H18Z"
_MDI_SYNC = "M12,18A6,6 0 0,1 6,12C6,11 6.25,10.03 6.7,9.2L5.24,7.74C4.46,8.97 4,10.43 4,12A8,8 0 0,0 12,20V23L16,19L12,15M12,4V1L8,5L12,9V6A6,6 0 0,1 18,12C18,13 17.75,13.97 17.3,14.8L18.76,16.26C19.54,15.03 20,13.57 20,12A8,8 0 0,0 12,4Z"
_MDI_ALERT_CIRCLE = "M13,13H11V7H13M13,17H11V15H13M12,2A10,10 0 0,0 2,12A10,10 0 0,0 12,22A10,10 0 0,0 22,12A10,10 0 0,0 12,2Z"
_MDI_TIMER = "M19.03 7.39L20.45 5.97C20 5.46 19.55 5 19.04 4.56L17.62 6C16.07 4.74 14.12 4 12 4C7.03 4 3 8.03 3 13S7.03 22 12 22C17 22 21 17.97 21 13C21 10.88 20.26 8.93 19.03 7.39M13 14H11V7H13V14M15 1H9V3H15V1Z"
_MDI_SOURCE_BRANCH = "M13,14C9.64,14 8.54,15.35 8.18,16.24C9.25,16.7 10,17.76 10,19A3,3 0 0,1 7,22A3,3 0 0,1 4,19C4,17.69 4.83,16.58 6,16.17V7.83C4.83,7.42 4,6.31 4,5A3,3 0 0,1 7,2A3,3 0 0,1 10,5C10,6.31 9.17,7.42 8,7.83V13.12C8.88,12.47 10.16,12 12,12C14.67,12 15.56,10.66 15.85,9.77C14.77,9.32 14,8.25 14,7A3,3 0 0,1 17,4A3,3 0 0,1 20,7C20,8.34 19.12,9.5 17.91,9.86C17.65,11.29 16.68,14 13,14M7,18A1,1 0 0,0 6,19A1,1 0 0,0 7,20A1,1 0 0,0 8,19A1,1 0 0,0 7,18M7,4A1,1 0 0,0 6,5A1,1 0 0,0 7,6A1,1 0 0,0 8,5A1,1 0 0,0 7,4M17,6A1,1 0 0,0 16,7A1,1 0 0,0 17,8A1,1 0 0,0 18,7A1,1 0 0,0 17,6Z"
_MDI_API = "M7 7H5A2 2 0 0 0 3 9V17H5V13H7V17H9V9A2 2 0 0 0 7 7M7 11H5V9H7M14 7H10V17H12V13H14A2 2 0 0 0 16 11V9A2 2 0 0 0 14 7M14 11H12V9H14M20 9V15H21V17H17V15H18V9H17V7H21V9Z"
_MDI_CALL_MADE = "M9,5V7H15.59L4,18.59L5.41,20L17,8.41V15H19V5"
_MDI_CRON = "M15,13H16.5V15.82L18.94,17.23L18.19,18.53L15,16.69V13M19,8H5V19H9.67C9.24,18.09 9,17.07 9,16A7,7 0 0,1 16,9C17.07,9 18.09,9.24 19,9.67V8M5,21C3.89,21 3,20.1 3,19V5C3,3.89 3.89,3 5,3H6V1H8V3H16V1H18V3H19A2,2 0 0,1 21,5V11.1C22.24,12.36 23,14.09 23,16A7,7 0 0,1 16,23C14.09,23 12.36,22.24 11.1,21H5M16,11.15A4.85,4.85 0 0,0 11.15,16C11.15,18.68 13.32,20.85 16,20.85A4.85,4.85 0 0,0 20.85,16C20.85,13.32 18.68,11.15 16,11.15Z"
_MDI_ACTIVITY = "M13.53 22H10C9.75 22 9.54 21.82 9.5 21.58L9.13 18.93C8.5 18.68 7.96 18.34 7.44 17.94L4.95 18.95C4.73 19.03 4.46 18.95 4.34 18.73L2.34 15.27C2.21 15.05 2.27 14.78 2.46 14.63L4.57 12.97C4.53 12.65 4.5 12.33 4.5 12S4.53 11.34 4.57 11L2.46 9.37C2.27 9.22 2.21 8.95 2.34 8.73L4.34 5.27C4.46 5.05 4.73 4.96 4.95 5.05L7.44 6.05C7.96 5.66 8.5 5.32 9.13 5.07L9.5 2.42C9.54 2.18 9.75 2 10 2H14C14.25 2 14.46 2.18 14.5 2.42L14.87 5.07C15.5 5.32 16.04 5.66 16.56 6.05L19.05 5.05C19.27 4.96 19.54 5.05 19.66 5.27L21.66 8.73C21.78 8.95 21.73 9.22 21.54 9.37L19.43 11C19.47 11.34 19.5 11.67 19.5 12V12.19C19 12.07 18.5 12 18 12C17.08 12 16.22 12.21 15.44 12.58C15.47 12.39 15.5 12.2 15.5 12C15.5 10.07 13.93 8.5 12 8.5S8.5 10.07 8.5 12 10.07 15.5 12 15.5C12.2 15.5 12.39 15.47 12.58 15.44C12.21 16.22 12 17.08 12 18C12 19.54 12.58 20.94 13.53 22M16 15V21L21 18L16 15Z"
_MDI_WORKFLOW = "M21 16V13C21 11.89 20.11 11 19 11H13V8H15V2H9V8H11V11H5C3.89 11 3 11.89 3 13V16H1V22H7V16H5V13H11V16H9V22H15V16H13V13H19V16H17V22H23V16H21M11 4H13V6H11V4M5 20H3V18H5V20M13 20H11V18H13V20M21 20H19V18H21V20Z"
_MDI_SCHEDULED_WORKFLOW = "M18,11V12.5C21.19,12.5 23.09,16.05 21.33,18.71L20.24,17.62C21.06,15.96 19.85,14 18,14V15.5L15.75,13.25L18,11M18,22V20.5C14.81,20.5 12.91,16.95 14.67,14.29L15.76,15.38C14.94,17.04 16.15,19 18,19V17.5L20.25,19.75L18,22M19,3H18V1H16V3H8V1H6V3H5A2,2 0 0,0 3,5V19A2,2 0 0,0 5,21H14C13.36,20.45 12.86,19.77 12.5,19H5V8H19V10.59C19.71,10.7 20.39,10.94 21,11.31V5A2,2 0 0,0 19,3Z"

_STREAM_ICON_MAP: dict[TransformationType, str] = {
    TransformationType.Input: _MDI_DATABASE_ARROW_RIGHT,
    TransformationType.Map: _MDI_ARROW_LEFT_RIGHT,
    TransformationType.Convert: _MDI_ARROW_LEFT_RIGHT,
    TransformationType.Filter: _MDI_FILTER,
    TransformationType.Join: _MDI_CALL_MERGE,
    TransformationType.MultiJoin: _MDI_CALL_MERGE,
    TransformationType.Process: _MDI_FUNCTION,
    TransformationType.FlatMap: _MDI_TRANSIT_CONNECTION,
    TransformationType.FlatMapIterable: _MDI_TRANSIT_CONNECTION,
    TransformationType.KeyBy: _MDI_KEY,
    TransformationType.Merge: _MDI_MERGE,
    TransformationType.Split: _MDI_CALL_SPLIT,
    TransformationType.Case: _MDI_SOURCE_FORK,
    TransformationType.Sink: _MDI_DATABASE_ARROW_LEFT,
    TransformationType.Query: _MDI_DATABASE_ARROW_LEFT,
    TransformationType.CycleLink: _MDI_SYNC,
    TransformationType.Error: _MDI_ALERT_CIRCLE,
    TransformationType.Delay: _MDI_TIMER,
    TransformationType.When: _MDI_SOURCE_BRANCH,
}

_DEFAULT_OPACITY = 1.0
_EDGE_COLOR = "#0050FF"
_EDGE_ERROR_COLOR = "#FF3030"
_EDGE_LENGTH = 200

_SVG_REPLACER = str.maketrans(
    {
        " ": "%20",
        "<": "%3C",
        ">": "%3E",
        "#": "%23",
        '"': "%22",
        "{": "%7B",
        "}": "%7D",
    }
)


def _svg_data_uri(svg: str) -> str:
    return "data:image/svg+xml;charset=utf-8," + svg.translate(_SVG_REPLACER)


def _make_node_image_uri(icon_path: str, bg_color: str, *, round: bool = False) -> str:
    background_radius = 30 if round else 10
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="60" height="60">'
        f'<rect width="60" height="60" rx="{background_radius}" fill="{bg_color}"/>'
        f'<svg x="10" y="10" width="40" height="40" viewBox="0 0 24 24">'
        f'<path d="{icon_path}" fill="white"/></svg></svg>'
    )
    return _svg_data_uri(svg)


def _make_node_image_selected_uri(
    icon_path: str, bg_color: str, *, round: bool = False
) -> str:
    background_radius = 30 if round else 10
    border_radius = 28 if round else 9
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="60" height="60">'
        f'<rect width="60" height="60" rx="{background_radius}" fill="{bg_color}"/>'
        f'<svg x="10" y="10" width="40" height="40" viewBox="0 0 24 24">'
        f'<path d="{icon_path}" fill="white"/></svg>'
        f'<rect x="2" y="2" width="56" height="56" rx="{border_radius}" fill="none" stroke="#00FF80" stroke-width="4"/></svg>'
    )
    return _svg_data_uri(svg)


@dataclass
class _NodeImage:
    unselected: str
    selected: str


@dataclass
class _NodeColor:
    border: str
    highlight: dict[str, str]


@dataclass
class _Node:
    id: int
    label: str
    shape: str
    image: dict[str, str]
    size: int
    color: dict[str, Any]
    opacity: float
    x: float
    y: float


@dataclass
class _Edge:
    var_from: int
    to: int
    arrows: str
    length: int
    label: str
    color: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "from": self.var_from,
            "to": self.to,
            "arrows": self.arrows,
            "length": self.length,
            "label": self.label,
            "color": self.color,
        }


def _make_node(app: "ServiceApp", stream_id: int) -> dict[str, Any]:
    service_stream = app._streams.get(stream_id)
    if service_stream is None:
        return {}
    stream_cfg = service_stream.config
    service_cfg = app.service_config
    background = service_cfg.color if service_cfg else "#4A90D9"
    service_name = service_cfg.name if service_cfg else ""
    if service_cfg and stream_cfg.id_service != service_cfg.id:
        other_svc = app.config.get_service_config_by_id(stream_cfg.id_service)
        if other_svc is not None:
            service_name = other_svc.name
            background = other_svc.color

    label = f"{service_stream.name}({service_stream.transformation_name.upper()})\n[{service_name}]"

    icon_path = _stream_icon_path(app, stream_cfg)
    round = _stream_icon_is_api(app, stream_cfg)

    return {
        "id": stream_id,
        "label": label,
        "shape": "image",
        "image": {
            "unselected": _make_node_image_uri(icon_path, background, round=round),
            "selected": _make_node_image_selected_uri(icon_path, background, round=round),
        },
        "size": 30,
        "opacity": _DEFAULT_OPACITY,
        "x": stream_cfg.x_pos,
        "y": stream_cfg.y_pos,
        "color": {
            "border": "transparent",
            "highlight": {"border": "transparent"},
        },
    }


def _make_error_node(app: "ServiceApp", service_stream: Any) -> dict[str, Any]:
    node = _make_node(app, service_stream.id)
    stream_cfg = service_stream.config
    service_cfg = app.service_config
    background = service_cfg.color if service_cfg else "#4A90D9"
    service_name = service_cfg.name if service_cfg else ""
    if service_cfg and stream_cfg.id_service != service_cfg.id:
        other_svc = app.config.get_service_config_by_id(stream_cfg.id_service)
        if other_svc is not None:
            service_name = other_svc.name
            background = other_svc.color
    icon_path = _STREAM_ICON_MAP[TransformationType.Error]
    node.update(
        {
            "id": -service_stream.id,
            "label": f"{service_stream.name} Error(ERROR)\n[{service_name}]",
            "image": {
                "unselected": _make_node_image_uri(icon_path, background),
                "selected": _make_node_image_selected_uri(icon_path, background),
            },
            "x": 0,
            "y": 0,
        }
    )
    return node


def _display_type_name(value_type: Any) -> str:
    origin = get_origin(value_type)
    if origin is not None:
        return origin.__name__
    if isinstance(value_type, TypeVar):
        return value_type.__name__
    return getattr(value_type, "__name__", str(value_type))


def _error_type_name(service_stream: Any, error_stream: Any) -> str:
    generic = getattr(service_stream, "__orig_class__", None)
    arguments = get_args(generic) if generic is not None else ()
    if arguments:
        type_name = _display_type_name(arguments[-1])
        if type_name != "E":
            return type_name
    return error_stream.type_name


def _stream_icon_path(app: "ServiceApp", stream_cfg: Any) -> str:
    icon_path = _STREAM_ICON_MAP.get(stream_cfg.type, _MDI_FUNCTION)
    endpoint_icon = _endpoint_stream_icon(app, stream_cfg)
    if endpoint_icon is not None:
        return endpoint_icon
    if not _stream_icon_is_api(app, stream_cfg):
        return icon_path
    if stream_cfg.type == TransformationType.Sink:
        return _MDI_CALL_MADE
    return _MDI_API


def _endpoint_stream_icon(app: "ServiceApp", stream_cfg: Any) -> str | None:
    endpoint_id = getattr(stream_cfg, "id_endpoint", 0)
    if not endpoint_id:
        return None
    try:
        endpoint = app.config.get_endpoint_config_by_id(endpoint_id)
        connector = app.config.get_data_connector_by_id(endpoint.id_data_connector)
    except (KeyError, ValueError):
        return None
    if connector.type is DataConnectorType.Cron:
        return _MDI_CRON
    if connector.type is not DataConnectorType.Temporal or not isinstance(endpoint, TemporalEndpointConfig):
        return None
    if endpoint.temporal_execution_type is TemporalExecutionType.WORKFLOW:
        return _MDI_SCHEDULED_WORKFLOW if endpoint.schedule else _MDI_WORKFLOW
    return _MDI_ACTIVITY


def _stream_icon_is_api(app: "ServiceApp", stream_cfg: Any) -> bool:
    endpoint_id = getattr(stream_cfg, "id_endpoint", 0)
    if not endpoint_id:
        return False
    try:
        endpoint = app.config.get_endpoint_config_by_id(endpoint_id)
        connector = app.config.get_data_connector_by_id(endpoint.id_data_connector)
    except (KeyError, ValueError):
        return False
    return connector.type in (DataConnectorType.HTTP, DataConnectorType.gRPC)


def _make_edge(
    app: "ServiceApp",
    from_id: int,
    type_name: str,
    to_id: int,
    color: str,
    *,
    count: int | None = None,
    include_calls: bool = True,
    logical_from_id: int | None = None,
) -> dict[str, Any]:
    label = type_name.lstrip("*")
    if label.startswith("types."):
        label = label[len("types.") :]
    link_id_key = None
    from .config.config import LinkId

    source_id = from_id if logical_from_id is None else logical_from_id
    link_id_key = LinkId(from_id=source_id, to_id=to_id)
    stat = app._consume_statistics.get(link_id_key)
    if include_calls and (count is not None or stat is not None):
        calls = count if count is not None else (stat.count if stat is not None else 0)
        label += f"\ncalls: {calls}"
    stream = app._streams.get(to_id)
    if stream is not None:
        cfg = stream.config
        from ..api.models.transformation_type import TransformationType

        if cfg.type in (TransformationType.Join, TransformationType.MultiJoin):
            if cfg.id_source == source_id:
                label += " (L)"
            else:
                label += " (R)"
    return {
        "from": from_id,
        "to": to_id,
        "arrows": "to",
        "length": _EDGE_LENGTH,
        "label": label,
        "color": {"opacity": _DEFAULT_OPACITY, "color": color},
    }


def _make_edges(app: "ServiceApp", stream_id: int) -> list[dict[str, Any]]:
    edges: list[dict[str, Any]] = []
    service_stream = app._streams.get(stream_id)
    if service_stream is None:
        return edges
    type_name = service_stream.type_name
    for consumer in service_stream.consumers:
        edges.append(_make_edge(app, stream_id, type_name, consumer.id, _EDGE_COLOR))
    return edges


async def status_handler(app: "ServiceApp", request: web.Request) -> web.Response:
    if request.method != "GET":
        return web.Response(status=405)
    status_html = _get_status_html()
    return web.Response(content_type="text/html", body=status_html)


async def data_handler(app: "ServiceApp", request: web.Request) -> web.Response:
    if request.method != "GET":
        return web.Response(status=405)
    nodes = []
    edges = []
    for stream_id, service_stream in app._streams.items():
        nodes.append(_make_node(app, stream_id))
        edges.extend(_make_edges(app, stream_id))
        error_stream = getattr(service_stream, "error_stream", None)
        if error_stream is None or not error_stream.consumers:
            continue
        error_id = -stream_id
        nodes.append(_make_error_node(app, service_stream))
        edges.append(
            _make_edge(
                app,
                stream_id,
                service_stream.type_name,
                error_id,
                _EDGE_ERROR_COLOR,
                include_calls=False,
            )
        )
        error_type = _error_type_name(service_stream, error_stream)
        for consumer in error_stream.consumers:
            edges.append(
                _make_edge(
                    app,
                    error_id,
                    error_type,
                    consumer.id,
                    _EDGE_COLOR,
                    count=error_stream.emitted_count,
                    logical_from_id=stream_id,
                )
            )
    network_data = {"nodes": nodes, "edges": edges}
    json_data = json.dumps(network_data)
    return web.Response(content_type="application/json", text=json_data)


async def graph_handler(app: "ServiceApp", request: web.Request) -> web.Response:
    if request.method != "GET":
        return web.Response(status=405)
    try:
        stream_app = runtime_to_stream_app(app)
        data = app_to_yaml(stream_app)
    except Exception as e:
        return web.Response(status=500, text=f"error serializing graph to YAML: {e}")
    return web.Response(content_type="text/yaml", charset="utf-8", body=data)


async def vis_js_handler(app: "ServiceApp", request: web.Request) -> web.Response:
    del app
    if request.method != "GET":
        return web.Response(status=405)
    return web.Response(
        body=_read_web_asset("vis.min.js"),
        headers={
            "Content-Type": "application/javascript; charset=utf-8",
            "Cache-Control": "public, max-age=31536000, immutable",
        },
    )


async def vis_css_handler(app: "ServiceApp", request: web.Request) -> web.Response:
    del app
    if request.method != "GET":
        return web.Response(status=405)
    return web.Response(
        body=_read_web_asset("vis.min.css"),
        headers={
            "Content-Type": "text/css; charset=utf-8",
            "Cache-Control": "public, max-age=31536000, immutable",
        },
    )


@lru_cache(maxsize=3)
def _read_web_asset(name: str) -> bytes:
    return (
        resources.files("pyservicelib_gorundebug.runtime")
        .joinpath("web", name)
        .read_bytes()
    )


def _get_status_html() -> bytes:
    return _read_web_asset("status.html")
