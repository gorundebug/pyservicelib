#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.

from ..operators.map import MapStream as Map
from ..operators.convert import ConvertStream as Convert
from ..operators.filter import FilterStream as Filter
from ..operators.flatmap import FlatMapStream as FlatMap
from ..operators.flatmapiterable import FlatMapIterableStream as FlatMapIterable
from ..operators.input import InputStream as Input, InputKVStream as InputKV
from ..operators.substream import SubStream
from ..operators.callgroup import CallGroupStream as CallGroup, CallGroupFunction, GroupCall, make_group_call, make_ordered_group_call
from ..runtime.call_group import CallResult, CallNotStarted, CallNotFinished, CallGroupStopped
from ..runtime.common import SubStreamCollector, SubStreamCollectorFunc
from ..operators.join import JoinStream as Join, JoinLink
from ..operators.keyby import KeyByStream as KeyBy
from ..operators.link import LinkStream as Link
from ..operators.merge import MergeStream as Merge
from ..operators.multijoin import MultiJoinStream as MultiJoin, MultiJoinLink, MultiJoinLinkStream
from ..operators.process import ProcessStream as Process
from ..operators.delay import DelayStream as Delay
from ..operators.query import QueryStream as Query
from ..operators.statement import StatementStream as Statement
from ..operators.transaction import TransactionStream as Transaction
from ..runtime.transaction import TransactionCollector, TransactionCollectorFunc, TransactionDecision
from ..operators.sink import SinkStream as Sink, SinkStreamWithResult as SinkWithResult
from ..operators.case import CaseStream as Case, WhenStream as When
from ..operators.split import SplitStream as Split
from ..operators.error import ErrorStream
from ..operators.functions import (
    MapFunction, MapHandler,
    FilterFunction, FilterHandler,
    FlatMapFunction, FlatMapHandler,
    JoinFunction, JoinHandler,
    MultiJoinFunction, MultiJoinHandler,
    KeyByFunction, KeyByHandler,
    ProcessFunction, ProcessHandler,
    DelayFunction,
    When as WhenInterface,
    BuildSwitchFunction,
    BuildSwitchHandler,
    default_build_switch,
)
from ..runtime.config.stream_types import (
    InputStreamConfig,
    StatementStreamConfig,
    CallGroupStreamConfig,
    SubStreamConfig,
    TransactionStreamConfig,
    MapStreamConfig,
    ConvertStreamConfig,
    FilterStreamConfig,
    FlatMapStreamConfig,
    FlatMapIterableStreamConfig,
    JoinStreamConfig,
    MultiJoinStreamConfig,
    ProcessStreamConfig,
    KeyByStreamConfig,
    MergeStreamConfig,
    SplitStreamConfig,
    DelayStreamConfig,
    SinkStreamConfig,
    CycleLinkStreamConfig,
    CaseStreamConfig,
    WhenStreamConfig,
)

__all__ = [
    "BuildSwitchFunction",
    "BuildSwitchHandler",
    "Case",
    "CaseStreamConfig",
    "CycleLinkStreamConfig",
    "Delay",
    "DelayFunction",
    "DelayStreamConfig",
    "ErrorStream",
    "Filter",
    "FilterFunction",
    "FilterHandler",
    "FilterStreamConfig",
    "FlatMap",
    "FlatMapFunction",
    "FlatMapHandler",
    "FlatMapIterable",
    "FlatMapIterableStreamConfig",
    "FlatMapStreamConfig",
    "Input",
    "InputKV",
    "InputStreamConfig",
    "CallGroup",
    "CallGroupStreamConfig",
    "CallGroupFunction",
    "GroupCall",
    "make_group_call",
    "make_ordered_group_call",
    "CallResult",
    "CallNotStarted",
    "CallNotFinished",
    "CallGroupStopped",
    "Statement",
    "StatementStreamConfig",
    "Transaction",
    "TransactionCollector",
    "TransactionCollectorFunc",
    "TransactionDecision",
    "TransactionStreamConfig",
    "SubStream",
    "SubStreamConfig",
    "SubStreamCollector",
    "SubStreamCollectorFunc",
    "Join",
    "JoinFunction",
    "JoinHandler",
    "JoinLink",
    "JoinStreamConfig",
    "KeyBy",
    "KeyByFunction",
    "KeyByHandler",
    "KeyByStreamConfig",
    "Link",
    "Map",
    "MapFunction",
    "MapHandler",
    "MapStreamConfig",
    "Convert",
    "ConvertStreamConfig",
    "Merge",
    "MergeStreamConfig",
    "MultiJoin",
    "MultiJoinFunction",
    "MultiJoinHandler",
    "MultiJoinLink",
    "MultiJoinLinkStream",
    "MultiJoinStreamConfig",
    "Process",
    "ProcessFunction",
    "ProcessHandler",
    "ProcessStreamConfig",
    "Query",
    "Sink",
    "SinkStreamConfig",
    "SinkWithResult",
    "Split",
    "SplitStreamConfig",
    "When",
    "WhenInterface",
    "WhenStreamConfig",
    "default_build_switch",
]
