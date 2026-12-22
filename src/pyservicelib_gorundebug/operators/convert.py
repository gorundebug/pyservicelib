from collections.abc import Callable

from ..runtime.common import RuntimeHelpers, TypedStream, TypedTransformConsumedStream
from ..runtime.config.stream_types import ConvertStreamConfig
from ..runtime.environment.tracing import sampling_enabled, start_stream_span


class ConvertStream[T, R](TypedTransformConsumedStream[T, R]):
    def __init__(self, cfg: ConvertStreamConfig, stream: TypedStream[T], convert: Callable[[T], R]):
        env = stream.environment
        super().__init__(stream_id=cfg.id, env=env,
                         serde=RuntimeHelpers[R](env).make_stream_serde(type_name=cfg.value_type))
        self._convert = convert
        tracing = env.tracing
        self._tracer = tracing.tracer(env.service_name) if tracing is not None else None
        stream.consumer = self

    async def consume(self, value: T) -> None:
        if self._caller is None:
            return
        if self._tracer is None or not sampling_enabled():
            await self._caller.consume(self._convert(value))
            return
        _, span = start_stream_span(self._tracer, "stream.convert", self)
        try:
            with span.scoped():
                await self._caller.consume(self._convert(value))
        finally:
            span.end()
