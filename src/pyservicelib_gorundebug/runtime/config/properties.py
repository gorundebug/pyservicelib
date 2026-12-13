"""Typed immutable arbitrary properties. Without a default, missing keys return None; malformed
present values raise PropertyError. Duration values are signed nanoseconds.
"""
from __future__ import annotations

import builtins
from copy import deepcopy
from fractions import Fraction
import math
import re
import struct
from typing import Mapping, overload


class PropertyError(ValueError):
    def __init__(self, path: str, expected: str):
        self.path = path
        self.expected = expected
        super().__init__(f"property {path!r}: expected {expected}")


_UNITS = {"ns": 1, "us": 1000, "µs": 1000, "μs": 1000,
          "ms": 1000000, "s": 1000000000, "m": 60000000000, "h": 3600000000000}
_DURATION_PART = re.compile(r"(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)")


class PropertyValue:
    __slots__ = ("__value", "__path")

    def __init__(self, value: object, path: str = ""):
        self.__value = deepcopy(value)
        self.__path = path

    def _error(self, expected: str) -> PropertyError:
        return PropertyError(self.__path, expected)

    def is_null(self) -> bool:
        return self.__value is None

    def string(self) -> str:
        if not isinstance(self.__value, str):
            raise self._error("string")
        return self.__value

    def bool(self) -> bool:
        if type(self.__value) is not builtins.bool:
            raise self._error("boolean")
        return self.__value

    def _number(self) -> Fraction:
        if type(self.__value) not in (builtins.int, float):
            raise self._error("number")
        if isinstance(self.__value, float) and not math.isfinite(self.__value):
            raise self._error("finite number")
        return Fraction(str(self.__value))

    def _integer(self, bits: int, unsigned: bool = False) -> int:
        number = self._number()
        lower = 0 if unsigned else -(1 << (bits - 1))
        upper = (1 << (bits if unsigned else bits - 1)) - 1
        if number.denominator != 1 or not lower <= number.numerator <= upper:
            raise self._error(f"{'u' if unsigned else ''}int{bits}")
        return number.numerator

    def float64(self) -> float:
        try:
            number = float(self._number())
        except OverflowError:
            raise self._error("finite float64") from None
        if not math.isfinite(number):
            raise self._error("finite float64")
        return number

    def float32(self) -> float:
        try:
            return struct.unpack("!f", struct.pack("!f", self.float64()))[0]
        except OverflowError:
            raise self._error("finite float32") from None

    def duration(self) -> int:
        """Strings use ns/us/µs/ms/s/m/h; numeric values are milliseconds."""
        if isinstance(self.__value, str):
            text = self.__value
            sign = -1 if text.startswith("-") else 1
            if text[:1] in ("+", "-"):
                text = text[1:]
            if text == "0":
                return 0
            if not text:
                raise self._error("duration with units")
            number = Fraction(0)
            while text:
                match = _DURATION_PART.match(text)
                if match is None:
                    raise self._error("duration with units")
                part = Fraction(match[1]) * _UNITS[match[2]]
                if part.denominator != 1:
                    raise self._error("whole nanoseconds")
                number += part
                text = text[match.end():]
            number *= sign
        else:
            number = self._number() * 1000000
        if number.denominator != 1 or not -(1 << 63) <= number < (1 << 63):
            raise self._error("whole nanoseconds within signed 64-bit duration")
        return number.numerator

    def object(self) -> Properties:
        if not isinstance(self.__value, dict) or any(not isinstance(key, str) for key in self.__value):
            raise self._error("object with string keys")
        return Properties(self.__value, self.__path)

    def array(self) -> tuple[PropertyValue, ...]:
        if not isinstance(self.__value, (list, tuple)):
            raise self._error("array")
        return tuple(PropertyValue(value, f"{self.__path}[{i}]") for i, value in enumerate(self.__value))

    def int(self) -> int:
        return self._integer(64, False)

    def uint(self) -> int:
        return self._integer(64, True)

    def int8(self) -> int:
        return self._integer(8, False)

    def int16(self) -> int:
        return self._integer(16, False)

    def int32(self) -> int:
        return self._integer(32, False)

    def int64(self) -> int:
        return self._integer(64, False)

    def uint8(self) -> int:
        return self._integer(8, True)

    def uint16(self) -> int:
        return self._integer(16, True)

    def uint32(self) -> int:
        return self._integer(32, True)

    def uint64(self) -> int:
        return self._integer(64, True)


class Properties:
    __slots__ = ("__values", "__path")

    def __init__(self, values: Mapping[str, object] | None = None, path: str = ""):
        self.__values = deepcopy(dict(values or {}))
        self.__path = path

    def keys(self) -> tuple[str, ...]:
        return tuple(sorted(self.__values))

    def has(self, name: str) -> bool:
        return name in self.__values

    def is_null(self, name: str) -> bool:
        return name in self.__values and self.__values[name] is None

    def _value(self, name: str) -> PropertyValue | None:
        if name not in self.__values:
            return None
        path = f"{self.__path}.{name}" if self.__path else name
        return PropertyValue(self.__values[name], path)

    def _to_dict(self) -> dict[str, object]:
        """Internal serialization boundary; not a business-facing accessor."""
        return deepcopy(self.__values)

    @overload
    def string(self, name: str) -> str | None: ...

    @overload
    def string(self, name: str, default: str) -> str: ...

    def string(self, name: str, default: str | None = None) -> str | None:
        """Default applies only when absent; null and invalid values raise PropertyError."""
        value = self._value(name)
        return default if value is None else value.string()

    @overload
    def bool(self, name: str) -> bool | None: ...

    @overload
    def bool(self, name: str, default: bool) -> bool: ...

    def bool(self, name: str, default: bool | None = None) -> bool | None:
        """Default applies only when absent; null and invalid values raise PropertyError."""
        value = self._value(name)
        return default if value is None else value.bool()

    def float32(self, name: str) -> float | None:
        value = self._value(name)
        return None if value is None else value.float32()

    def float64(self, name: str) -> float | None:
        value = self._value(name)
        return None if value is None else value.float64()

    @overload
    def duration(self, name: str) -> int | None: ...

    @overload
    def duration(self, name: str, default: int) -> int: ...

    def duration(self, name: str, default: int | None = None) -> int | None:
        """Default applies only when absent; null and invalid values raise PropertyError."""
        value = self._value(name)
        return default if value is None else value.duration()

    def object(self, name: str) -> Properties | None:
        value = self._value(name)
        return None if value is None else value.object()

    def array(self, name: str) -> tuple[PropertyValue, ...] | None:
        value = self._value(name)
        return None if value is None else value.array()

    @overload
    def int(self, name: str) -> int | None: ...

    @overload
    def int(self, name: str, default: int) -> int: ...

    def int(self, name: str, default: int | None = None) -> int | None:
        """Default applies only when absent; null and invalid values raise PropertyError."""
        value = self._value(name)
        return default if value is None else value.int()

    def uint(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.uint()

    def int8(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.int8()

    def int16(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.int16()

    def int32(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.int32()

    def int64(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.int64()

    def uint8(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.uint8()

    def uint16(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.uint16()

    def uint32(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.uint32()

    def uint64(self, name: str) -> int | None:
        value = self._value(name)
        return None if value is None else value.uint64()
