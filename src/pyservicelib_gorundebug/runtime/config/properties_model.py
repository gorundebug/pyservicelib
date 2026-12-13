"""Configuration codec boundary for unknown inline YAML keys."""
from typing import Any
from pydantic import BaseModel, PrivateAttr, model_serializer, model_validator
from .properties import Properties


class ConfigurationProperties(BaseModel):
    _properties: Properties = PrivateAttr(default_factory=Properties)

    @property
    def properties(self) -> Properties:
        return self._properties

    @model_validator(mode="wrap")
    @classmethod
    def _capture_properties(cls, value: Any, handler: Any) -> Any:
        result = handler(value)
        if isinstance(value, dict):
            known = {name for name in cls.model_fields}
            known.update(field.alias for field in cls.model_fields.values() if field.alias)
            result._properties = Properties({key: item for key, item in value.items() if key not in known})
        return result

    @model_serializer(mode="wrap")
    def _serialize_properties(self, handler: Any) -> dict[str, Any]:
        result = self._properties._to_dict()
        result.update(handler(self))
        return result
