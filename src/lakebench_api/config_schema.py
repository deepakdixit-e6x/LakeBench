"""Engine configuration field model, published as JSON Schema (draft 2020-12).

Extension keywords:

- ``x-lakebench-secret: true`` (with ``writeOnly: true``) marks a value the caller
  resolves at runtime. Descriptors carry the annotation, never a value.
- ``x-lakebench-auth: <method>`` tags each alternative of the ``auth`` object's
  ``oneOf``; the alternative is selected by its ``method`` constant.

Validation uses ``jsonschema``, imported lazily so discovery works without it.
Error messages are built from field paths and schema keywords only, never from the
submitted values, so a secret cannot leak through an exception.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Literal, Mapping, Sequence

JSON_SCHEMA_DIALECT = "https://json-schema.org/draft/2020-12/schema"
AUTH_FIELD = "auth"
AUTH_METHOD_FIELD = "method"

FieldType = Literal["string", "integer", "number", "boolean", "object", "array"]


@dataclass(frozen=True)
class ConfigIssue:
    """One validation problem: where it is and what is wrong, without the offending value."""

    path: str
    message: str

    def __str__(self) -> str:
        return f"{self.path}: {self.message}" if self.path else self.message


class ConfigError(ValueError):
    """Resolved configuration does not satisfy an engine's (or benchmark's) configuration contract."""

    def __init__(self, engine_id: str, issues: tuple[ConfigIssue, ...], *, kind: str = "engine"):
        self.engine_id = engine_id
        self.issues = issues
        super().__init__(f"Invalid configuration for {kind} '{engine_id}': " + "; ".join(str(i) for i in issues))


@dataclass(frozen=True)
class ConfigField:
    name: str
    type: FieldType
    required: bool = False
    default: Any = None
    enum: tuple | None = None
    secret: bool = False
    description: str = ""
    minimum: float | None = None
    maximum: float | None = None
    #: Exclusive lower bound ("exclusiveMinimum"), e.g. for timeouts that must be > 0.
    exclusive_minimum: float | None = None
    #: Exclusive upper bound ("exclusiveMaximum"), e.g. for fractions that must be < 1.
    exclusive_maximum: float | None = None
    min_length: int | None = None
    max_length: int | None = None
    pattern: str | None = None
    #: For "object" fields: keys the object must not contain.
    forbidden_keys: tuple[str, ...] = ()
    #: For "object" fields: match `forbidden_keys` regardless of letter case (for
    #: case-insensitive names such as Snowflake session parameters).
    forbidden_keys_ignore_case: bool = False
    #: For "object" fields: JSON types every value must have, e.g. ("string", "number").
    value_types: tuple[str, ...] = ()
    #: For "array" fields: allowed string items (published as ``items.enum``; items unique).
    item_enum: tuple[str, ...] | None = None

    def __post_init__(self):
        if self.name in (AUTH_FIELD, AUTH_METHOD_FIELD):
            raise ValueError(f"'{self.name}' is reserved for authentication alternatives.")
        if self.secret and self.default is not None:
            raise ValueError(f"Secret field '{self.name}' cannot declare a default value.")

    def to_json_schema(self) -> dict[str, Any]:
        schema: dict[str, Any] = {"type": self.type}
        if self.description:
            schema["description"] = self.description
        if self.default is not None:
            schema["default"] = self.default
        if self.enum is not None:
            schema["enum"] = list(self.enum)
        if self.minimum is not None:
            schema["minimum"] = self.minimum
        if self.maximum is not None:
            schema["maximum"] = self.maximum
        if self.exclusive_minimum is not None:
            schema["exclusiveMinimum"] = self.exclusive_minimum
        if self.exclusive_maximum is not None:
            schema["exclusiveMaximum"] = self.exclusive_maximum
        if self.min_length is not None:
            schema["minLength"] = self.min_length
        if self.max_length is not None:
            schema["maxLength"] = self.max_length
        if self.pattern is not None:
            schema["pattern"] = self.pattern
        if self.forbidden_keys and self.forbidden_keys_ignore_case:
            # Portable (ECMA-262) patterns have no case-insensitive flag: spell each letter as [xX].
            alternatives = "|".join(_case_insensitive(key) for key in sorted(set(self.forbidden_keys)))
            schema["propertyNames"] = {"not": {"pattern": f"^(?:{alternatives})$"}}
        elif self.forbidden_keys:
            schema["propertyNames"] = {"not": {"enum": list(self.forbidden_keys)}}
        if self.value_types:
            schema["additionalProperties"] = {"type": list(self.value_types)}
        if self.item_enum is not None:
            schema["items"] = {"type": "string", "enum": list(self.item_enum)}
            schema["uniqueItems"] = True
            schema["minItems"] = 1
        if self.secret:
            schema["writeOnly"] = True
            schema["x-lakebench-secret"] = True
        return schema


def _case_insensitive(key: str) -> str:
    import re

    return "".join(f"[{c.lower()}{c.upper()}]" if c.isalpha() else re.escape(c) for c in key)


@dataclass(frozen=True)
class AuthAlternative:
    auth_id: str
    fields: tuple[ConfigField, ...]
    description: str = ""

    def to_json_schema(self) -> dict[str, Any]:
        properties: dict[str, Any] = {AUTH_METHOD_FIELD: {"const": self.auth_id}}
        properties.update({f.name: f.to_json_schema() for f in self.fields})
        schema: dict[str, Any] = {
            "type": "object",
            "x-lakebench-auth": self.auth_id,
            "additionalProperties": False,
            "required": [AUTH_METHOD_FIELD] + [f.name for f in self.fields if f.required],
            "properties": properties,
        }
        if self.description:
            schema["description"] = self.description
        return schema


@dataclass(frozen=True)
class ConfigSchema:
    schema_version: int
    fields: tuple[ConfigField, ...]
    auth: tuple[AuthAlternative, ...] = ()
    #: Groups of top-level fields of which at most one may be supplied.
    mutually_exclusive: tuple[tuple[str, ...], ...] = ()
    #: Constraints between fields that JSON Schema cannot express. Each callable receives
    #: the configuration with defaults applied (only after it passed the schema) and
    #: returns value-free issues. They are not part of the published JSON Schema.
    cross_field_checks: tuple[Callable[[Mapping[str, Any]], Sequence[ConfigIssue]], ...] = ()

    def __post_init__(self):
        names = [f.name for f in self.fields]
        if len(set(names)) != len(names):
            raise ValueError("Configuration field names must be unique.")
        auth_ids = [a.auth_id for a in self.auth]
        if len(set(auth_ids)) != len(auth_ids):
            raise ValueError("Authentication alternative IDs must be unique.")
        for group in self.mutually_exclusive:
            unknown = set(group) - set(names)
            if unknown:
                raise ValueError(f"Mutually exclusive group names unknown fields: {sorted(unknown)}")

    def to_json_schema(self, schema_id: str) -> dict[str, Any]:
        properties: dict[str, Any] = {f.name: f.to_json_schema() for f in self.fields}
        required = [f.name for f in self.fields if f.required]
        if self.auth:
            properties[AUTH_FIELD] = {"oneOf": [alternative.to_json_schema() for alternative in self.auth]}
            required.append(AUTH_FIELD)
        schema: dict[str, Any] = {
            "$schema": JSON_SCHEMA_DIALECT,
            "$id": schema_id,
            "type": "object",
            "additionalProperties": False,
            "required": required,
            "properties": properties,
        }
        if self.mutually_exclusive:
            schema["allOf"] = [{"not": {"required": list(group)}} for group in self.mutually_exclusive]
        return schema

    def secret_paths(self) -> tuple[str, ...]:
        """Dotted paths of every secret field, for callers that redact resolved configuration."""
        paths = [f.name for f in self.fields if f.secret]
        for alternative in self.auth:
            paths.extend(f"{AUTH_FIELD}.{f.name}" for f in alternative.fields if f.secret)
        return tuple(sorted(set(paths)))

    def apply_defaults(self, config: Mapping[str, Any]) -> dict[str, Any]:
        """Returns a copy of ``config`` with top-level defaults filled in."""
        resolved = _plain(config, sequences=False)
        for f in self.fields:
            if f.default is not None and f.name not in resolved:
                resolved[f.name] = f.default
        return resolved

    def validate(self, config: Mapping[str, Any], *, engine_id: str, schema_id: str, kind: str = "engine") -> None:
        """Raises `ConfigError` listing every problem; messages never include submitted values."""
        from lakebench.engines.base import MissingDependenciesError

        try:
            import jsonschema
        except ImportError as exc:
            raise MissingDependenciesError(
                "Configuration validation requires `jsonschema`, which is not installed. "
                "Install with `pip install lakebench[api]`."
            ) from exc

        if not isinstance(config, Mapping):
            raise ConfigError(engine_id, (ConfigIssue("", "configuration must be a mapping"),), kind=kind)
        schema = self.to_json_schema(schema_id)
        validator = _strict_validator_class(jsonschema)(schema)
        issues: list[ConfigIssue] = []
        for error in validator.iter_errors(_plain(config)):
            issues.extend(_describe_error(error))
        if not issues:
            resolved = self.apply_defaults(config)
            for check in self.cross_field_checks:
                issues.extend(check(resolved))
        if issues:
            raise ConfigError(engine_id, tuple(sorted(set(issues), key=lambda i: (i.path, i.message))), kind=kind)


def _strict_validator_class(jsonschema):
    """Draft 2020-12 validator whose "integer" rejects floats such as 443.0 and booleans."""
    base = jsonschema.Draft202012Validator
    checker = base.TYPE_CHECKER.redefine(
        "integer", lambda _checker, value: isinstance(value, int) and not isinstance(value, bool)
    )
    return jsonschema.validators.extend(base, type_checker=checker)


def _plain(value: Any, *, sequences: bool = True) -> Any:
    """Converts nested mappings to dicts and, with ``sequences``, tuples to lists.

    Validation needs the shapes JSON Schema types expect. Values handed to engine
    constructors keep their sequence types (connector options may require tuples).
    """
    if isinstance(value, Mapping):
        return {key: _plain(item, sequences=sequences) for key, item in value.items()}
    if sequences and isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


def _path(parts) -> str:
    return ".".join(str(part) for part in parts)


def _describe_error(error) -> list[ConfigIssue]:
    """Translates a jsonschema error into value-free issues."""
    path = _path(error.absolute_path)
    keyword = error.validator
    expected = error.validator_value
    instance = error.instance

    if keyword == "oneOf" and path == AUTH_FIELD:
        return _describe_auth_error(error, instance)
    if keyword == "required":
        present = instance if isinstance(instance, Mapping) else {}
        return [
            ConfigIssue(_path([*error.absolute_path, name]), "is required") for name in expected if name not in present
        ]
    if keyword == "additionalProperties":
        allowed = set(error.schema.get("properties", {}))
        extra = sorted(str(name) for name in instance if name not in allowed) if isinstance(instance, Mapping) else []
        return [ConfigIssue(_path([*error.absolute_path, name]), "is not a recognised field") for name in extra]
    if keyword == "not" and "propertyNames" in error.relative_schema_path:
        return [ConfigIssue(path, f"must not contain the key {instance!r}; use the named field instead")]
    if keyword == "not" and isinstance(expected, Mapping) and "required" in expected:
        return [ConfigIssue(path, f"set at most one of {sorted(expected['required'])}")]
    messages = {
        "type": lambda: f"must be of type {expected}",
        "enum": lambda: f"must be one of {list(expected)}",
        "const": lambda: f"must be {expected!r}",
        "minimum": lambda: f"must be >= {expected}",
        "minLength": lambda: f"must have length >= {expected}",
        "maxLength": lambda: f"must have length <= {expected}",
        "maximum": lambda: f"must be <= {expected}",
        "exclusiveMaximum": lambda: f"must be < {expected}",
        "exclusiveMinimum": lambda: f"must be > {expected}",
        "pattern": lambda: f"must match pattern {expected!r}",
    }
    message = messages.get(keyword, lambda: f"fails '{keyword}' constraint")()
    return [ConfigIssue(path, message)]


def _describe_auth_error(error, auth: Any) -> list[ConfigIssue]:
    alternatives = error.validator_value
    methods = [alternative.get("x-lakebench-auth") for alternative in alternatives]
    if not isinstance(auth, Mapping):
        return [ConfigIssue(AUTH_FIELD, "must be of type object")]
    method = auth.get(AUTH_METHOD_FIELD)
    if method not in methods:
        return [ConfigIssue(f"{AUTH_FIELD}.{AUTH_METHOD_FIELD}", f"must be one of {methods}")]
    index = methods.index(method)
    issues: list[ConfigIssue] = []
    for sub_error in error.context or ():
        if sub_error.relative_schema_path and sub_error.relative_schema_path[0] == index:
            issues.extend(_describe_error(sub_error))
    return issues or [ConfigIssue(AUTH_FIELD, f"does not satisfy authentication method {method!r}")]
