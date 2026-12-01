"""Expand upstream customization points, then render the parsed SQL for an engine.

The template expansion follows the pinned bench/src/dialect.rs. Canonical files
are never edited. Quoted strings, identifiers and SQL comments are opaque.
"""

import re
from functools import lru_cache

import sqlglot
from sqlglot import exp
from sqlglot.dialects.spark import Spark as SparkDialect
from sqlglot.errors import ErrorLevel
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify_columns import qualify_columns
from sqlglot.optimizer.qualify_tables import qualify_tables

from ._resources import source_schema


class DBOlympicsE6(SparkDialect):
    """Spark-compatible rendering with e6data's native temporal function signatures.

    e6data uses DATE_DIFF(unit, start, end), TIMESTAMP_ADD(unit, amount, ts),
    and TIMESTAMP_DIFF(end, start, unit). Keep these calls opaque when
    inspecting/reparsing rendered SQL, rather than applying Spark's signatures.
    """

    class Parser(SparkDialect.Parser):
        FUNCTIONS = {
            **SparkDialect.Parser.FUNCTIONS,
            **{
                name: (lambda args, name=name: exp.Anonymous(this=name, expressions=args))
                for name in ("DATE_DIFF", "TIMESTAMP_DIFF", "TIMESTAMP_ADD")
            },
        }


POINTS = {
    "date_diff_days": (("a", "b"), "(CAST({b} AS DATE) - CAST({a} AS DATE))"),
    "year_month": (("x",), "to_char({x}, 'YYYY-MM')"),
    "date_trunc": (("unit", "x"), "date_trunc({unit}, {x})"),
    "fetch_first": (("n",), "FETCH FIRST {n} ROWS ONLY"),
    "bool_or": (("x",), "BOOL_OR({x})"),
    "percentile_cont": (("p", "x"), "PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {x})"),
    "percentile_cont_filter": (
        ("p", "x", "condition"),
        "PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {x}) FILTER (WHERE {condition})",
    ),
    "string_agg_sorted": (("x", "sep"), "STRING_AGG({x}, {sep} ORDER BY {x})"),
    "string_agg_distinct_sorted": (("x", "sep"), "STRING_AGG(DISTINCT {x}, {sep} ORDER BY {x})"),
    "count_distinct_pair": (("a", "b"), "COUNT(DISTINCT ({a}, {b}))"),
    "equals_any": (
        ("x", "arr"),
        "{x} IN (SELECT dbo_unnest.dbo_element FROM UNNEST({arr}) AS dbo_unnest(dbo_element))",
    ),
    "add_minutes": (("ts", "n"), "{ts} + {n} * INTERVAL '1 minute'"),
    "whole_days_between": (("a", "b"), "EXTRACT(DAY FROM {b} - {a})"),
    "timestamp_midpoint": (("a", "b"), "{a} + ({b} - {a}) * 0.5"),
    "seconds_between": (("a", "b"), "CAST(EXTRACT(EPOCH FROM ({b} - {a})) AS NUMERIC(18,6))"),
    "count_distinct_over": (("x", "window"), "COUNT(DISTINCT {x}) OVER ({window})"),
}

# Keep temporal and array operations recognizable until after source parsing.
_E6_TEMPLATES = {
    "date_diff_days": "DBO_DATE_DAYS({a}, {b})",
    "seconds_between": "DBO_SECONDS({a}, {b})",
    "whole_days_between": "DBO_WHOLE_DAYS({a}, {b})",
    "timestamp_midpoint": "DBO_MIDPOINT({a}, {b})",
    "add_minutes": "DBO_ADD_MINUTES({ts}, {n})",
    "equals_any": "DBO_ARRAY_MEMBER({x}, {arr})",
}
_TOKENS = re.compile(r"--[^\n]*(?:\n|$)|/\*.*?\*/|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|\{\{|\}\}|.", re.DOTALL)


def expand_templates(sql: str, e6data: bool = False) -> str:
    while True:
        tokens = list(_TOKENS.finditer(sql))
        opens = []
        for index, token in enumerate(tokens):
            if token.group() == "{{":
                opens.append(index)
            elif token.group() == "}}":
                if not opens:
                    raise ValueError("Closing placeholder without opening placeholder.")
                start = opens[-1]
                body = sql[tokens[start].end() : token.start()].strip()
                match = re.fullmatch(r"(\w+)\s*\((.*)\)", body, flags=re.DOTALL)
                if match is None or match[1] not in POINTS:
                    raise ValueError(f"Unknown or malformed dbOlympics placeholder: {body}")
                arguments, begin, depth = [], 0, 0
                text = match[2]
                for part in _TOKENS.finditer(text):
                    if part.group() in ("(", "["):
                        depth += 1
                    elif part.group() in (")", "]"):
                        depth -= 1
                    elif part.group() == "," and depth == 0:
                        arguments.append(text[begin : part.start()].strip())
                        begin = part.end()
                arguments.append(text[begin:].strip())
                parameters, template = POINTS[match[1]]
                if len(arguments) != len(parameters) or depth != 0 or any(not arg for arg in arguments):
                    raise ValueError(f"Invalid arguments for {match[1]}.")
                values = dict(zip(parameters, arguments))
                if "window" in values:
                    window = values["window"].strip()
                    values["window"] = (
                        window[1:-1].strip() if window.startswith("(") and window.endswith(")") else window
                    )
                if e6data:
                    template = _E6_TEMPLATES.get(match[1], template)
                rendered = re.sub(r"\{(\w+)\}", lambda value: values[value[1]], template)
                sql = sql[: tokens[start].start()] + rendered + sql[token.end() :]
                break
        else:
            if opens:
                raise ValueError("Unclosed dbOlympics placeholder.")
            return sql


def _type_sql(kind: dict) -> str:
    name = kind["name"]
    if name == "decimal":
        return f"DECIMAL({kind['precision']},{kind['scale']})"
    if name == "array":
        return f"{_type_sql(kind['element'])}[]"
    return name.upper()


@lru_cache(maxsize=1)
def query_schema() -> dict:
    return {
        table["name"]: {c["name"]: _type_sql(c["type"]) for c in table["columns"]}
        for table in source_schema()["tables"]
    }


def _e6_operations(expression: exp.Expression) -> exp.Expression:
    def function(name, *args):
        return exp.Anonymous(this=name, expressions=list(args))

    def cast_number(value):
        return exp.Cast(this=value, to=exp.DataType.build("DECIMAL(18,6)"))

    def microseconds(a, b):
        return function("TIMESTAMP_DIFF", b.copy(), a.copy(), exp.Literal.string("MICROSECOND"))

    def replace(node):
        if isinstance(node, exp.WithinGroup) and isinstance(node.this, exp.PercentileCont):
            # Spark's stock renderer substitutes an approximate percentile.
            # Preserve the exact ordered-set aggregate required by upstream.
            node.set("this", function("PERCENTILE_CONT", node.this.this.copy()))
        if not isinstance(node, exp.Anonymous) or not node.name.startswith("DBO_"):
            return node
        a, b = node.expressions
        if node.name == "DBO_DATE_DAYS":
            days = function(
                "DATE_DIFF",
                exp.Literal.string("DAY"),
                exp.Cast(this=a.copy(), to=exp.DataType.build("DATE")),
                exp.Cast(this=b.copy(), to=exp.DataType.build("DATE")),
            )
            return exp.Cast(this=days, to=exp.DataType.build("BIGINT"))
        if node.name == "DBO_SECONDS":
            return cast_number(exp.Div(this=microseconds(a, b), expression=cast_number(exp.Literal.number(1000000))))
        if node.name == "DBO_WHOLE_DAYS":
            days = exp.Div(this=microseconds(a, b), expression=cast_number(exp.Literal.number(86400000000)))
            # EXTRACT(DAY FROM interval) truncates towards zero, including for negative intervals.
            days = exp.Case(
                ifs=[
                    exp.If(
                        this=exp.LT(this=days.copy(), expression=exp.Literal.number(0)), true=exp.Ceil(this=days.copy())
                    )
                ],
                default=exp.Floor(this=days),
            )
            return exp.Cast(this=days, to=exp.DataType.build("BIGINT"))
        if node.name == "DBO_MIDPOINT":
            # Interval multiplication rounds half microseconds to even.
            # Ordinary ROUND would silently round ties away from zero.
            floor = exp.Floor(this=exp.Div(this=microseconds(a, b), expression=cast_number(exp.Literal.number(2))))
            odd_floor = exp.NEQ(
                this=exp.Mod(this=floor.copy(), expression=exp.Literal.number(2)), expression=exp.Literal.number(0)
            )
            odd_delta = exp.NEQ(
                this=exp.Mod(this=microseconds(a, b), expression=exp.Literal.number(2)),
                expression=exp.Literal.number(0),
            )
            half = exp.Add(
                this=floor,
                expression=exp.Case(
                    ifs=[exp.If(this=exp.and_(odd_floor, odd_delta), true=exp.Literal.number(1))],
                    default=exp.Literal.number(0),
                ),
            )
            return function(
                "TIMESTAMP_ADD",
                exp.Literal.string("MICROSECOND"),
                exp.Cast(this=half, to=exp.DataType.build("BIGINT")),
                a.copy(),
            )
        if node.name == "DBO_ADD_MINUTES":
            return function("TIMESTAMP_ADD", exp.Literal.string("MINUTE"), b.copy(), a.copy())
        if node.name == "DBO_ARRAY_MEMBER":
            return function("ARRAY_CONTAINS", b.copy(), a.copy())
        raise ValueError(f"Unknown internal dbOlympics operation: {node.name}")

    # transform() does not descend into a node it has just replaced, so nested
    # operations need further passes until no internal DBO_* call remains.
    while True:
        expression = expression.transform(replace)
        if not any(node.name.startswith("DBO_") for node in expression.find_all(exp.Anonymous)):
            return expression


def render_query(sql: str, engine, schema: str = None, catalog: str = None) -> str:
    from ...engines.e6data import E6Data

    is_e6 = isinstance(engine, E6Data) or (isinstance(engine, type) and issubclass(engine, E6Data))
    expression = sqlglot.parse_one(expand_templates(sql, e6data=is_e6), read="postgres")
    if is_e6:
        expression = _e6_operations(expression)
        qualify_columns(
            expression, schema=query_schema(), expand_alias_refs=False, expand_stars=False, infer_schema=False
        )
        annotate_types(expression, schema=query_schema(), dialect="postgres")
    expression = qualify_tables(expression, db=schema, catalog=catalog, dialect="postgres")
    return expression.sql(
        DBOlympicsE6 if is_e6 else engine.SQLGLOT_DIALECT, pretty=True, unsupported_level=ErrorLevel.RAISE
    )
