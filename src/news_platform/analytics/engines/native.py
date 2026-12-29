"""Native physical execution for the dashboard workload. Identifiers supplied by plans only."""

from dataclasses import dataclass


@dataclass
class Plan:
    table: str
    fields: tuple
    filters: tuple = ()
    # left field, right table, right field, right predicates
    semi: tuple | None = None
    # alias -> (function, column). When present fields are group keys.
    measures: dict | None = None
    order: tuple = ()
    page: tuple | None = None
