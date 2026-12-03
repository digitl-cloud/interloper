"""The organisation's semantic layer: its campaign groups and exclusions, compiled into every recipe.

The rules are the rows of the ``campaign_semantic_layer`` source's ``campaign_groups`` table, read once per recipe
run. A rule matches a campaign whose name contains its pattern, case-insensitively and literally (no wildcards). A
campaign belongs to the group of the first matching rule that names a group, ordered by priority (lowest first, none
last), then pattern, then group, so the same rules always give the same group; a campaign no such rule matches is
``Ungrouped``. A campaign that any rule marked ``exclude`` matches is left out of every number, whatever its group.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import cached_property
from typing import Any, cast

import ibis
import ibis.expr.types as ir

__all__ = ["CAMPAIGN_GROUP", "UNGROUPED", "GroupRule", "SemanticLayer"]

CAMPAIGN_GROUP = "campaign_group"
UNGROUPED = "Ungrouped"


@dataclass(frozen=True)
class GroupRule:
    """One row of the rules: a pattern, the group it assigns, whether it excludes, and its rank."""

    pattern: str
    campaign_group: str | None
    exclude: bool
    priority: int | None

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> GroupRule | None:
        """Read one row of the ``campaign_groups`` table.

        Args:
            row: The row, by column name; any column may be missing or NULL.

        Returns:
            The rule, or ``None`` when its pattern is empty or blank, since it matches nothing. A blank group is no
            group, and a NULL ``exclude`` does not exclude.
        """
        pattern = row.get("pattern")
        if not isinstance(pattern, str) or not pattern.strip():
            return None
        group = row.get("campaign_group")
        priority = row.get("priority")
        return cls(
            pattern=pattern,
            campaign_group=group if isinstance(group, str) and group.strip() else None,
            exclude=bool(row.get("exclude")),
            priority=int(priority) if priority is not None else None,
        )

    @property
    def rank(self) -> tuple[bool, int, str, str]:
        """The rule's place among the rules: by priority, none last, then by pattern and group.

        Returns:
            A key whose order is total over distinct rules.
        """
        return (self.priority is None, self.priority or 0, self.pattern.lower(), self.campaign_group or "")

    def matches(self, name: ir.StringValue) -> ir.BooleanValue:
        """Build the condition that a lower-cased campaign name contains the pattern.

        Args:
            name: The campaign name, already lower-cased.

        Returns:
            The condition, NULL when the name is.
        """
        return name.contains(self.pattern.lower())


@dataclass(frozen=True)
class SemanticLayer:
    """The organisation's campaign rules, ranked, as the recipe compiler applies them."""

    rules: tuple[GroupRule, ...]

    @classmethod
    def from_rows(cls, rows: list[dict[str, Any]]) -> SemanticLayer:
        """Read the rules from the rows of the ``campaign_groups`` table, dropping those without a pattern.

        Args:
            rows: The table's rows, by column name.

        Returns:
            The layer, its rules in rank order.
        """
        rules = (GroupRule.from_row(row) for row in rows)
        return cls(rules=tuple(sorted((rule for rule in rules if rule is not None), key=lambda rule: rule.rank)))

    @cached_property
    def groups(self) -> list[str]:
        """The groups a campaign can fall into: every group a rule names, and ``Ungrouped``.

        Returns:
            The group names, sorted, ``Ungrouped`` last.
        """
        named = {rule.campaign_group for rule in self.rules if rule.campaign_group is not None and not rule.exclude}
        return [*sorted(named - {UNGROUPED}), UNGROUPED]

    @cached_property
    def exclusions(self) -> int:
        """How many rules exclude the campaigns they match.

        Returns:
            The number of ``exclude`` rules.
        """
        return sum(rule.exclude for rule in self.rules)

    def group(self, name: ir.StringValue) -> ibis.Value:
        """Build a campaign's group from its name: the first ranked rule naming a group that matches it.

        Args:
            name: The campaign name; a NULL name is ``Ungrouped``.

        Returns:
            The group expression.
        """
        lowered = name.lower()
        cases = [(rule.matches(lowered), rule.campaign_group) for rule in self.rules if rule.campaign_group is not None]
        if not cases:
            return ibis.literal(UNGROUPED)
        return ibis.cases(*cases, else_=UNGROUPED)

    def excluded(self, name: ir.StringValue) -> ir.BooleanValue:
        """Build whether a campaign is excluded: any ``exclude`` rule matches its name.

        Args:
            name: The campaign name; a NULL name is never excluded.

        Returns:
            The condition, never NULL.
        """
        lowered = name.lower()
        conditions = [rule.matches(lowered) for rule in self.rules if rule.exclude]
        never = ibis.literal(False)
        if not conditions:
            return cast(ir.BooleanValue, never)
        return cast(ir.BooleanValue, ibis.or_(*conditions)).fill_null(never)
