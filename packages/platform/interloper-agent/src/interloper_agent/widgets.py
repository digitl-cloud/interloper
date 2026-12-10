"""The agent's widget tool: a recipe's result, or a metric's lineage, the app draws as a card in the conversation."""

from __future__ import annotations

from typing import Literal

from interloper_toolkit import ToolkitContext
from interloper_toolkit.data import explain_metric, run_recipe
from interloper_toolkit.models import ToolError
from interloper_toolkit.recipe import MetricLineage, Recipe, RecipeResult
from pydantic import BaseModel, ValidationError

Chart = Literal["kpi", "line", "bar", "table", "lineage"]


class Widget(BaseModel):
    """A titled recipe with the chart to draw it as, and what it returned: its rows, or a ``lineage`` chart's tree."""

    status: Literal["success"] = "success"
    title: str
    chart: Chart
    recipe: Recipe
    result: RecipeResult | MetricLineage


def show_widget(ctx: ToolkitContext, title: str, chart: Chart, recipe: Recipe) -> Widget | ToolError:
    """Show the user the answer to a data question as a chart card in the conversation.

    Use this whenever the user asks to see, chart, compare or track numbers, and prefer it to a text table for
    anything visual. It runs the recipe exactly like run_recipe (call describe_vocabulary first when unsure what data
    exists) and the app draws the result. The user can save the card to a dashboard, where it keeps refreshing, so
    give it a short title that says what it shows.

    Pick the chart from the recipe's shape: kpi for one number with no dimensions; line for a trend over date or
    date:week; bar for comparing categories such as platforms or campaign groups; table for rankings or several
    metrics side by side.

    For "how is X built", "where does X come from" or "explain X", use lineage with a recipe whose one metric is X
    (a base metric, a derived one such as roas, or an organisation KPI): the card shows X's value and formula, its
    numerator and denominator, and each platform's part with where it comes from (native, the organisation's
    mapping, or not published). The recipe's platforms, filters and date_range scope it; dimensions are ignored.

    When the tool refuses the recipe, explain the refusal to the user and never work around it by computing the
    numbers yourself or changing what was asked.
    """
    if chart == "lineage":
        try:
            recipe = Recipe.model_validate(recipe)
        except ValidationError as error:
            return ToolError.from_invalid_recipe(error)
        if len(recipe.metrics) != 1:
            return ToolError(error="a lineage widget explains one metric: give the recipe exactly one")
        result = explain_metric(ctx, recipe.metrics[0], recipe.date_range, recipe.platforms, recipe.filters)
    else:
        result = run_recipe(ctx, recipe)
    if isinstance(result, ToolError):
        return result
    return Widget(title=title, chart=chart, recipe=recipe, result=result)
