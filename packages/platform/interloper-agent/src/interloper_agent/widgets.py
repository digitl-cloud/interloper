"""The agent's widget tool: a recipe's result the app draws as a chart card in the conversation."""

from __future__ import annotations

from typing import Literal

from interloper_toolkit import ToolkitContext
from interloper_toolkit.data import run_recipe
from interloper_toolkit.models import ToolError
from interloper_toolkit.recipe import Recipe, RecipeResult
from pydantic import BaseModel


class Widget(BaseModel):
    """A titled recipe with the chart to draw it as, and the rows it returned."""

    status: Literal["success"] = "success"
    title: str
    chart: Literal["kpi", "line", "bar", "table"]
    recipe: Recipe
    result: RecipeResult


def show_widget(
    ctx: ToolkitContext, title: str, chart: Literal["kpi", "line", "bar", "table"], recipe: Recipe
) -> Widget | ToolError:
    """Show the user the answer to a data question as a chart card in the conversation.

    Use this whenever the user asks to see, chart, compare or track numbers, and prefer it to a text table for
    anything visual. It runs the recipe exactly like run_recipe (call describe_vocabulary first when unsure what data
    exists) and the app draws the result. The user can save the card to a dashboard, where it keeps refreshing, so
    give it a short title that says what it shows.

    Pick the chart from the recipe's shape: kpi for one number with no dimensions; line for a trend over date or
    date:week; bar for comparing categories such as platforms or campaign groups; table for rankings or several
    metrics side by side.

    When the tool refuses the recipe, explain the refusal to the user and never work around it by computing the
    numbers yourself or changing what was asked.
    """
    result = run_recipe(ctx, recipe)
    if isinstance(result, ToolError):
        return result
    return Widget(title=title, chart=chart, recipe=recipe, result=result)
