"""Tests for ``interloper_agent.widgets``."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from interloper_toolkit import ToolkitContext
from interloper_toolkit.models import ToolError
from interloper_toolkit.recipe import DateRange, LineageNode, MetricLineage, Recipe, RecipeResult
from interloper_toolkit.recipe.result import ColumnMeta
from pydantic_ai import Agent, DeferredToolRequests
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from interloper_agent import widgets
from interloper_agent.toolset import toolset

RECIPE = Recipe(metrics=["cost"], date_range=DateRange(relative="last_7_days"))
RESULT = RecipeResult(
    columns=[ColumnMeta(name="cost", label="Cost", role="metric", unit="currency", unavailable_on=[], currency="EUR")],
    rows=[{"cost": Decimal("12.5")}],
    start=date(2026, 11, 26),
    end=date(2026, 12, 2),
    platforms=["facebook_ads"],
    recipe=RECIPE,
    truncated=False,
)


class TestShowWidget:
    def test_a_successful_recipe_returns_the_widget_with_its_result(self, ctx: ToolkitContext, monkeypatch):
        monkeypatch.setattr(widgets, "run_recipe", lambda context, recipe: RESULT)

        widget = widgets.show_widget(ctx, "Spend", "kpi", RECIPE)

        assert isinstance(widget, widgets.Widget)
        assert (widget.status, widget.title, widget.chart, widget.recipe) == ("success", "Spend", "kpi", RECIPE)
        assert widget.result == RESULT

    def test_a_refused_recipe_returns_the_error_unchanged(self, ctx: ToolkitContext, monkeypatch):
        refusal = ToolError(error="Money in several currencies: add 'currency' as a dimension")
        monkeypatch.setattr(widgets, "run_recipe", lambda context, recipe: refusal)

        assert widgets.show_widget(ctx, "Spend", "kpi", RECIPE) is refusal

    @pytest.mark.parametrize("outcome", ["widget", "refusal"])
    def test_the_agent_hands_the_app_json_with_the_recipe_and_the_result(
        self, ctx: ToolkitContext, monkeypatch, outcome: str
    ):
        refusal = ToolError(error="nope")
        monkeypatch.setattr(widgets, "run_recipe", lambda context, recipe: RESULT if outcome == "widget" else refusal)
        arguments = {
            "title": "Spend",
            "chart": "kpi",
            "recipe": {"metrics": ["cost"], "date_range": {"relative": "last_7_days"}},
        }

        def call(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            if len(messages) == 1:
                return ModelResponse(parts=[ToolCallPart("show_widget", arguments)])
            return ModelResponse(parts=[TextPart("done")])

        agent = Agent[ToolkitContext, str | DeferredToolRequests](
            FunctionModel(call), deps_type=ToolkitContext, output_type=[str, DeferredToolRequests], toolsets=[toolset()]
        )

        result = agent.run_sync("show spend", deps=ctx)

        [part] = [p for m in result.all_messages() for p in m.parts if isinstance(p, ToolReturnPart)]
        content: Any = part.content
        if outcome == "refusal":
            assert content == {"status": "error", "error": "nope"}
        else:
            assert content["status"] == "success"
            assert (content["title"], content["chart"]) == ("Spend", "kpi")
            assert content["recipe"]["metrics"] == ["cost"]
            assert content["result"]["rows"] == [{"cost": "12.5"}]


LINEAGE = MetricLineage(
    metric="cost",
    root=LineageNode(name="cost", label="Cost", kind="metric", unit="money", value=12.5, currency="EUR"),
    start=date(2026, 11, 26),
    end=date(2026, 12, 2),
    platforms=["facebook_ads"],
    recipe=RECIPE,
    organisation_definitions=[],
)


class TestLineageWidget:
    def test_a_lineage_chart_explains_the_recipes_one_metric_in_its_scope(self, ctx: ToolkitContext, monkeypatch):
        calls: list[tuple[Any, ...]] = []

        def fake_explain(context: ToolkitContext, *args: Any) -> MetricLineage:
            calls.append(args)
            return LINEAGE

        monkeypatch.setattr(widgets, "explain_metric", fake_explain)
        recipe = Recipe(metrics=["cost"], platforms=["facebook_ads"], date_range=DateRange(relative="last_30_days"))

        widget = widgets.show_widget(ctx, "How cost is built", "lineage", recipe)

        assert isinstance(widget, widgets.Widget)
        assert (widget.chart, widget.recipe, widget.result) == ("lineage", recipe, LINEAGE)
        assert calls == [("cost", recipe.date_range, ["facebook_ads"], [])]

    def test_a_lineage_chart_needs_exactly_one_metric(self, ctx: ToolkitContext):
        recipe = Recipe(metrics=["cost", "clicks"], date_range=DateRange(relative="last_7_days"))

        refusal = widgets.show_widget(ctx, "Both", "lineage", recipe)

        assert isinstance(refusal, ToolError)
        assert "exactly one" in refusal.error

    def test_a_lineage_refusal_returns_the_error_unchanged(self, ctx: ToolkitContext, monkeypatch):
        refusal = ToolError(error="cost mixes CHF and EUR; add 'currency' as a dimension")
        monkeypatch.setattr(widgets, "explain_metric", lambda *args: refusal)

        assert widgets.show_widget(ctx, "Cost", "lineage", RECIPE) is refusal
