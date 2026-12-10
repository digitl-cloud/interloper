/** How a widget draws its recipe's result; `lineage` explains the recipe's one metric as a tree. */
export type WidgetChart = 'kpi' | 'line' | 'bar' | 'table' | 'lineage'

/** A recipe as the API stores and runs it; the app never builds one, only passes it back. */
export type Recipe = Record<string, unknown>

/** One result column: what it holds and how to format it. */
export interface RecipeColumn {
    name: string
    label: string
    role: 'metric' | 'dimension'
    unit: 'money' | 'count' | 'ratio' | null
    /** The selected platforms that do not publish this column. */
    unavailable_on: string[]
    /** The one currency of a money column; `null` when each row carries its own `currency`. */
    currency: string | null
    /** The organisation's own definitions behind this column ("bing_ads: conversions counted as purchases"). */
    organisation_definitions?: string[]
}

/** The rows a recipe returned, its columns, and the days and platforms it covered. */
export interface RecipeResult {
    status: 'success'
    columns: RecipeColumn[]
    rows: Record<string, unknown>[]
    start: string
    end: string
    platforms: string[]
    recipe: Recipe
    truncated: boolean
}

/**
 * One step of a metric's lineage: a metric with its value (a derived one with its formula, its
 * numerator and denominator as children), or one platform's part of a base metric with where it
 * comes from: `native`, `mapped from <source_metric>` or `not published` (its value then `null`).
 */
export interface LineageNode {
    name: string
    label: string
    kind: 'metric' | 'platform'
    unit: 'money' | 'count' | 'ratio' | null
    value: number | null
    currency: string | null
    formula: string | null
    provenance: string | null
    /** The platform's own column an organisation's mapping reads. */
    source_metric: string | null
    children: LineageNode[]
}

/** How a metric is built over a recipe's scope, and the organisation's definitions the tree relies on. */
export interface MetricLineage {
    status: 'success'
    metric: string
    root: LineageNode
    start: string
    end: string
    platforms: string[]
    recipe: Recipe
    organisation_definitions: string[]
}

/** A widget saved on a dashboard: a titled recipe and how to draw it. */
export interface DashboardWidget {
    id: string
    title: string
    chart: WidgetChart
    recipe: Recipe
}

export interface Dashboard {
    id: string
    name: string
    widgets: DashboardWidget[]
    created_by: string | null
    created_at: string | null
    updated_at: string | null
}

/** The `show_widget` tool's output: the widget, a refusal, or an output history elided. */
export type ShowWidgetOutput =
    | { status: 'success', title: string, chart: WidgetChart, recipe: Recipe, result: RecipeResult | MetricLineage }
    | { status: 'error', error: string }
    | { status: 'elided', message: string, title: string, chart: WidgetChart, recipe: Recipe }

/** A widget's state while it runs: its result (a lineage widget's tree), or why it has none. */
export interface WidgetState {
    result: RecipeResult | null
    lineage: MetricLineage | null
    loading: boolean
    /** The API refused the recipe: a deliberate answer, not a failure. */
    refusal: string | null
    /** The run failed to load. */
    error: unknown
}
