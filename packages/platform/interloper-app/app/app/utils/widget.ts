import type { LineageNode, RecipeColumn, RecipeResult, WidgetChart } from '~/types/dashboard'

/** What an empty value shows as. */
export const EMPTY_VALUE = '–'

const LOCALE = 'en-GB'

/** The columns a widget shows: helper columns (`_present`, …) stay hidden. */
export function visibleColumns(result: RecipeResult): RecipeColumn[] {
    return result.columns.filter(column => !column.name.startsWith('_'))
}

/** The currency of a money value: the column's one currency, else the row's own. */
function currencyOf(column: RecipeColumn, row?: Record<string, unknown>): string | null {
    const own = row?.currency
    return column.currency ?? (typeof own === 'string' && own ? own : null)
}

/**
 * A cell as text: money in its currency, CTR as a percentage, other ratios to
 * two decimals, counts with grouping, a date as a calendar day; an empty value
 * as the dash.
 */
export function formatValue(column: RecipeColumn, value: unknown, row?: Record<string, unknown>, compact = false): string {
    if (value === null || value === undefined || value === '') return EMPTY_VALUE
    if (column.role === 'dimension') {
        if (column.name === 'date' && typeof value === 'string') return formatCalendarDay(value, { year: false })
        return String(value)
    }
    const number = Number(value)
    if (!Number.isFinite(number)) return String(value)
    const notation = compact ? 'compact' as const : 'standard' as const
    if (column.unit === 'money') {
        const currency = currencyOf(column, row)
        if (currency) {
            try {
                return new Intl.NumberFormat(LOCALE, { style: 'currency', currency, notation, maximumFractionDigits: compact ? 1 : 2 }).format(number)
            }
            catch { /* an unknown currency code falls through to a plain number */ }
        }
        return new Intl.NumberFormat(LOCALE, { notation, minimumFractionDigits: compact ? 0 : 2, maximumFractionDigits: compact ? 1 : 2 }).format(number)
    }
    if (column.unit === 'ratio') {
        if (column.name === 'ctr') return new Intl.NumberFormat(LOCALE, { style: 'percent', maximumFractionDigits: 2 }).format(number)
        return new Intl.NumberFormat(LOCALE, { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(number)
    }
    return new Intl.NumberFormat(LOCALE, { notation, maximumFractionDigits: compact ? 1 : 2 }).format(number)
}

/** The axes a chart draws, inferred from the result: x the date or first dimension, series the next, y the first metric. */
export interface WidgetAxes {
    x: RecipeColumn | null
    series: RecipeColumn | null
    y: RecipeColumn | null
}

export function widgetAxes(result: RecipeResult): WidgetAxes {
    const columns = visibleColumns(result)
    const dimensions = columns.filter(column => column.role === 'dimension')
    const x = dimensions.find(column => column.name === 'date') ?? dimensions[0] ?? null
    return {
        x,
        series: dimensions.find(column => column !== x) ?? null,
        y: columns.find(column => column.role === 'metric') ?? null,
    }
}

/** The chart a result can be drawn as: a chart with no axis to draw on falls back to a KPI or a table. */
export function drawableChart(chart: WidgetChart, result: RecipeResult): WidgetChart {
    const { x, y } = widgetAxes(result)
    if (!y) return 'table'
    if ((chart === 'line' || chart === 'bar') && !x) return result.rows.length > 1 ? 'table' : 'kpi'
    return chart
}

/** One line per note a result carries: metrics some platforms lack, the organisation's definitions behind a column, rows cut off. */
export function resultNotes(result: RecipeResult): string[] {
    const columns = visibleColumns(result)
    const notes = columns
        .filter(column => column.unavailable_on.length)
        .map(column => `${column.label}: not published by ${column.unavailable_on.join(', ')}`)
    const definitions = new Set(columns.flatMap(column => column.organisation_definitions ?? []))
    for (const definition of definitions) notes.push(`Per your organisation's definition: ${definition}`)
    if (result.truncated) notes.push(`Showing the first ${result.rows.length} rows`)
    return notes
}

/** The days a result or a lineage covers, "1 Nov → 30 Nov 2026". */
export function resultRange(result: { start: string, end: string }): string {
    const sameYear = result.start.slice(0, 4) === result.end.slice(0, 4)
    return `${formatCalendarDay(result.start, { year: !sameYear })} → ${formatCalendarDay(result.end)}`
}

/** A platform key as words, "facebook_ads" as "Facebook ads". */
export function platformName(platform: string): string {
    const spaced = platform.replace(/_/g, ' ')
    return spaced.charAt(0).toUpperCase() + spaced.slice(1)
}

/** A lineage node's value as text, formatted like the metric column it stands for. */
export function lineageValue(node: LineageNode): string {
    const column: RecipeColumn = {
        name: node.kind === 'metric' ? node.name : '',
        label: node.label,
        role: 'metric',
        unit: node.unit,
        unavailable_on: [],
        currency: node.currency,
    }
    return formatValue(column, node.value)
}

/** Where a platform's part of a metric comes from, as the tree's quiet note. */
export function lineageProvenance(node: LineageNode): string | null {
    if (node.source_metric) return `through your mapping: ${node.source_metric.replace(/_/g, ' ')}`
    if (node.provenance === 'not published') return 'not published'
    return null
}
