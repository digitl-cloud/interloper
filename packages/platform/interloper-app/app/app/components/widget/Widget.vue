<script setup lang="ts">
/**
 * A recipe's result drawn as its widget: a KPI tile, a line or bar chart, a
 * table, or a metric's lineage tree, in a card titled with the widget and the days it covers. The chat
 * card and the dashboard both draw through it, so both show the same numbers
 * the same way. Without a result it shows why: still loading, the API's
 * refusal (a deliberate answer), or a failed load (with Retry when given).
 * The `actions` slot sits in the card's header.
 */
import { h } from 'vue'
import type { TableColumn } from '@nuxt/ui'
import VChart from 'vue-echarts'
import { BarChart, LineChart } from 'echarts/charts'
import { GridComponent, LegendComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import { use } from 'echarts/core'
import type { MetricLineage, RecipeResult, WidgetChart } from '~/types/dashboard'

use([CanvasRenderer, LineChart, BarChart, GridComponent, LegendComponent, TooltipComponent])

const props = defineProps<{
    title: string
    chart: WidgetChart
    result?: RecipeResult | null
    /** A `lineage` widget's tree, in place of a result. */
    lineage?: MetricLineage | null
    loading?: boolean
    /** The API refused the recipe, with its reason. */
    refusal?: string | null
    /** The run failed. */
    error?: unknown
    onRetry?: () => void
}>()

defineSlots<{
    actions?: () => unknown
}>()

const appConfig = useAppConfig()
const theme = useChartTheme()

const CHART_HEIGHT = 240
/** Series colours: the blue scale's steps, far enough apart to tell lines apart, then the neutral ink. */
const SERIES_COLORS = [
    'var(--color-blue-500)',
    'var(--color-blue-300)',
    'var(--color-blue-800)',
    'var(--color-blue-200)',
    'var(--color-blue-600)',
    'var(--ui-text-muted)',
]

const drawn = computed<WidgetChart>(() => props.result ? drawableChart(props.chart, props.result) : props.chart)
const axes = computed(() => props.result ? widgetAxes(props.result) : null)
const notes = computed(() => {
    if (props.chart === 'lineage') {
        return (props.lineage?.organisation_definitions ?? []).map(definition => `Per your organisation's definition: ${definition}`)
    }
    return props.result ? resultNotes(props.result) : []
})
/** What the card draws: the lineage tree for a lineage widget, the result otherwise. */
const drawable = computed(() => props.chart === 'lineage' ? props.lineage : props.result)

/** The KPI: the first metric of the first row. */
const kpi = computed(() => {
    const y = axes.value?.y
    const row = props.result?.rows[0]
    if (!y) return null
    return { label: y.label, value: row ? formatValue(y, row[y.name], row) : EMPTY_VALUE }
})

/** The chart's categories and one series per value of the series dimension (one series without it). */
const plot = computed(() => {
    const result = props.result
    const { x, series, y } = axes.value ?? {}
    if (!result || !x || !y) return null

    const categories: string[] = []
    const seen = new Set<string>()
    const bySeries = new Map<string, Map<string, number>>()
    for (const row of result.rows) {
        const key = String(row[x.name] ?? '')
        if (!seen.has(key)) {
            seen.add(key)
            categories.push(key)
        }
        const name = series ? String(row[series.name] ?? EMPTY_VALUE) : y.label
        const values = bySeries.get(name) ?? new Map<string, number>()
        bySeries.set(name, values)
        const value = Number(row[y.name])
        if (Number.isFinite(value)) values.set(key, (values.get(key) ?? 0) + value)
    }
    if (x.name === 'date') categories.sort()

    // A currency per row only holds one currency on the axis when every row shares it.
    const currencies = new Set(result.rows.map(row => row.currency).filter(Boolean))
    const sample = currencies.size === 1 ? result.rows.find(row => row.currency) : undefined

    return {
        x,
        y,
        sample,
        categories,
        series: [...bySeries.entries()].map(([name, values]) => ({
            name,
            data: categories.map(category => values.get(category) ?? null),
        })),
    }
})

const option = computed(() => {
    const data = plot.value
    if (!data) return null
    const { text, line, fontFamily, fontSize, tooltip, resolve } = theme.value
    const label = { color: text, fontFamily, fontSize }
    const isLine = drawn.value === 'line'
    const many = data.series.length > 1

    return {
        textStyle: { fontFamily, fontSize },
        color: SERIES_COLORS.map(color => resolve(color)),
        grid: { left: 'auto', right: 8, top: 8, bottom: many ? 32 : 0, containLabel: true },
        legend: many
            ? { bottom: 0, icon: 'circle', itemWidth: 8, itemHeight: 8, textStyle: label }
            : undefined,
        tooltip: {
            ...tooltip,
            trigger: 'axis',
            axisPointer: isLine
                ? { type: 'line', lineStyle: { color: line } }
                : { type: 'shadow', shadowStyle: { color: resolve('var(--ui-bg-accented)') } },
            valueFormatter: (value: unknown) => formatValue(data.y, value, data.sample),
        },
        xAxis: {
            type: 'category',
            data: data.categories,
            boundaryGap: !isLine,
            axisLabel: { ...label, hideOverlap: true, formatter: (value: string) => formatValue(data.x, value) },
            axisLine: { lineStyle: { color: line } },
            axisTick: { show: false },
        },
        yAxis: {
            type: 'value',
            axisLabel: { ...label, formatter: (value: number) => formatValue(data.y, value, data.sample, true) },
            splitLine: { lineStyle: { color: line } },
        },
        series: data.series.map(series => ({
            name: series.name,
            type: isLine ? 'line' : 'bar',
            data: series.data,
            showSymbol: false,
            connectNulls: false,
            barMaxWidth: 32,
            itemStyle: isLine ? undefined : { borderRadius: [4, 4, 0, 0] },
        })),
    }
})

const cellText = (text: string, dimmed: boolean) => h('span', { class: dimmed ? 'text-dimmed' : undefined }, text)

const tableColumns = computed<TableColumn<Record<string, unknown>>[]>(() => {
    if (!props.result) return []
    return visibleColumns(props.result).map(column => ({
        id: column.name,
        accessorKey: column.name,
        header: column.label,
        meta: column.role === 'metric'
            ? { class: { th: 'text-right', td: 'text-right tabular-nums' } }
            : { class: { td: column.name === 'date' ? 'tabular-nums' : 'font-medium text-highlighted' } },
        cell: ({ row }) => {
            const value = row.original[column.name]
            const text = formatValue(column, value, row.original)
            return cellText(text, text === EMPTY_VALUE)
        },
    }))
})

</script>

<template>
    <UCard :ui="{ body: 'flex flex-col gap-3' }">
        <template #header>
            <CardHeader :title="title"
                        :description="drawable ? resultRange(drawable) : undefined"
                        :loading="loading && !drawable && !refusal && !error">
                <UIcon v-if="loading && drawable"
                       :name="appConfig.ui.icons.loading"
                       class="size-4 animate-spin text-dimmed" />
                <slot name="actions" />
            </CardHeader>
        </template>

        <!-- Refused: the API's own reason, an answer rather than a failure. -->
        <UAlert v-if="refusal"
                color="neutral"
                variant="soft"
                :icon="appConfig.ui.icons.info"
                title="This question can't be answered as asked"
                :description="refusal" />

        <LoadError v-else-if="error"
                   title="Couldn't load the widget"
                   :error="error"
                   :on-retry="onRetry" />

        <template v-else-if="!drawable">
            <USkeleton v-if="chart === 'kpi'"
                       class="h-9 w-32" />
            <div v-else-if="chart === 'table' || chart === 'lineage'"
                 class="flex flex-col gap-2">
                <USkeleton v-for="i in 5"
                           :key="i"
                           class="h-5 w-full" />
            </div>
            <USkeleton v-else
                       class="w-full"
                       :style="{ height: `${CHART_HEIGHT}px` }" />
        </template>

        <div v-else
             class="flex animate-appear flex-col gap-3">
            <WidgetLineage v-if="chart === 'lineage' && lineage"
                           :lineage="lineage" />

            <template v-else-if="!result" />

            <div v-else-if="drawn === 'kpi' && kpi"
                 class="flex flex-col gap-1">
                <span class="text-sm text-muted">{{ kpi.label }}</span>
                <span class="text-3xl font-semibold tabular-nums text-highlighted">{{ kpi.value }}</span>
            </div>

            <template v-else-if="drawn === 'line' || drawn === 'bar'">
                <UEmpty v-if="!result.rows.length"
                        variant="naked"
                        size="sm"
                        title="No data in this range" />
                <VChart v-else-if="option"
                        :option="option"
                        :style="{ height: `${CHART_HEIGHT}px` }"
                        autoresize />
            </template>

            <template v-else>
                <UEmpty v-if="!result.rows.length"
                        variant="naked"
                        size="sm"
                        title="No data in this range" />
                <UTable v-else
                        :data="result.rows"
                        :columns="tableColumns"
                        sticky
                        class="max-h-80" />
            </template>

            <ul v-if="notes.length"
                class="flex flex-col gap-0.5 text-xs text-dimmed">
                <li v-for="note in notes"
                    :key="note">{{ note }}</li>
            </ul>
        </div>
    </UCard>
</template>
