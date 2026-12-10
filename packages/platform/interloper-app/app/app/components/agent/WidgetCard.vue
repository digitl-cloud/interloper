<script setup lang="ts">
/**
 * The `show_widget` tool call drawn as its widget in the chat, with Save to
 * dashboard. It draws the result the tool returned (a lineage widget's tree); an output history elided
 * reruns its recipe through the API, and a refusal shows the reason. While
 * the call runs, the card waits under the title the model gave it.
 */
import type { Recipe, ShowWidgetOutput, WidgetChart, WidgetState } from '~/types/dashboard'

const props = defineProps<{
    /** The call's input: known before its output arrives. */
    input?: { title?: string, chart?: WidgetChart, recipe?: Recipe }
    output?: ShowWidgetOutput
}>()

const dashboardsStore = useDashboardsStore()

const state = reactive<WidgetState>({ result: null, lineage: null, loading: false, refusal: null, error: null })

const title = computed(() => (props.output && 'title' in props.output ? props.output.title : props.input?.title) ?? 'Widget')
const chart = computed<WidgetChart>(() => (props.output && 'chart' in props.output ? props.output.chart : props.input?.chart) ?? 'table')
const recipe = computed(() => (props.output && 'recipe' in props.output ? props.output.recipe : props.input?.recipe))

function rerun() {
    if (recipe.value) void dashboardsStore.runInto(state, { chart: chart.value, recipe: recipe.value })
}

watch(() => props.output, (output) => {
    if (!output) {
        state.loading = true
        return
    }
    if (output.status === 'success') {
        const lineage = 'root' in output.result ? output.result : null
        const result = 'rows' in output.result ? output.result : null
        Object.assign(state, { result, lineage, loading: false, refusal: null, error: null })
    }
    else if (output.status === 'error') Object.assign(state, { result: null, lineage: null, loading: false, refusal: output.error, error: null })
    else rerun()
}, { immediate: true })
</script>

<template>
    <Widget :title="title"
            :chart="chart"
            :result="state.result"
            :lineage="state.lineage"
            :loading="state.loading"
            :refusal="state.refusal"
            :error="state.error"
            :on-retry="rerun"
            class="my-2 w-full bg-elevated">
        <template v-if="recipe && (state.result || state.lineage)"
                  #actions>
            <WidgetSaveMenu :title="title"
                            :chart="chart"
                            :recipe="recipe" />
        </template>
    </Widget>
</template>
