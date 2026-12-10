<script setup lang="ts">
/**
 * A metric's lineage as a tree: the metric and its value, a derived one with
 * its formula and its numerator and denominator under it, and under each base
 * metric every platform's part with a quiet note on where it comes from (the
 * organisation's mapping, or not published). Every level starts expanded.
 */
import type { TreeItem } from '@nuxt/ui'
import type { LineageNode, MetricLineage } from '~/types/dashboard'

const props = defineProps<{
    lineage: MetricLineage
}>()

const appConfig = useAppConfig()

interface LineageItem extends TreeItem {
    key: string
    node: LineageNode
    children?: LineageItem[]
}

function iconOf(node: LineageNode): string {
    if (node.kind === 'metric') return node.formula ? appConfig.icons.kpi : appConfig.icons.metric
    if (node.source_metric) return appConfig.icons.mapping
    return node.provenance === 'not published' ? appConfig.icons.missing : appConfig.icons.source
}

function toItem(node: LineageNode, parent: string): LineageItem {
    const key = `${parent}/${node.name}`
    return {
        key,
        node,
        label: node.kind === 'platform' ? platformName(node.name) : node.label,
        icon: iconOf(node),
        defaultExpanded: true,
        children: node.children.length ? node.children.map(child => toItem(child, key)) : undefined,
    }
}

const items = computed(() => [toItem(props.lineage.root, '')])
const unit = computed(() => {
    const root = props.lineage.root
    return root.currency ? `${root.currency} value` : root.unit === 'count' ? 'count' : root.unit
})
</script>

<template>
    <UTree :items="items"
           color="neutral"
           :get-key="(item: LineageItem) => item.key"
           :ui="{ linkLabel: 'flex min-w-0 flex-1 items-baseline gap-2' }">
        <template #item-label="{ item, level }">
            <span class="shrink-0"
                  :class="(item as LineageItem).node.provenance === 'not published' ? 'text-dimmed' : level === 1 ? 'font-medium text-highlighted' : undefined">
                {{ item.label }}
            </span>
            <span v-if="level === 1 && unit"
                  class="shrink-0 text-xs text-muted">{{ unit }}</span>
            <span v-if="(item as LineageItem).node.formula"
                  class="truncate text-xs text-muted">= {{ (item as LineageItem).node.formula }}</span>
            <span v-if="lineageProvenance((item as LineageItem).node)"
                  class="truncate text-xs text-dimmed">{{ lineageProvenance((item as LineageItem).node) }}</span>
        </template>
        <template #item-trailing="{ item, ui }">
            <span class="tabular-nums"
                  :class="(item as LineageItem).node.value === null ? 'text-dimmed' : 'text-highlighted'">
                {{ lineageValue((item as LineageItem).node) }}
            </span>
            <UIcon :name="appConfig.ui.icons.chevronDown"
                   :class="[ui.linkTrailingIcon(), !item.children?.length && 'invisible']" />
        </template>
    </UTree>
</template>
