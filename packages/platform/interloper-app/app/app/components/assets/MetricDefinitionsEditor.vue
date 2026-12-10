<script setup lang="ts">
import type { AssetUIContext } from '~/composables/extensions'

/**
 * The editor of the campaign semantic layer's metric definitions: the definitions as
 * mappings and KPIs, with the grid editor of the same rows as the other view. Both stay
 * alive while the other shows; the definitions reload from the table when they come back
 * with nothing unsaved.
 */
defineProps<{
    context: AssetUIContext
}>()

const view = ref<'definitions' | 'table'>('definitions')
const views = [
    { label: 'Definitions', value: 'definitions' },
    { label: 'Table', value: 'table' },
]
</script>

<template>
    <div class="flex min-h-0 flex-col gap-4">
        <UTabs v-if="context.canEdit"
               v-model="view"
               :items="views"
               :content="false"
               variant="pill"
               size="xs"
               class="self-start" />
        <KeepAlive>
            <AssetsMetricDefinitionsForm v-if="view === 'definitions' || !context.canEdit"
                                         :context="context" />
            <AssetsTableEditor v-else
                               :context="context" />
        </KeepAlive>
    </div>
</template>
