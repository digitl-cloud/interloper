<script setup lang="ts">
/**
 * Right drawer showing a source's configuration without editing it: what a
 * row opens when the collection is read-only here (served from a file), where
 * the edit wizard is unavailable. Demo for the GA4 prototype, not final UI.
 */
import type { ComponentRecord } from '~/types/component'
import { relationIds } from '~/types/component'

const open = defineModel<boolean>('open', { required: true })

const props = defineProps<{
    source: ComponentRecord | null
}>()

const catalogStore = useCatalogStore()
const componentsStore = useComponentsStore()

const typeName = computed(() => {
    if (!props.source) return ''
    return catalogStore.catalog[props.source.key]?.name ?? props.source.key
})

const fields = computed(() => Object.entries(props.source?.config ?? {})
    .filter(([name]) => !['assets', 'enabled'].includes(name)))

function structured(value: unknown): boolean {
    return value !== null && typeof value === 'object'
}

function scalar(value: unknown): string {
    return value === null || value === undefined || value === '' ? 'not set' : String(value)
}

const relations = computed(() => ['destinations', 'upstream'].map(name => ({
    name,
    targets: props.source
        ? relationIds(props.source, name).map((id) => {
            const target = componentsStore.byId(id)
            return {
                id,
                icon: target ? componentIcon(target.key) : undefined,
                label: target?.name ?? target?.discriminator ?? target?.key ?? shortId(id),
            }
        })
        : [],
})).filter(relation => relation.targets.length))
</script>

<template>
    <UDrawer v-model:open="open"
             direction="right"
             :handle="false"
             :handle-only="true"
             close
             :title="source?.name ?? source?.discriminator ?? typeName"
             :description="`${typeName}, read-only: ${componentsStore.servedFrom ?? 'served from a file'}`">
        <template #body>
            <div class="flex flex-col gap-6">
                <UCard>
                    <div class="flex flex-col gap-3">
                        <template v-for="([name, value], index) in fields"
                                  :key="name">
                            <USeparator v-if="index" />
                            <UFormField :label="name"
                                        :orientation="structured(value) ? 'vertical' : 'horizontal'">
                                <pre v-if="structured(value)"
                                     class="font-mono text-xs overflow-x-auto">{{ JSON.stringify(value, null, 2) }}</pre>
                                <span v-else
                                      class="text-sm text-highlighted">{{ scalar(value) }}</span>
                            </UFormField>
                        </template>
                    </div>
                </UCard>
                <div v-for="relation in relations"
                     :key="relation.name"
                     class="flex flex-col gap-3">
                    <span class="caption text-muted">{{ relation.name }}</span>
                    <div class="flex flex-wrap gap-2">
                        <EntityBadge v-for="target in relation.targets"
                                     :key="target.id"
                                     :icon="target.icon"
                                     :label="target.label" />
                    </div>
                </div>
            </div>
        </template>
    </UDrawer>
</template>
