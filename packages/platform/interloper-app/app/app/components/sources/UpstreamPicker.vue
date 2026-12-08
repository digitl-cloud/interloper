<script setup lang="ts">
/**
 * Pick the sources a source's assets, or one asset, read: all of them (`undefined`, automatic, reading what is above:
 * the organisation, or the asset's source), or only the ones ticked.
 */
import type { ComponentRecord } from '~/types/component'
import { componentIcon } from '~/utils/icons'
import type { UpstreamGroup } from '~/utils/upstream'
import { candidateIds, countCandidates, missesRequired, upstreamGroupLabel } from '~/utils/upstream'

const props = defineProps<{
    groups: UpstreamGroup[]
    /** The first tab's words: "All sources", "Same as its source". */
    automaticLabel: string
    automaticDescription: string
}>()

const selectedIds = defineModel<string[] | undefined>('selectedIds', { required: true })

const appConfig = useAppConfig()
const catalogStore = useCatalogStore()
const search = ref('')

/** The last picks, so going back to "Only these" after a look at the first tab finds them again. */
const lastPicks = ref<string[]>(selectedIds.value ?? [])
watch(selectedIds, (ids) => {
    if (ids) lastPicks.value = ids
})

const mode = computed({
    get: () => (selectedIds.value === undefined ? 'automatic' : 'only'),
    set: (value: string) => {
        selectedIds.value = value === 'automatic' ? undefined : (selectedIds.value ?? lastPicks.value)
    },
})

const tabs = computed(() => [
    { value: 'automatic', label: props.automaticLabel },
    { value: 'only', label: 'Only these' },
])

const description = computed(() => mode.value === 'automatic'
    ? props.automaticDescription
    : 'Only the sources picked below. Sources added later are not read until you add them.')

const candidates = computed(() => candidateIds(props.groups))

/** The source's type as the catalog names it, under the source's own name. */
function typeName(source: ComponentRecord): string {
    return catalogStore.catalog[source.key]?.name ?? source.key
}

/** Groups narrowed by the search; whether a required group is missing a pick is judged on all its sources. */
const shown = computed(() => {
    const needle = search.value.trim().toLowerCase()
    return props.groups
        .map(group => ({
            ...group,
            missing: missesRequired(group, selectedIds.value ?? []),
            sources: group.sources.filter(source => !needle
                || (source.name ?? source.key).toLowerCase().includes(needle)
                || typeName(source).toLowerCase().includes(needle)
                || (source.discriminator ?? '').toLowerCase().includes(needle)),
        }))
        .filter(group => group.sources.length)
})

function toggle(id: string) {
    const current = selectedIds.value ?? []
    selectedIds.value = current.includes(id) ? current.filter(held => held !== id) : [...current, id]
}
</script>

<template>
    <div class="flex flex-col gap-6">
        <div class="flex flex-col gap-2">
            <UTabs v-model="mode"
                   :items="tabs"
                   :content="false"
                   class="w-full" />
            <p class="text-xs text-muted">
                {{ description }}
            </p>
        </div>

        <template v-if="mode === 'only'">
            <UEmpty v-if="!candidates.size"
                    variant="subtle"
                    size="sm"
                    :icon="appConfig.icons.source"
                    title="No source to pick yet"
                    description="None of the organisation's sources holds an asset this one reads." />

            <template v-else>
                <div class="flex flex-col gap-3">
                    <FilterBar :active="0">
                        <template #search>
                            <UInput v-model="search"
                                    placeholder="Search sources…"
                                    :icon="appConfig.ui.icons.search"
                                    class="w-full sm:w-64" />
                        </template>
                    </FilterBar>

                    <div class="flex items-center justify-between">
                        <span class="text-sm text-muted tabular-nums">
                            {{ countCandidates(selectedIds ?? [], candidates) }} of {{ candidates.size }} sources selected
                        </span>
                        <div class="flex gap-2">
                            <UButton size="sm"
                                     color="neutral"
                                     variant="ghost"
                                     label="Select all"
                                     @click="selectedIds = [...candidates]" />
                            <UButton size="sm"
                                     color="neutral"
                                     variant="ghost"
                                     label="Deselect all"
                                     @click="selectedIds = []" />
                        </div>
                    </div>
                </div>

                <UEmpty v-if="!shown.length"
                        variant="naked"
                        size="sm"
                        :icon="appConfig.ui.icons.search"
                        title="No sources match this search" />

                <div v-for="group in shown"
                     :key="group.relations.join()"
                     class="flex flex-col gap-3">
                    <span v-if="groups.length > 1"
                          class="caption flex items-center gap-1.5 text-muted">
                        {{ upstreamGroupLabel(group) }}
                        <span v-if="group.missing"
                              class="flex items-center gap-1 text-warning">
                            ·
                            <UIcon :name="appConfig.ui.icons.warning"
                                   class="size-3.5" />
                            Required
                        </span>
                    </span>
                    <div class="flex flex-col gap-2">
                        <SelectionCard v-for="source in group.sources"
                                       :key="source.id"
                                       as="div"
                                       :selected="selectedIds?.includes(source.id)"
                                       :label="source.name || source.key"
                                       :description="typeName(source)"
                                       :icon="componentIcon(source.key, appConfig.icons.source)"
                                       @select="toggle(source.id)">
                            <template #leading>
                                <UCheckbox :model-value="selectedIds?.includes(source.id)"
                                           @click.stop
                                           @update:model-value="toggle(source.id)" />
                            </template>
                            <template v-if="source.discriminator"
                                      #trailing>
                                <UBadge color="neutral"
                                        size="sm"
                                        class="slashed-zero">
                                    {{ source.discriminator }}
                                </UBadge>
                            </template>
                        </SelectionCard>
                    </div>
                </div>
            </template>
        </template>
    </div>
</template>
