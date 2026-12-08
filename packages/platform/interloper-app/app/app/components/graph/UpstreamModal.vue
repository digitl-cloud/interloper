<script setup lang="ts">
/**
 * Choose the sources one asset reads: the same as its source, or only the ones
 * picked, which replace its source's upstream sources for this asset alone.
 */
import type { ComponentRecord } from '~/types/component'
import type { UpstreamGroup } from '~/utils/upstream'
import { UPSTREAM, candidateIds, countCandidates, picksComplete } from '~/utils/upstream'

const props = defineProps<{
    asset: ComponentRecord
    /** The asset's display name, for the title. */
    assetName: string
    source: ComponentRecord
    groups: UpstreamGroup[]
}>()

const open = defineModel<boolean>('open', { required: true })

const componentsStore = useComponentsStore()
const toast = useToast()

const draft = ref<string[] | undefined>()
const saving = ref(false)

watch(open, (opened) => {
    if (!opened) return
    const own = componentsStore.upstreamSources(props.asset.id)
    draft.value = own.length ? own : undefined
}, { immediate: true })

const sourceName = computed(() => props.source.name ?? props.source.key)
const candidates = computed(() => candidateIds(props.groups))
const sourceUpstream = computed(() => componentsStore.upstreamSources(props.source.id))

/** Counted among this asset's candidates, as the panel counts: the source's other picks may serve its other assets. */
const automaticDescription = computed(() => sourceUpstream.value.length
    ? `${countCandidates(sourceUpstream.value, candidates.value)} of ${candidates.value.size} sources, chosen on ${sourceName.value}`
    : `All ${candidates.value.size} sources of the organisation, as its source`)

const summary = computed(() => draft.value === undefined
    ? `Reads what ${sourceName.value} reads`
    : `Reads ${countCandidates(draft.value, candidates.value)} of ${candidates.value.size} sources`)

async function save() {
    saving.value = true
    try {
        await componentsStore.update(props.asset.id, {
            relations: { [UPSTREAM]: (draft.value ?? []).map(id => ({ to_id: id })) },
        })
        componentsStore.refreshRelations()
        open.value = false
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't save the asset's upstream sources"))
    }
    finally {
        saving.value = false
    }
}
</script>

<template>
    <UModal v-model:open="open"
            :title="`Upstream · ${assetName}`"
            description="Which sources this asset reads.">
        <template #body>
            <SourcesUpstreamPicker v-model:selected-ids="draft"
                                   :groups="groups"
                                   automatic-label="Same as its source"
                                   :automatic-description="automaticDescription" />
        </template>
        <template #footer>
            <span class="me-auto text-xs text-muted">{{ summary }}</span>
            <UButton color="neutral"
                     variant="outline"
                     label="Cancel"
                     @click="open = false" />
            <UButton label="Save"
                     :loading="saving"
                     :disabled="!picksComplete(groups, draft)"
                     @click="save()" />
        </template>
    </UModal>
</template>
