<script setup lang="ts">
import type { AssetUITab } from '~/composables/assetUI'
import type { AssetUIContext } from '~/composables/extensions'
import type { ComponentRecord } from '~/types/component'

/**
 * A source's asset UIs, near full screen, opened on one asset: a tab for every
 * asset of the source that has a UI, and the opened asset's row preview when
 * it has none. Each tab renders its component with the `AssetUIContext` of its
 * asset, and keeps its state while another tab shows. The header holds the shown tab's actions
 * (`AssetsUIActions`), between the title and the close button, and, when the source has
 * editable references besides, a switch showing their grid editors: hidden at first, so the
 * modal opens on what the source is for. The asset it opened on always shows.
 */
const props = defineProps<{
    source: ComponentRecord
    asset: ComponentRecord
}>()

const componentsStore = useComponentsStore()
const catalogStore = useCatalogStore()
const canRun = useCanRun()
const { tabsOf } = useAssetUI()

/** The source as the store holds it now, so a change while the modal is open shows. */
const source = computed(() => componentsStore.byId(props.source.id) ?? props.source)
const title = computed(() => source.value.name ?? catalogStore.getSourceDefinition(source.value.key)?.name ?? source.value.key)
const allTabs = computed(() => tabsOf(source.value, props.asset))
const hidable = (tab: AssetUITab) => tab.kind === 'editor' && tab.asset.id !== props.asset.id
const canHide = computed(() => allTabs.value.some(hidable))
const showReferences = ref(false)
const tabs = computed(() => showReferences.value ? allTabs.value : allTabs.value.filter(tab => !hidable(tab)))
const items = computed(() => tabs.value.map(tab => ({ label: tab.label, value: tab.asset.id })))

const actions = useTemplateRef<HTMLElement>('actions')
provide(ASSET_UI_ACTIONS, computed(() => actions.value ?? undefined))

const selectedId = ref(props.asset.id)
const selected = computed(() => tabs.value.find(tab => tab.asset.id === selectedId.value) ?? tabs.value[0])

/** A tab hidden while it shows gives way to the one the modal opened on, which never hides. */
watch(tabs, (visible) => {
    if (!visible.some(tab => tab.asset.id === selectedId.value)) selectedId.value = props.asset.id
})

const context = computed<AssetUIContext | undefined>(() => selected.value && {
    asset: selected.value.asset,
    source: source.value,
    assets: Object.fromEntries(source.value.children.map(asset => [asset.key, asset])),
    canEdit: canRun.value,
})
</script>

<template>
    <!-- The close button joins the header's row (the theme pins it in the corner), so the actions stand before it. -->
    <UModal :title="title"
            :description="tabs.length === 1 ? tabs[0]!.label : undefined"
            :ui="{ content: 'sm:max-w-7xl h-full', body: 'flex flex-col gap-4', wrapper: 'min-w-0 flex-1', close: 'static' }">
        <template #actions>
            <USwitch v-if="canHide"
                     v-model="showReferences"
                     label="References"
                     size="sm"
                     class="me-2" />
            <div ref="actions"
                 class="flex items-center gap-2" />
        </template>
        <template #body>
            <UTabs v-if="tabs.length > 1"
                   v-model="selectedId"
                   :items="items"
                   :content="false"
                   variant="pill"
                   size="sm"
                   class="self-start" />
            <KeepAlive>
                <component :is="selected.component"
                           v-if="selected && context"
                           :key="selected.asset.id"
                           :context="context" />
            </KeepAlive>
        </template>
    </UModal>
</template>
