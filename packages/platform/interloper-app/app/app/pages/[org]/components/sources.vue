<script setup lang="ts">
import { h, resolveComponent } from 'vue'
import type { TableColumn, DropdownMenuItem } from '@nuxt/ui'
import type { ComponentRecord } from '~/types/component'
import { relationRefs } from '~/types/component'

const EntityBadge = resolveComponent('EntityBadge')

const catalogStore = useCatalogStore()
const componentsStore = useComponentsStore()
const { statusBadge, sourceDrift } = useDrift()

const sources = computed(() => componentsStore.byKind('source'))

const stepperRef = ref<any>(null)
const toast = useToast()
const appConfig = useAppConfig()
const canEdit = useCanEdit()

const {
    open: drawerOpen,
    editing: editingSource,
    presetTypeKey,
    openCreate: handleCreate,
    openCreateWithType: handleCreateFromCatalog,
    openEdit: handleEdit,
} = useWizardDrawer<ComponentRecord>()

componentsStore.fetchAll(['source'])

// A read-only collection opens a row as a view of its configuration (GA4 prototype demo).
const viewOpen = ref(false)
const viewedSource = ref<ComponentRecord | null>(null)
function handleRow(source: ComponentRecord) {
    if (canEdit.value) return handleEdit(source)
    viewedSource.value = source
    viewOpen.value = true
}

// Deep link (command palette): /sources?new=1 opens the create wizard, once
// the collection is known to be editable here.
const route = useRoute()
const router = useRouter()
watchEffect(async () => {
    if (route.query.new === undefined) return
    router.replace({ query: { ...route.query, new: undefined } })
    await componentsStore.fetchServedFrom()
    if (canEdit.value) handleCreate()
})

// ── Run now ─────────────────────────────────────────────────────

const runsStore = useRunsStore()
const runModalOpen = ref(false)
const runModalSource = ref<ComponentRecord | null>(null)

/** Whether any of the source's assets is partitioned (then a partition date is prompted). */
function sourcePartitioned(source: ComponentRecord): boolean {
    const defn = catalogStore.getSourceDefinition(source.key)
    return defn?.assets?.some(a => a.partitioning) ?? false
}

async function runNow(source: ComponentRecord) {
    if (sourcePartitioned(source)) {
        runModalSource.value = source
        runModalOpen.value = true
        return
    }
    try {
        const runId = await runsStore.createRun(source.id)
        toast.add({ title: `Run queued (${shortId(runId)})`, color: 'success' })
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't queue the run"))
    }
}

function rowActions(source: ComponentRecord): DropdownMenuItem[][] {
    return [[
        {
            label: 'Run now',
            icon: appConfig.icons.run,
            onSelect: () => runNow(source),
        },
    ]]
}

/** The destinations a source is bound to, in relation order, as its bindings name them. */
function destinationsOf(source: ComponentRecord): DestinationLike[] {
    return relationRefs(source, 'destinations').map(ref => ({ key: ref.key, name: ref.name }))
}

const columns: TableColumn<ComponentRecord>[] = [
    nameColumn('Source', row => statusBadge(sourceDrift(row))),
    typeColumn(),
    {
        id: 'assets',
        header: 'Assets',
        accessorFn: (row: ComponentRecord) => row.children.length,
        cell: ({ row }) => h('span', { class: 'text-muted tabular-nums' }, row.original.children.length),
    },
    {
        id: 'destinations',
        header: 'Destinations',
        accessorFn: (row: ComponentRecord) => destinationsOf(row).map(d => d.name ?? d.key).join(', '),
        cell: ({ row }) => {
            const dests = destinationsOf(row.original)
            if (dests.length === 0) return h('span', { class: 'text-muted' }, '—')
            const first = dests[0]!
            return h(EntityBadge, {
                icon: componentIcon(first.key),
                label: first.name ?? catalogStore.catalog[first.key]?.name ?? first.key,
                extra: dests.length - 1,
            })
        },
    },
    dateColumn<ComponentRecord>('created_at', 'Created'),
]

function handleSaved() {
    drawerOpen.value = false
}

async function handleDelete(ids: string[]) {
    try {
        await componentsStore.remove(ids)
        toast.add({ title: `${ids.length} source${ids.length > 1 ? 's' : ''} deleted`, color: 'success' })
    }
    catch (e) {
        toast.add(inUseToast(e, 'Source') ?? errorToast(e, "Couldn't delete the source"))
    }
}

const typeKey = useQueryParam('type', null)
</script>

<template>
    <UDashboardPanel id="sources"
                     class="page-wide">
        <template #header>
            <AppNavbar title="Sources" />
        </template>
        <template #body>
            <DriftBanner />
            <DataTable :no-actions="!canEdit"
                       :active-filters="typeKey === null ? 0 : 1"
                       :columns="columns"
                       fill
                       :data="sources"
                       :filter="row => typeKey === null || row.key === typeKey"
                       :loading="componentsStore.loading"
                       :error="componentsStore.error"
                       :row-actions="rowActions"
                       :delete-impact="componentsStore.deleteImpact"
                       search-placeholder="Search sources…"
                       @reset-filters="typeKey = null"
                       @delete="handleDelete"
                       @edit="handleRow"
                       @retry="componentsStore.reload()">
                <template #filters>
                    <TypeFilter v-model="typeKey"
                                :components="sources" />
                </template>

                <template #empty>
                    <SourcesEmptyState v-if="canEdit"
                                       @create="handleCreate"
                                       @create-type="handleCreateFromCatalog" />
                    <UEmpty v-else
                            variant="outline"
                            :icon="appConfig.icons.source"
                            title="No sources yet"
                            :description="componentsStore.servedFrom ? `${componentsStore.servedFrom} declares none.` : undefined" />
                </template>
                <template v-if="canEdit" #actions>
                    <UButton :icon="appConfig.ui.icons.plus"
                             label="New source"
                             @click="handleCreate" />
                </template>
            </DataTable>

            <WizardDrawer v-model:open="drawerOpen"
                          default-title="New source"
                          description="Configure a new source"
                          :stepper="stepperRef">
                <SourcesWizard v-if="drawerOpen"
                                :key="editingSource?.id ?? 'new'"
                                ref="stepperRef"
                                :source="editingSource"
                                :initial-type-key="presetTypeKey"
                                @created="handleSaved"
                                @updated="handleSaved" />
            </WizardDrawer>

            <SourcesConfigView v-model:open="viewOpen"
                               :source="viewedSource" />

            <ExecutionsRunModal v-if="runModalSource"
                              v-model:open="runModalOpen"
                              :target="runModalSource"
                              partitioned />
        </template>
    </UDashboardPanel>
</template>
