<script setup lang="ts">
import type { BreadcrumbItem } from '@nuxt/ui'
import type { Dashboard, DashboardWidget, WidgetChart, WidgetState } from '~/types/dashboard'

/** How long a burst of finished executions settles before the widgets rerun once. */
const REFRESH_DEBOUNCE_MS = 1000

const route = useRoute()
const dashboardId = route.params.id!.toString()

const dashboardsStore = useDashboardsStore()
const organisationStore = useOrganisationStore()
const canRun = useCanRun()
const appConfig = useAppConfig()
const toast = useToast()
const { confirm } = useConfirm()

const dashboard = ref<Dashboard | null>(null)
const loading = ref(true)
const fetchError = ref<unknown>(null)
const notFound = ref(false)
const states = reactive<Record<string, WidgetState>>({})
const updatedAt = ref<Date | null>(null)

const refreshing = computed(() => Object.values(states).some(state => state.loading))

/** A widget's state, created on its first run; one not run yet reads as loading. */
function stateOf(widget: DashboardWidget): WidgetState {
    return states[widget.id] ?? { result: null, lineage: null, loading: true, refusal: null, error: null }
}

async function runWidget(widget: DashboardWidget) {
    states[widget.id] ??= { result: null, lineage: null, loading: false, refusal: null, error: null }
    await dashboardsStore.runInto(states[widget.id]!, widget)
}

async function refresh() {
    const widgets = dashboard.value?.widgets ?? []
    await Promise.all(widgets.map(runWidget))
    updatedAt.value = new Date()
}

async function load() {
    loading.value = true
    fetchError.value = null
    notFound.value = false
    try {
        dashboard.value = await dashboardsStore.getDashboard(dashboardId)
    }
    catch (e) {
        const status = (e as { status?: number, statusCode?: number })?.status ?? (e as { statusCode?: number })?.statusCode
        if (status === 404 || status === 422) notFound.value = true
        else fetchError.value = e
        return
    }
    finally {
        loading.value = false
    }
    await refresh()
}

// Every execution that lands new data in the organisation can change a widget's numbers.
const refreshSoon = useDebounceFn(() => {
    if (dashboard.value?.widgets.length) void refresh()
}, REFRESH_DEBOUNCE_MS)

function onExecution(record: Record<string, any>) {
    if (record.status === 'success' && record.org_id === organisationStore.organisation?.id) void refreshSoon()
}

useRealtimeSubscription({
    table: 'executions',
    scope: () => organisationStore.organisation?.id,
    onInsert: onExecution,
    onUpdate: onExecution,
    onReconnect: () => void refreshSoon(),
})

/** KPIs take one column, charts and lineage trees two, tables the row. */
function span(chart: WidgetChart) {
    if (chart === 'kpi') return undefined
    if (chart === 'table') return 'sm:col-span-2 lg:col-span-4'
    return 'sm:col-span-2'
}

async function removeWidget(widget: DashboardWidget) {
    const confirmed = await confirm({
        title: 'Remove widget',
        description: `"${widget.title}" is removed from this dashboard.`,
        confirmLabel: 'Remove widget',
        icon: appConfig.icons.delete,
    })
    if (!confirmed) return
    try {
        dashboard.value = await dashboardsStore.removeWidget(dashboardId, widget.id)
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't remove the widget"))
    }
}

const renameOpen = ref(false)
const renameState = reactive({ name: '' })
const renaming = ref(false)

function openRename() {
    renameState.name = dashboard.value?.name ?? ''
    renameOpen.value = true
}

async function submitRename() {
    const name = renameState.name.trim()
    if (!name) return
    renaming.value = true
    try {
        dashboard.value = await dashboardsStore.renameDashboard(dashboardId, name)
        renameOpen.value = false
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't rename the dashboard"))
    }
    finally {
        renaming.value = false
    }
}

const crumbs = computed<BreadcrumbItem[]>(() => [
    { label: 'Dashboards', to: organisationStore.path('/dashboards') },
    { label: dashboard.value?.name ?? '…' },
])

onMounted(load)
</script>

<template>
    <UDashboardPanel id="dashboard">
        <template #header>
            <AppNavbar>
                <template #title>
                    <UBreadcrumb :items="crumbs" />
                </template>
            </AppNavbar>
            <UDashboardToolbar v-if="dashboard">
                <template #right>
                    <span v-if="updatedAt"
                          class="text-xs text-dimmed tabular-nums">Updated {{ formatClockTime(updatedAt, true) }}</span>
                    <UButton label="Refresh"
                             :icon="appConfig.icons.refresh"
                             color="neutral"
                             variant="outline"
                             :loading="refreshing"
                             :disabled="!dashboard.widgets.length"
                             @click="refresh" />
                    <UButton v-if="canRun"
                             label="Rename"
                             :icon="appConfig.icons.edit"
                             color="neutral"
                             variant="ghost"
                             @click="openRename" />
                </template>
            </UDashboardToolbar>
        </template>
        <template #body>
            <UEmpty v-if="notFound"
                    :icon="appConfig.ui.icons.search"
                    title="Dashboard not found"
                    :description="`No dashboard ${shortId(dashboardId)} in ${organisationStore.organisation?.name}.`"
                    :actions="[{
                        label: 'Back to dashboards',
                        color: 'neutral',
                        variant: 'outline',
                        to: organisationStore.path('/dashboards'),
                    }]" />
            <LoadError v-else-if="fetchError"
                       title="Couldn't load the dashboard"
                       :error="fetchError"
                       @retry="load" />
            <div v-else-if="loading"
                 class="flex items-center justify-center py-12">
                <UIcon :name="appConfig.ui.icons.loading"
                       class="size-5 animate-spin text-dimmed" />
            </div>
            <UEmpty v-else-if="dashboard && !dashboard.widgets.length"
                    variant="outline"
                    :icon="appConfig.icons.dashboard"
                    title="No widgets yet"
                    description="Ask the assistant a question about your data and save its chart here." />
            <div v-else-if="dashboard"
                 class="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
                <Widget v-for="widget in dashboard.widgets"
                        :key="widget.id"
                        :title="widget.title"
                        :chart="widget.chart"
                        :result="stateOf(widget).result"
                        :lineage="stateOf(widget).lineage"
                        :loading="stateOf(widget).loading"
                        :refusal="stateOf(widget).refusal"
                        :error="stateOf(widget).error"
                        :on-retry="() => runWidget(widget)"
                        :class="span(widget.chart)">
                    <template v-if="canRun"
                              #actions>
                        <UButton :icon="appConfig.icons.delete"
                                 color="neutral"
                                 variant="ghost"
                                 size="sm"
                                 aria-label="Remove widget"
                                 @click="removeWidget(widget)" />
                    </template>
                </Widget>
            </div>

            <UModal v-model:open="renameOpen"
                    title="Rename dashboard">
                <template #body>
                    <UForm id="rename-dashboard"
                           :state="renameState"
                           @submit="submitRename">
                        <UFormField label="Name"
                                    name="name"
                                    required>
                            <UInput v-model="renameState.name"
                                    autofocus
                                    class="w-full" />
                        </UFormField>
                    </UForm>
                </template>
                <template #footer>
                    <UButton label="Cancel"
                             color="neutral"
                             variant="outline"
                             @click="renameOpen = false" />
                    <UButton label="Save"
                             type="submit"
                             form="rename-dashboard"
                             :disabled="!renameState.name.trim() || renaming"
                             :loading="renaming" />
                </template>
            </UModal>
        </template>
    </UDashboardPanel>
</template>
