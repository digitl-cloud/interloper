<script setup lang="ts">
import { h } from 'vue'
import type { TableColumn } from '@nuxt/ui'
import type { Dashboard } from '~/types/dashboard'

const dashboardsStore = useDashboardsStore()
const organisationStore = useOrganisationStore()
const canRun = useCanRun()
const appConfig = useAppConfig()
const toast = useToast()

const createOpen = ref(false)
const createState = reactive({ name: '' })
const creating = ref(false)

function openCreate() {
    createState.name = ''
    createOpen.value = true
}

async function submitCreate() {
    const name = createState.name.trim()
    if (!name) return
    creating.value = true
    try {
        const dashboard = await dashboardsStore.createDashboard(name)
        createOpen.value = false
        await navigateTo(organisationStore.path(`/dashboards/${dashboard.id}`))
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't create the dashboard"))
    }
    finally {
        creating.value = false
    }
}

async function onDelete(ids: string[]) {
    for (const id of ids) {
        try {
            await dashboardsStore.deleteDashboard(id)
        }
        catch (e) {
            toast.add(errorToast(e, "Couldn't delete the dashboard"))
        }
    }
}

function open(dashboard: Dashboard) {
    navigateTo(organisationStore.path(`/dashboards/${dashboard.id}`))
}

const columns: TableColumn<Dashboard>[] = [
    {
        accessorKey: 'name',
        header: 'Name',
        cell: ({ row }) => h('span', { class: 'font-medium text-highlighted' }, row.original.name),
    },
    {
        id: 'widgets',
        header: 'Widgets',
        cell: ({ row }) => h('span', { class: 'text-muted tabular-nums' }, String(row.original.widgets.length)),
    },
    dateColumn<Dashboard>('updated_at', 'Updated'),
]

onMounted(dashboardsStore.fetchDashboards)
</script>

<template>
    <UDashboardPanel id="dashboards"
                     class="page-wide">
        <template #header>
            <AppNavbar title="Dashboards" />
        </template>
        <template #body>
            <DataTable :columns="columns"
                       fill
                       :data="dashboardsStore.dashboards"
                       :loading="dashboardsStore.loading"
                       :error="dashboardsStore.error"
                       :no-actions="!canRun"
                       search-placeholder="Search dashboards…"
                       @edit="open"
                       @delete="onDelete"
                       @retry="dashboardsStore.fetchDashboards">
                <template v-if="canRun"
                          #actions>
                    <UButton :icon="appConfig.ui.icons.plus"
                             label="New dashboard"
                             @click="openCreate" />
                </template>
                <template #empty>
                    <UEmpty variant="outline"
                            :icon="appConfig.icons.dashboard"
                            title="No dashboards yet"
                            description="Ask the assistant a question about your data, then save its chart to a dashboard. Saved charts rerun whenever new data lands."
                            :actions="canRun ? [{ label: 'New dashboard', icon: appConfig.ui.icons.plus, onClick: openCreate }] : undefined" />
                </template>
            </DataTable>

            <UModal v-model:open="createOpen"
                    title="New dashboard">
                <template #body>
                    <UForm id="create-dashboard"
                           :state="createState"
                           @submit="submitCreate">
                        <UFormField label="Name"
                                    name="name"
                                    required>
                            <UInput v-model="createState.name"
                                    autofocus
                                    class="w-full" />
                        </UFormField>
                    </UForm>
                </template>
                <template #footer>
                    <UButton label="Cancel"
                             color="neutral"
                             variant="outline"
                             @click="createOpen = false" />
                    <UButton label="Create dashboard"
                             type="submit"
                             form="create-dashboard"
                             :disabled="!createState.name.trim() || creating"
                             :loading="creating" />
                </template>
            </UModal>
        </template>
    </UDashboardPanel>
</template>
