<script setup lang="ts">
/**
 * Save a widget to a dashboard: a popover listing the organisation's
 * dashboards, and a name field that creates a new one and saves into it.
 * Saving needs the editor role, so a viewer sees no button.
 */
import type { Recipe, WidgetChart } from '~/types/dashboard'

const props = defineProps<{
    title: string
    chart: WidgetChart
    recipe: Recipe
}>()

const dashboardsStore = useDashboardsStore()
const organisationStore = useOrganisationStore()
const canRun = useCanRun()
const toast = useToast()
const appConfig = useAppConfig()

const open = ref(false)
const naming = ref(false)
const name = ref('')
const saving = ref<string | null>(null)

watch(open, (isOpen) => {
    if (!isOpen) return
    naming.value = false
    name.value = ''
    if (!dashboardsStore.loaded && !dashboardsStore.loading) void dashboardsStore.fetchDashboards()
})

async function save(target: { id?: string, name: string }) {
    saving.value = target.id ?? 'new'
    try {
        const dashboard = target.id ? { id: target.id, name: target.name } : await dashboardsStore.createDashboard(target.name)
        await dashboardsStore.addWidget(dashboard.id, { title: props.title, chart: props.chart, recipe: props.recipe })
        open.value = false
        toast.add({
            title: `Saved to ${dashboard.name}`,
            color: 'success',
            actions: [{ label: 'Open dashboard', color: 'neutral', variant: 'outline', to: organisationStore.path(`/dashboards/${dashboard.id}`) }],
        })
    }
    catch (e) {
        toast.add(errorToast(e, "Couldn't save the widget"))
    }
    finally {
        saving.value = null
    }
}

function submitNew() {
    const trimmed = name.value.trim()
    if (trimmed) void save({ name: trimmed })
}
</script>

<template>
    <UPopover v-if="canRun"
              v-model:open="open">
        <UButton label="Save to dashboard"
                 :icon="appConfig.icons.dashboard"
                 color="neutral"
                 variant="outline"
                 size="sm" />

        <template #content>
            <div class="flex w-64 flex-col gap-1 p-1">
                <div v-if="dashboardsStore.loading && !dashboardsStore.loaded"
                     class="flex justify-center py-3">
                    <UIcon :name="appConfig.ui.icons.loading"
                           class="size-5 animate-spin text-dimmed" />
                </div>
                <template v-else>
                    <UButton v-for="dashboard in dashboardsStore.dashboards"
                             :key="dashboard.id"
                             :label="dashboard.name"
                             :loading="saving === dashboard.id"
                             :disabled="saving !== null"
                             color="neutral"
                             variant="ghost"
                             block
                             class="justify-start"
                             @click="save(dashboard)" />
                    <USeparator v-if="dashboardsStore.dashboards.length" />
                </template>

                <UForm v-if="naming"
                       :state="{ name }"
                       class="flex items-center gap-1 p-1"
                       @submit="submitNew">
                    <UInput v-model="name"
                            placeholder="Dashboard name"
                            autofocus
                            size="sm"
                            class="min-w-0 flex-1" />
                    <UButton type="submit"
                             label="Create"
                             size="sm"
                             :loading="saving === 'new'"
                             :disabled="!name.trim() || saving !== null" />
                </UForm>
                <UButton v-else
                         label="New dashboard…"
                         :icon="appConfig.ui.icons.plus"
                         color="neutral"
                         variant="ghost"
                         block
                         class="justify-start"
                         @click="naming = true" />
            </div>
        </template>
    </UPopover>
</template>
