import type { Dashboard, DashboardWidget, Recipe, RecipeResult, WidgetState } from '~/types/dashboard'

/** The reason the API refused a recipe (a 422 with a sentence), or `null` for any other failure. */
export function recipeRefusal(e: unknown): string | null {
    const err = e as { status?: number, statusCode?: number, data?: { detail?: unknown } }
    const detail = err?.data?.detail
    return (err?.status ?? err?.statusCode) === 422 && typeof detail === 'string' && detail ? detail : null
}

export const useDashboardsStore = defineStore('dashboards', () => {
    const { apiFetch } = useOrgApi()

    /**********************
     * State
     **********************/
    const dashboards = ref<Dashboard[]>([])
    const loaded = ref(false)
    const loading = ref(false)
    const error = ref<Error | null>(null)

    /**********************
     * Internals
     **********************/
    function _put(dashboard: Dashboard) {
        const index = dashboards.value.findIndex(d => d.id === dashboard.id)
        if (index === -1) dashboards.value = [dashboard, ...dashboards.value]
        else dashboards.value = dashboards.value.map((d, i) => (i === index ? dashboard : d))
        return dashboard
    }

    /**********************
     * Actions
     **********************/
    async function fetchDashboards() {
        loading.value = true
        error.value = null
        try {
            dashboards.value = await apiFetch<Dashboard[]>('/dashboards')
            loaded.value = true
        }
        catch (e) {
            error.value = e as Error
        }
        finally {
            loading.value = false
        }
    }

    async function getDashboard(id: string): Promise<Dashboard> {
        return _put(await apiFetch<Dashboard>(`/dashboards/${id}`))
    }

    async function createDashboard(name: string): Promise<Dashboard> {
        return _put(await apiFetch<Dashboard>('/dashboards', { method: 'POST', body: { name } }))
    }

    async function renameDashboard(id: string, name: string): Promise<Dashboard> {
        return _put(await apiFetch<Dashboard>(`/dashboards/${id}`, { method: 'PATCH', body: { name } }))
    }

    async function deleteDashboard(id: string) {
        await apiFetch(`/dashboards/${id}`, { method: 'DELETE' })
        dashboards.value = dashboards.value.filter(d => d.id !== id)
    }

    async function addWidget(id: string, widget: Omit<DashboardWidget, 'id'>): Promise<Dashboard> {
        return _put(await apiFetch<Dashboard>(`/dashboards/${id}/widgets`, { method: 'POST', body: widget }))
    }

    async function removeWidget(id: string, widgetId: string): Promise<Dashboard> {
        return _put(await apiFetch<Dashboard>(`/dashboards/${id}/widgets/${widgetId}`, { method: 'DELETE' }))
    }

    function runRecipe(recipe: Recipe): Promise<RecipeResult> {
        return apiFetch<RecipeResult>('/recipes/run', { method: 'POST', body: { recipe } })
    }

    /**
     * Run a recipe into a widget's state: its result, the API's refusal, or the failure. The
     * previous result stays while a rerun is in flight, so a refresh redraws rather than blanks.
     */
    async function runInto(state: WidgetState, recipe: Recipe) {
        state.loading = true
        try {
            state.result = await runRecipe(recipe)
            state.refusal = null
            state.error = null
        }
        catch (e) {
            state.result = null
            state.refusal = recipeRefusal(e)
            state.error = state.refusal ? null : e
        }
        finally {
            state.loading = false
        }
    }

    function $reset() {
        dashboards.value = []
        loaded.value = false
        loading.value = false
        error.value = null
    }

    watch(() => useOrganisationStore().organisation?.id, $reset)

    return {
        dashboards,
        loaded,
        loading,
        error,
        fetchDashboards,
        getDashboard,
        createDashboard,
        renameDashboard,
        deleteDashboard,
        addWidget,
        removeWidget,
        runRecipe,
        runInto,
        $reset,
    }
})
