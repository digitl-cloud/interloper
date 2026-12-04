import type { User } from '~/types/user'

export const useUserStore = defineStore('user', () => {
    const { apiFetch } = useApi()

    /**********************
     * State
     **********************/
    const user = ref<User | null>(null)
    const loading = ref(false)
    const error = ref<Error | null>(null)
    const authenticated = computed(() => !!user.value)
    const isSuperAdmin = computed(() => !!user.value?.is_super_admin)
    const agentAvailable = computed(() => !!user.value?.features?.agent)
    // Off, every caller acts as the local developer: there is no signing in or out.
    const loginEnabled = computed(() => !!user.value?.features?.login)

    /**********************
     * Actions
     **********************/
    async function fetchMe() {
        loading.value = true
        try {
            user.value = await apiFetch<User>('/auth/me')
            setDisplayTimeZone(user.value.timezone)
        }
        catch {
            user.value = null
        }
        finally {
            loading.value = false
        }
    }

    async function updateProfile(patch: { name?: string, timezone?: string }) {
        user.value = await apiFetch<User>('/auth/me', { method: 'PATCH', body: patch })
        setDisplayTimeZone(user.value.timezone)
    }

    function signIn(provider: string, redirect?: string) {
        const params = redirect ? `?redirect=${encodeURIComponent(redirect)}` : ''
        window.location.href = `/api/auth/${encodeURIComponent(provider)}/login${params}`
    }

    async function signOut() {
        await apiFetch('/auth/logout', { method: 'POST' })
        // A full page load: clearing the user under the organisation's pages would run them without an
        // organisation until the login page loads, and the next person must start from empty stores.
        window.location.assign('/login')
    }

    function findProfile(): User | null {
        return user.value
    }

    function requireProfile(): User {
        if (!user.value) {
            throw new Error('Profile not loaded')
        }
        return user.value
    }

    return {
        user,
        loading,
        error,
        authenticated,
        isSuperAdmin,
        agentAvailable,
        loginEnabled,
        findProfile,
        requireProfile,
        fetchMe,
        updateProfile,
        signIn,
        signOut,
    }
})
