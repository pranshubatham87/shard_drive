import { defineStore } from 'pinia'
import { ref, computed } from 'vue'
import api from '../api/client'

export interface User {
  id: string
  email: string
  username: string
  storage_quota_bytes: number
  storage_used_bytes: number
}

function decodeJwtPayload(token: string): Record<string, unknown> {
  try {
    const base64 = token.split('.')[1].replace(/-/g, '+').replace(/_/g, '/')
    return JSON.parse(atob(base64))
  } catch {
    return {}
  }
}

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string | null>(localStorage.getItem('token'))
  const user = ref<User | null>(null)

  const isAuthenticated = computed(() => !!token.value)

  function setToken(t: string) {
    token.value = t
    localStorage.setItem('token', t)
    api.defaults.headers.common['Authorization'] = `Bearer ${t}`
  }

  function clearToken() {
    token.value = null
    user.value = null
    localStorage.removeItem('token')
    delete api.defaults.headers.common['Authorization']
  }

  async function login(email: string, password: string) {
    const resp = await api.post('/api/v1/auth/login', { email, password })
    setToken(resp.data.access_token)
    localStorage.setItem('userEmail', email)
    const payload = decodeJwtPayload(resp.data.access_token)
    user.value = {
      id: String(payload.sub ?? ''),
      email,
      username: email.split('@')[0],
      storage_quota_bytes: 10737418240,
      storage_used_bytes: 0,
    }
  }

  function logout() {
    clearToken()
  }

  // Restore auth state on page load — verify token is still good
  if (token.value) {
    api.defaults.headers.common['Authorization'] = `Bearer ${token.value}`
    // Ping a lightweight endpoint; clear on 401 (interceptor handles it)
    api.get('/api/v1/files').catch(() => {})
    const payload = decodeJwtPayload(token.value)
    if (payload.sub) {
      const email = localStorage.getItem('userEmail') ?? ''
      user.value = {
        id: String(payload.sub),
        email,
        username: email.split('@')[0],
        storage_quota_bytes: 10737418240,
        storage_used_bytes: 0,
      }
    } else {
      clearToken()
    }
  }

  return { token, user, isAuthenticated, login, logout }
})
