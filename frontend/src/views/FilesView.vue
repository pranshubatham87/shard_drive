<template>
  <div class="layout">
    <!-- Sidebar / header -->
    <header class="topbar">
      <span class="brand">ShardDrive</span>
      <div class="user-info" v-if="auth.user">
        <span class="quota">
          {{ formatBytes(auth.user.storage_used_bytes) }} /
          {{ formatBytes(auth.user.storage_quota_bytes) }}
        </span>
        <button class="btn-ghost" @click="auth.logout(); router.push('/login')">Sign out</button>
      </div>
    </header>

    <main class="content">
      <!-- Upload zone -->
      <div
        class="drop-zone"
        :class="{ dragging }"
        @dragover.prevent="dragging = true"
        @dragleave.prevent="dragging = false"
        @drop.prevent="onDrop"
        @click="fileInput?.click()"
      >
        <input ref="fileInput" type="file" multiple hidden @change="onFileInput" />
        <p class="drop-label">
          {{ dragging ? 'Drop files here' : 'Click or drag files to upload' }}
        </p>
      </div>

      <!-- Active uploads -->
      <div v-if="uploads.length" class="uploads-list">
        <div v-for="u in uploads" :key="u.name" class="upload-item">
          <span class="upload-name">{{ u.name }}</span>
          <span class="upload-pct">{{ u.pct }}%</span>
          <div class="progress-bar">
            <div class="progress-fill" :style="{ width: u.pct + '%' }" />
          </div>
          <span v-if="u.error" class="upload-error">{{ u.error }}</span>
        </div>
      </div>

      <!-- File list -->
      <div class="file-list-header">
        <span class="col-name">Name</span>
        <span class="col-size">Size</span>
        <span class="col-date">Modified</span>
        <span class="col-actions"></span>
      </div>

      <div v-if="loading" class="empty-state">Loading…</div>
      <div v-else-if="files.length === 0" class="empty-state">No files yet.</div>

      <div v-for="file in files" :key="file.id" class="file-row">
        <span class="col-name file-name">{{ file.name }}</span>
        <span class="col-size">{{ formatBytes(file.size_bytes) }}</span>
        <span class="col-date">{{ formatDate(file.updated_at) }}</span>
        <span class="col-actions">
          <button class="btn-icon" title="Download" @click="handleDownload(file)">⬇</button>
          <button class="btn-icon btn-danger" title="Delete" @click="handleDelete(file)">✕</button>
        </span>
      </div>
    </main>
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { useRouter } from 'vue-router'
import { useAuthStore } from '../stores/auth'
import {
  listFiles,
  deleteFile,
  downloadFile,
  initiateUpload,
  uploadChunk,
  finalizeUpload,
  formatBytes,
  type FileRecord,
} from '../api/files'

const router = useRouter()
const auth = useAuthStore()

const files = ref<FileRecord[]>([])
const loading = ref(true)
const dragging = ref(false)
const fileInput = ref<HTMLInputElement | null>(null)

interface UploadProgress {
  name: string
  pct: number
  error: string
}
const uploads = ref<UploadProgress[]>([])

async function fetchFiles() {
  loading.value = true
  try {
    files.value = await listFiles()
  } finally {
    loading.value = false
  }
}

onMounted(fetchFiles)

function formatDate(iso: string) {
  return new Date(iso).toLocaleDateString(undefined, {
    year: 'numeric', month: 'short', day: 'numeric',
  })
}

async function handleDelete(file: FileRecord) {
  if (!confirm(`Delete "${file.name}"?`)) return
  await deleteFile(file.id)
  await fetchFiles()
}

async function handleDownload(file: FileRecord) {
  await downloadFile(file.id, file.name)
}

function onDrop(e: DragEvent) {
  dragging.value = false
  const items = Array.from(e.dataTransfer?.files ?? [])
  uploadFiles(items)
}

function onFileInput(e: Event) {
  const items = Array.from((e.target as HTMLInputElement).files ?? [])
  uploadFiles(items)
  if (fileInput.value) fileInput.value.value = ''
}

const CHUNK_SIZE = 5 * 1024 * 1024 // 5 MB

async function uploadFiles(selected: File[]) {
  for (const file of selected) {
    const prog: UploadProgress = { name: file.name, pct: 0, error: '' }
    uploads.value.push(prog)
    try {
      const { upload_id } = await initiateUpload(file.name, file.size, file.type || 'application/octet-stream')
      const totalChunks = Math.max(1, Math.ceil(file.size / CHUNK_SIZE))
      for (let i = 0; i < totalChunks; i++) {
        const blob = file.slice(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE)
        await uploadChunk(upload_id, i, blob)
        prog.pct = Math.round(((i + 1) / totalChunks) * 95)
      }
      await finalizeUpload(upload_id)
      prog.pct = 100
      await fetchFiles()
    } catch (err: unknown) {
      const detail = (err as { response?: { data?: { detail?: string } } })?.response?.data?.detail
      prog.error = detail ?? 'Upload failed'
    } finally {
      setTimeout(() => {
        uploads.value = uploads.value.filter((u) => u !== prog)
      }, 3000)
    }
  }
}
</script>

<style scoped>
.layout {
  display: flex;
  flex-direction: column;
  min-height: 100vh;
  background: var(--bg);
  color: var(--fg);
}

.topbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 max(16px, env(safe-area-inset-left, 0px));
  height: 56px;
  background: var(--surface);
  border-bottom: 1px solid var(--border);
  position: sticky;
  top: 0;
  z-index: 10;
}

.brand {
  font-weight: 700;
  font-size: 1.125rem;
  color: var(--accent);
}

.user-info {
  display: flex;
  align-items: center;
  gap: 1rem;
}

.quota {
  font-size: 0.8125rem;
  color: var(--fg-muted);
}

.content {
  padding: 1.5rem max(16px, env(safe-area-inset-left, 0px));
  max-width: 900px;
  width: 100%;
  margin: 0 auto;
  box-sizing: border-box;
}

.drop-zone {
  border: 2px dashed var(--border);
  border-radius: 10px;
  padding: 2rem;
  text-align: center;
  cursor: pointer;
  transition: border-color 0.15s, background 0.15s;
  margin-bottom: 1.5rem;
}

.drop-zone:hover,
.drop-zone.dragging {
  border-color: var(--accent);
  background: var(--accent-glow);
}

.drop-label {
  color: var(--fg-muted);
  font-size: 0.9375rem;
  margin: 0;
}

.uploads-list {
  display: flex;
  flex-direction: column;
  gap: 0.5rem;
  margin-bottom: 1.5rem;
}

.upload-item {
  display: grid;
  grid-template-columns: 1fr auto;
  grid-template-rows: auto 6px auto;
  gap: 0.25rem 0.75rem;
  align-items: center;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.625rem 0.875rem;
}

.upload-name { font-size: 0.875rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.upload-pct { font-size: 0.75rem; color: var(--fg-muted); text-align: right; }
.progress-bar {
  grid-column: 1 / -1;
  height: 6px;
  background: var(--border);
  border-radius: 99px;
  overflow: hidden;
}
.progress-fill { height: 100%; background: var(--accent); border-radius: 99px; transition: width 0.2s; }
.upload-error { grid-column: 1 / -1; font-size: 0.75rem; color: var(--danger); }

.file-list-header,
.file-row {
  display: grid;
  grid-template-columns: 1fr 90px 110px 80px;
  gap: 0.5rem;
  align-items: center;
  padding: 0.5rem 0.75rem;
  font-size: 0.875rem;
}

.file-list-header {
  color: var(--fg-muted);
  font-size: 0.75rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  border-bottom: 1px solid var(--border);
  margin-bottom: 0.25rem;
}

.file-row {
  border-radius: 6px;
  transition: background 0.1s;
}

.file-row:hover {
  background: var(--surface);
}

.file-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.col-actions {
  display: flex;
  gap: 0.25rem;
  justify-content: flex-end;
}

.btn-icon {
  background: none;
  border: 1px solid var(--border);
  border-radius: 4px;
  padding: 0.2rem 0.4rem;
  cursor: pointer;
  color: var(--fg);
  font-size: 0.75rem;
  transition: background 0.1s;
}

.btn-icon:hover { background: var(--surface); }
.btn-icon.btn-danger:hover { background: var(--danger-bg); border-color: var(--danger); color: var(--danger); }

.btn-ghost {
  background: none;
  border: none;
  cursor: pointer;
  color: var(--fg-muted);
  font-size: 0.875rem;
  padding: 0.25rem 0.5rem;
  border-radius: 4px;
  transition: color 0.1s, background 0.1s;
}

.btn-ghost:hover { color: var(--fg); background: var(--surface); }

.empty-state {
  padding: 2rem;
  text-align: center;
  color: var(--fg-muted);
  font-size: 0.9375rem;
}

@media (max-width: 540px) {
  .file-list-header,
  .file-row {
    grid-template-columns: 1fr 70px 70px;
  }
  .col-date { display: none; }
}
</style>
