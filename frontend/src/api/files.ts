import api from './client'

export interface FileRecord {
  id: string
  name: string
  size_bytes: number
  content_type: string
  created_at: string
  updated_at: string
  status: string
}

export interface UploadInitResponse {
  upload_id: string
  chunk_size_bytes: number
}

export async function listFiles(): Promise<FileRecord[]> {
  const resp = await api.get('/api/v1/files')
  return resp.data.items ?? resp.data
}

export async function deleteFile(fileId: string): Promise<void> {
  await api.delete(`/api/v1/files/${fileId}`)
}

export async function downloadFile(fileId: string, filename: string): Promise<void> {
  const resp = await api.get(`/api/v1/files/${fileId}/download`, { responseType: 'blob' })
  const url = URL.createObjectURL(resp.data)
  const a = document.createElement('a')
  a.href = url
  a.download = filename
  a.click()
  URL.revokeObjectURL(url)
}

const CHUNK_SIZE = 5 * 1024 * 1024 // 5 MB

export async function initiateUpload(
  filename: string,
  size: number,
  contentType: string,
): Promise<UploadInitResponse> {
  const total_chunks = Math.max(1, Math.ceil(size / CHUNK_SIZE))
  const resp = await api.post('/api/v1/uploads/initiate', {
    filename,
    total_size_bytes: size,
    total_chunks,
    content_type: contentType,
  })
  return resp.data
}

export async function uploadChunk(
  uploadId: string,
  chunkIndex: number,
  data: Blob,
): Promise<void> {
  const form = new FormData()
  form.append('chunk', data, 'chunk')
  await api.put(`/api/v1/uploads/${uploadId}/chunks/${chunkIndex}`, form, {
    headers: { 'Content-Type': 'multipart/form-data' },
  })
}

export async function finalizeUpload(uploadId: string): Promise<FileRecord> {
  const resp = await api.post(`/api/v1/uploads/${uploadId}/complete`)
  return resp.data
}

export function formatBytes(bytes: number): string {
  if (bytes === 0) return '0 B'
  const k = 1024
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB']
  const i = Math.floor(Math.log(bytes) / Math.log(k))
  return `${parseFloat((bytes / Math.pow(k, i)).toFixed(1))} ${sizes[i]}`
}
