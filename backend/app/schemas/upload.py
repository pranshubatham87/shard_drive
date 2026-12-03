from pydantic import BaseModel
from typing import Optional, Dict
from datetime import datetime
import uuid


class InitiateUploadRequest(BaseModel):
    filename: str
    content_type: str
    total_size_bytes: int
    total_chunks: int


class InitiateUploadResponse(BaseModel):
    upload_id: uuid.UUID
    chunk_size_bytes: int
    expires_at: datetime


class UploadStatusResponse(BaseModel):
    upload_id: uuid.UUID
    status: str
    filename: str
    total_chunks: int
    uploaded_chunks: int
    chunk_manifest: Dict

    model_config = {"from_attributes": True}


class CompleteUploadResponse(BaseModel):
    file_id: uuid.UUID
    name: str
    size_bytes: int
    content_hash: str
    version: int
