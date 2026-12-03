from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime
import uuid


class FileResponse(BaseModel):
    id: uuid.UUID
    name: str
    content_type: Optional[str]
    size_bytes: int
    content_hash: Optional[str]
    status: str
    version: int
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class FileListResponse(BaseModel):
    items: List[FileResponse]
    total: int
    page: int
    page_size: int


class FileVersionResponse(BaseModel):
    id: uuid.UUID
    file_id: uuid.UUID
    version_number: int
    size_bytes: int
    content_hash: Optional[str]
    created_at: datetime

    model_config = {"from_attributes": True}


class RestoreVersionRequest(BaseModel):
    version_id: uuid.UUID
