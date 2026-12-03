import uuid
from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import get_current_user
from app.db.session import get_db
from app.models.user import User
from app.schemas.file import FileResponse, FileListResponse, FileVersionResponse, RestoreVersionRequest
from app.services.file import list_files, get_file, stream_file_download, get_file_versions, restore_file_version, soft_delete_file
from app.services.storage import retrieve_chunk

router = APIRouter(prefix="/files", tags=["files"])


@router.get("", response_model=FileListResponse)
async def list_files_endpoint(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    files, total = await list_files(db, user, page, page_size)
    return FileListResponse(
        items=[FileResponse.model_validate(f) for f in files],
        total=total,
        page=page,
        page_size=page_size,
    )


@router.get("/{file_id}", response_model=FileResponse)
async def get_file_endpoint(
    file_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    file = await get_file(db, user, file_id)
    return FileResponse.model_validate(file)


@router.get("/{file_id}/download")
async def download_file(
    file_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    file, chunks = await stream_file_download(db, user, file_id)

    async def chunk_generator():
        for chunk in chunks:
            data = await retrieve_chunk(chunk.content_hash, chunk.storage_nodes)
            yield data

    return StreamingResponse(
        chunk_generator(),
        media_type=file.content_type or "application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{file.name}"'},
    )


@router.get("/{file_id}/versions")
async def list_versions(
    file_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    versions = await get_file_versions(db, user, file_id)
    return [FileVersionResponse.model_validate(v) for v in versions]


@router.post("/{file_id}/restore", response_model=FileResponse)
async def restore_version(
    file_id: uuid.UUID,
    data: RestoreVersionRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    file = await restore_file_version(db, user, file_id, data.version_id)
    return FileResponse.model_validate(file)


@router.delete("/{file_id}", status_code=204)
async def delete_file(
    file_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    await soft_delete_file(db, user, file_id)
