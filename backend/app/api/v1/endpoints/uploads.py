import uuid
from fastapi import APIRouter, Depends, UploadFile, File, Path
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dependencies import get_current_user
from app.core.rate_limit import check_rate_limit
from app.db.session import get_db
from app.models.user import User
from app.schemas.upload import InitiateUploadRequest, InitiateUploadResponse, UploadStatusResponse, CompleteUploadResponse
from app.services.upload import initiate_upload, upload_chunk, complete_upload, get_upload_status

router = APIRouter(prefix="/uploads", tags=["uploads"])


@router.post("/initiate", response_model=InitiateUploadResponse, status_code=201)
async def initiate(
    data: InitiateUploadRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
    _rl: None = Depends(check_rate_limit),
):
    return await initiate_upload(db, user, data)


@router.put("/{upload_id}/chunks/{chunk_index}")
async def upload_chunk_endpoint(
    upload_id: uuid.UUID,
    chunk_index: int,
    chunk: UploadFile = File(...),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
    _rl: None = Depends(check_rate_limit),
):
    data = await chunk.read()
    result = await upload_chunk(db, user, upload_id, chunk_index, data)
    return result


@router.post("/{upload_id}/complete", response_model=CompleteUploadResponse)
async def complete(
    upload_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
    _rl: None = Depends(check_rate_limit),
):
    return await complete_upload(db, user, upload_id)


@router.get("/{upload_id}", response_model=UploadStatusResponse)
async def upload_status(
    upload_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    return await get_upload_status(db, user, upload_id)
