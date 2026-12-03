"""Standardized exception hierarchy. All internal errors map to safe HTTP responses here."""
from fastapi import HTTPException, status


class ShardDriveError(Exception):
    """Base for all application errors."""
    http_status: int = status.HTTP_500_INTERNAL_SERVER_ERROR
    public_detail: str = "Internal server error"

    def to_http(self) -> HTTPException:
        return HTTPException(status_code=self.http_status, detail=self.public_detail)


class NotFoundError(ShardDriveError):
    http_status = status.HTTP_404_NOT_FOUND
    public_detail = "Resource not found"


class ForbiddenError(ShardDriveError):
    http_status = status.HTTP_403_FORBIDDEN
    public_detail = "Access denied"


class ConflictError(ShardDriveError):
    http_status = status.HTTP_409_CONFLICT
    public_detail = "Conflict"


class QuotaExceededError(ShardDriveError):
    http_status = status.HTTP_413_REQUEST_ENTITY_TOO_LARGE
    public_detail = "Storage quota exceeded"


class UploadExpiredError(ShardDriveError):
    http_status = status.HTTP_410_GONE
    public_detail = "Upload session expired"


class StorageUnavailableError(ShardDriveError):
    http_status = status.HTTP_503_SERVICE_UNAVAILABLE
    public_detail = "Storage service temporarily unavailable"


class InvalidTokenError(ShardDriveError):
    http_status = status.HTTP_401_UNAUTHORIZED
    public_detail = "Invalid or expired token"


class TokenReuseError(ShardDriveError):
    """Refresh token reuse detected — possible token theft."""
    http_status = status.HTTP_401_UNAUTHORIZED
    public_detail = "Invalid or expired token"


class ConcurrentModificationError(ShardDriveError):
    http_status = status.HTTP_409_CONFLICT
    public_detail = "Concurrent modification detected, please retry"


class ChunkIntegrityError(ShardDriveError):
    http_status = status.HTTP_400_BAD_REQUEST
    public_detail = "Chunk integrity verification failed"
