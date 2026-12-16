from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID, uuid4

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator

Project = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]
EventName = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_.-]{1,80}$")]


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    project: Project
    name: EventName
    user_id: str = Field(min_length=1, max_length=128)
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    path: str = Field(default="/", min_length=1, max_length=512, pattern=r"^/")

    @field_validator("occurred_at")
    @classmethod
    def validate_timestamp(cls, value: datetime) -> datetime:
        if not datetime(1970, 1, 1, tzinfo=timezone.utc) <= value < datetime(2100, 1, 1, tzinfo=timezone.utc):
            raise ValueError("occurred_at must be within 1970–2099 UTC")
        return value
