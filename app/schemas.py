from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class LeadWebhookPayload(BaseModel):
    model_config = ConfigDict(extra="allow")

    external_lead_id: str = Field(min_length=1, max_length=255)
    name: str = Field(default="", max_length=255)
    company: str = Field(default="", max_length=255)
    email: str = Field(min_length=3, max_length=255)
    message: str = Field(default="")
    source_metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", "name", "company", "email", "message", mode="before")
    @classmethod
    def _strip_string(cls, value: Any) -> str:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise ValueError("Field must be a string")
        return value.strip()

    @field_validator("email")
    @classmethod
    def _validate_email(cls, value: str) -> str:
        if "@" not in value or "." not in value.split("@")[-1]:
            raise ValueError("Invalid email address")
        return value


class QualificationOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    score: int = Field(ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(min_length=1, max_length=128)
    reasoning: str = Field(min_length=1, max_length=250)


class WebhookAckResponse(BaseModel):
    lead_id: UUID
    external_lead_id: str
    status: str
    duplicate: bool
    correlation_id: str


class QualificationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    score: int
    tier: str
    intent_category: str
    reasoning: str
    model_used: str
    attempts: int
    created_at: datetime


class DeliveryAttemptResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    attempt_number: int
    delivery_id: str
    target_url: str
    http_status: int | None
    response_body: str | None
    error_message: str | None
    duration_ms: int | None
    created_at: datetime


class LeadResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    tenant_id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    message: str
    source_metadata: dict[str, Any]
    correlation_id: str | None
    status: str
    error_message: str | None
    created_at: datetime
    updated_at: datetime
    qualification_result: QualificationResponse | None = None


class LeadDetailResponse(LeadResponse):
    delivery_attempts: list[DeliveryAttemptResponse] = Field(default_factory=list)


class LeadListResponse(BaseModel):
    items: list[LeadResponse]
    total: int
    limit: int
    offset: int


class ReplayResponse(BaseModel):
    lead_id: UUID
    status: str
    delivery_id: str
    correlation_id: str
    queued: bool
    message: str
