import uuid
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]
Price = Annotated[Decimal, Field(ge=0, max_digits=12, decimal_places=2)]
Quantity = Annotated[int, Field(ge=0, le=2_147_483_647)]


class ProductCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Name
    description: str | None = None
    price: Price
    sale_starts_at: AwareDatetime
    quantity: Quantity


class ProductUpdate(BaseModel):
    """Only the fields that were sent are changed. Stock changes go through restock."""

    model_config = ConfigDict(extra="forbid")

    name: Name | None = None
    description: str | None = None
    price: Price | None = None
    sale_starts_at: AwareDatetime | None = None
    is_active: bool | None = None

    @model_validator(mode="after")
    def reject_nulls(self) -> "ProductUpdate":
        for field in self.model_fields_set - {"description"}:
            if getattr(self, field) is None:
                raise ValueError(f"{field} cannot be null")
        return self


class Restock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quantity: Annotated[int, Field(ge=1, le=1_000_000)]


class ProductView(BaseModel):
    id: uuid.UUID
    name: str
    description: str | None
    price: Decimal  # serialised as a string, e.g. "1500000.00"
    sale_starts_at: AwareDatetime
    status: Literal["upcoming", "on_sale", "sold_out"]
    available: int | None  # null = the stock counter is not loaded


class ProductResponse(ProductView):
    server_time: AwareDatetime


class ProductList(BaseModel):
    server_time: AwareDatetime
    items: list[ProductView]
