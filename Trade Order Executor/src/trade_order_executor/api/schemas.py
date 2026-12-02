from pydantic import BaseModel, Field, model_validator

from ..domain.orders import ActionStatus, Side


class PlaceOrderRequest(BaseModel):
    instrument: str = Field(min_length=1)
    side: Side
    quantity: int = Field(gt=0)
    price: float = Field(gt=0)


class ModifyOrderRequest(BaseModel):
    quantity: int | None = Field(default=None, gt=0)
    price: float | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def has_change(self):
        if self.quantity is None and self.price is None:
            raise ValueError("quantity or price is required")
        return self


class ActionAccepted(BaseModel):
    action_id: str
    order_id: str
    status: ActionStatus
