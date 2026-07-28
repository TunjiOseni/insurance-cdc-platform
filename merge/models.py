from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Optional


@dataclass
class PolicyEvent:
    PolicyID: int
    PolicyNumber: str
    CustomerID: int
    ProductID: int
    AgentID: int
    BranchID: int

    PolicyStartDate: date
    PolicyEndDate: date

    PremiumAmount: Optional[Decimal]
    PaymentFrequency: str
    SumAssured: Optional[Decimal]

    PolicyStatus: str
    DateCreated: datetime
    PolicyTermYears: int

    cdc_operation: str
    partition: int
    offset: int

    ProcessingTimestamp: datetime
