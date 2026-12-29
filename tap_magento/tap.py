"""Magento tap class."""

from typing import List

from hotglue_singer_sdk import Tap, Stream
from hotglue_singer_sdk import typing as th  # JSON schema typing helpers

from tap_magento.streams import (
    OrdersStream,
    ProductsStream,
    ProductAttributesStream,
    ProductAttributeDetailsStream,
    ProductItemStocksStream,
    ProductStockStatusesStream,
    CategoryStream,
    SaleRulesStream,
    CouponsStream,
    InvoicesStream,
    StoreConfigsStream,
    StoreWebsitesStream,
    StoresStream,
    SourceItemsStream,
    CartsStream,
    CreditMemosStream,
    CustomersStream,
    ProductsRenderInfoStream,
    PricesStream
)


STREAM_TYPES = [
    # UsersStream,
    OrdersStream,
    ProductsStream,
    ProductAttributesStream,
    ProductAttributeDetailsStream,
    ProductItemStocksStream,
    ProductStockStatusesStream,
    CategoryStream,
    SaleRulesStream,
    CouponsStream,
    InvoicesStream,
    StoreConfigsStream,
    StoreWebsitesStream,
    StoresStream,
    SourceItemsStream,
    CartsStream,
    CreditMemosStream,
    CustomersStream,
    ProductsRenderInfoStream,
    PricesStream
]


class TapMagento(Tap):
    """Magento tap class."""

    name = "tap-magento"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "access_token",
            th.StringType,
            description="The token to authenticate against the API service",
        ),
        th.Property("username", th.StringType),
        th.Property("password", th.StringType),
        th.Property(
            "start_date",
            th.DateTimeType,
            description="The earliest record date to sync",
        ),
        th.Property(
            "end_date",
            th.DateTimeType,
            description="The latest record date to sync",
        ),
        th.Property(
            "store_url", th.StringType, required=True, description="The store url"
        ),
        th.Property(
            "cost_field",
            th.StringType,
            description="Magento product attribute code used for cost by the unified ETL. Defaults to cost.",
        ),
        th.Property(
            "throttle_seconds",
            th.NumberType,
            description="Optional delay in seconds between page requests to avoid overloading the source platform. Defaults to 0 (no throttling).",
        ),
    ).to_dict()

    def discover_streams(self) -> List[Stream]:
        """Return a list of discovered streams."""
        return [stream_class(tap=self) for stream_class in STREAM_TYPES]


if __name__ == "__main__":
    TapMagento.cli()
