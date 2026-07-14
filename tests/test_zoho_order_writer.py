#!/usr/bin/env python3
"""
End-to-end test for Zoho Writer plugin with orders.

Tests the complete flow:
1. Fetch credentials from MongoDB
2. Load template
3. Transform Ekyam standard order data to Zoho format
4. Push to Zoho Inventory API (Sales Orders)
"""

import asyncio
import os
import sys
import json

# Add project to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv
from pymongo import MongoClient
from models.mongo_repository import MongoRepository
from plugins.zoho.zoho_transformer import ZohoTransformerPlugin
from plugins.zoho.zoho_writer import ZohoWriterPlugin

load_dotenv()


async def test_zoho_order_writer():
    """Run end-to-end test of Zoho Writer plugin for orders."""
    print("=== Zoho Order Writer End-to-End Test ===\n")

    # 1. Fetch auth credentials using MongoRepository
    print("1. Fetching credentials from MongoDB...")
    repo = MongoRepository()
    auth_context = await repo.get_auth_credentials(
        db_name="ekyam_ayata_db",
        org_id="694ab017ac6979af1ea23334",
        connector_name="zoho",
    )

    if not auth_context:
        print("   ✗ Failed to fetch credentials")
        return

    print(
        f"   ✓ refresh_token: {'Present' if auth_context.get('refresh_token') else 'Missing'}"
    )
    print(
        f"   ✓ client_id: {'Present' if auth_context.get('client_id') else 'Missing'}"
    )
    print(
        f"   ✓ zoho_organization_id: {auth_context.get('zoho_organization_id', 'Missing')}"
    )

    # 2. Get template
    print("\n2. Loading zoho_orders template...")
    mongo_uri = os.environ.get("MONGO_URI")
    client = MongoClient(mongo_uri)
    template = client["writer_config_templates"]["zoho_orders"].find_one()
    template.pop("_id", None)
    print(f"   ✓ Template loaded: {template['connector']['name']}")

    # 3. Create test order data (Ekyam standard format)
    print("\n3. Creating test order...")
    test_order = {
        "ekyam_standard": {
            "order_id": {"$numberLong": "6296916000827"},
            "order_number": 5868290,
            "order_name": "#5868290",
            "order_type": "shopify_draft_order",
            # Use the customer we created in Zoho Inventory
            "zoho_customer_id": "7844666000000108004",
            "customer": {
                "id": {"$numberLong": "7668284162107"},
                "name": "Ashley Esquivel",
                "first_name": "Ashley",
                "last_name": "Esquivel",
                "email": "ashleyesq11@gmail.com",
                "phone": None,
                "type": "disabled",
            },
            "location": {"id": None, "name": ""},
            "business_entity": {"id": "MTMwNDMwMTM0MzMx", "name": "", "code": ""},
            "sales_channel": {
                "channel_id": 1354745,
                "name": "shopify_draft_order",
                "type": "",
                "status": "",
            },
            "status": None,
            "financial_status": "paid",
            "payment_status": "paid",
            "currency": "USD",
            "presentment_currency": "USD",
            "totals": {
                "subtotal": "34.00",
                "shipping": "0.00",
                "tax": "0.00",
                "discounts": "34.00",
                "grand_total": "0.00",
                "balance_due": "0.00",
            },
            "order_items": [
                {
                    "line_item_id": {"$numberLong": "17457117528123"},
                    "variant_id": {"$numberLong": "39280661037115"},
                    "product_id": {"$numberLong": "6543859482683"},
                    "sku": "UPJACK60005",
                    "name_at_sale": "Kids lightweight puffer jacket - cherry / 5 / In stock",
                    "title": "Kids lightweight puffer jacket",
                    "quantity": 1,
                    "price_per_unit": "34.00",
                    "line_item_total": "34.00",
                    "total_discount": "0.00",
                    "fulfillment_status": None,
                    "fulfillable_quantity": 1,
                    "requires_shipping": True,
                    "taxable": True,
                    "vendor": "Primary.com",
                    "gift_card": False,
                }
            ],
            "shipping_address": {
                "receiver_name": "Ashley Esquivel",
                "first_name": "Ashley",
                "last_name": "Esquivel",
                "company": None,
                "street": "330 Espinoza Street",
                "street2": None,
                "city": "Erie",
                "state": "Colorado",
                "state_code": "CO",
                "zip_code": "80516",
                "country": "United States",
                "country_code": "US",
                "phone": "7033284786",
            },
            "billing_address": {
                "receiver_name": "Ashley Esquivel",
                "first_name": "Ashley",
                "last_name": "Esquivel",
                "company": None,
                "street": "330 Espinoza Street",
                "street2": None,
                "city": "Erie",
                "state": "Colorado",
                "state_code": "CO",
                "zip_code": "80516",
                "country": "United States",
                "country_code": "US",
                "phone": "7033284786",
            },
            "applied_promotions": [
                {"code": "300", "amount": "34.00", "type": "fixed_amount"}
            ],
            "notes": "Test order from Ekyam",
            "order_placed_at": {
                "date": "2026-02-05",
                "processed_at": "2026-02-05T15:19:07-05:00",
            },
            "updated_at": "2026-02-05T15:19:07-05:00",
        },
    }
    print(f"   Order: {test_order['ekyam_standard']['order_name']}")
    print(f"   Customer: {test_order['ekyam_standard']['customer']['name']}")
    print(f"   Items: {len(test_order['ekyam_standard']['order_items'])}")

    # 4. Transform
    print("\n4. Transforming to Zoho Inventory format...")
    transformer = ZohoTransformerPlugin()
    transformed = await transformer.transform(test_order, template, "orders")
    print("   ✓ Transformed data:")
    print(json.dumps(transformed, indent=4))

    # 5. Push to Zoho
    print("\n5. Pushing to Zoho Inventory API...")
    writer = ZohoWriterPlugin()
    result = await writer.push(transformed, template, "orders", auth_context)
    print("\n6. Result:")
    print(json.dumps(result, indent=2))

    print("\n=== Test Complete ===")


if __name__ == "__main__":
    asyncio.run(test_zoho_order_writer())
