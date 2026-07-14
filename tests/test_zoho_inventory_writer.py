#!/usr/bin/env python3
"""
End-to-end test for Zoho Writer plugin with inventory.

Tests the complete flow:
1. Fetch credentials from MongoDB
2. Load template
3. Transform Ekyam standard inventory data to Zoho format
4. Push to Zoho Inventory API (Inventory Adjustments)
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


async def test_zoho_inventory_writer():
    """Run end-to-end test of Zoho Writer plugin for inventory."""
    print("=== Zoho Inventory Writer End-to-End Test ===\n")

    # 1. Fetch auth credentials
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
    print("\n2. Loading zoho_inventory template...")
    mongo_uri = os.environ.get("MONGO_URI")
    client = MongoClient(mongo_uri)
    template = client["writer_config_templates"]["zoho_inventory"].find_one()
    template.pop("_id", None)
    print(f"   ✓ Template loaded: {template['connector']['name']}")

    # 3. Create test inventory data (Ekyam standard format)
    print("\n3. Creating test inventory data...")
    test_inventory = {
        "ekyam_standard": {
            "inventory_id": "",
            "inventory_ref": "",
            "variant_id": {"$numberLong": "41374114873403"},
            "location_id": {"$numberLong": "38275579963"},
            # Use an existing Zoho Inventory item
            "zoho_item_id": "7844666000000104001",
            "quantity": 5,
            "status": "",
            "created_at": "",
            "updated_at": "2026-02-10",
            "external_identifiers": [
                {
                    "source_system": "",
                    "identifier": {"$numberLong": "41374114873403"},
                    "last_updated_from_source": "2026-02-10T16:00:00-05:00",
                }
            ],
            "custom_attributes": {},
        },
    }
    print(
        f"   Variant ID: {test_inventory['ekyam_standard']['variant_id']['$numberLong']}"
    )
    print(f"   Quantity: {test_inventory['ekyam_standard']['quantity']}")

    # 4. Transform
    print("\n4. Transforming to Zoho Inventory format...")
    transformer = ZohoTransformerPlugin()
    transformed = await transformer.transform(test_inventory, template, "inventory")
    print("   ✓ Transformed data:")
    print(json.dumps(transformed, indent=4))

    # 5. Push to Zoho
    print("\n5. Pushing to Zoho Inventory API...")
    writer = ZohoWriterPlugin()
    result = await writer.push(transformed, template, "inventory", auth_context)
    print("\n6. Result:")
    print(json.dumps(result, indent=2))

    print("\n=== Test Complete ===")


if __name__ == "__main__":
    asyncio.run(test_zoho_inventory_writer())
