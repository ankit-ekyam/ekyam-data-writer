#!/usr/bin/env python3
"""
End-to-end test for Zoho Writer plugin.

Tests the complete flow:
1. Fetch credentials from MongoDB
2. Load template
3. Transform Ekyam standard data to Zoho format
4. Push to Zoho Inventory API
"""

import asyncio
import os
import sys
import json
import random

# Add project to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dotenv import load_dotenv
from pymongo import MongoClient
from models.mongo_repository import MongoRepository
from plugins.zoho.zoho_transformer import ZohoTransformerPlugin
from plugins.zoho.zoho_writer import ZohoWriterPlugin

load_dotenv()


async def test_zoho_writer():
    """Run end-to-end test of Zoho Writer plugin."""
    print("=== Zoho Writer End-to-End Test ===\n")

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
    print("\n2. Loading zoho_products template...")
    mongo_uri = os.environ.get("MONGO_URI")
    client = MongoClient(mongo_uri)
    template = client["writer_config_templates"]["zoho_products"].find_one()
    template.pop("_id", None)
    print(f"   ✓ Template loaded: {template['connector']['name']}")

    # 3. Create test product data
    print("\n3. Creating test product...")
    test_product = {
        "ekyam_standard": {
            "name": "Ekyam Test Product",
            "sku": f"EKYAM-TEST-{random.randint(1000, 9999)}",
            "description": "Test product created via Zoho Writer plugin",
            "list_price": {"amount": 29.99},
            "cost_price": {"amount": 19.99},
            "reorder_point": 5,
        }
    }
    print(f"   SKU: {test_product['ekyam_standard']['sku']}")

    # 4. Transform
    print("\n4. Transforming to Zoho format...")
    transformer = ZohoTransformerPlugin()
    transformed = await transformer.transform(test_product, template, "products")
    print(f"   ✓ name: {transformed.get('name')}")
    print(f"   ✓ sku: {transformed.get('sku')}")
    print(f"   ✓ rate: ${transformed.get('rate')}")

    # 5. Push to Zoho
    print("\n5. Pushing to Zoho Inventory API...")
    writer = ZohoWriterPlugin()
    result = await writer.push(transformed, template, "products", auth_context)

    # 6. Show results
    print("\n6. Result:")
    print(json.dumps(result, indent=2))

    # 7. Summary
    print("\n=== Summary ===")
    if result.get("status") == "completed":
        for r in result.get("results", []):
            if r.get("status") == "success":
                print("✅ SUCCESS! Product created in Zoho Inventory")
                if r.get("data", {}).get("item", {}).get("item_id"):
                    print(f"   Item ID: {r['data']['item']['item_id']}")
            else:
                print(f"❌ ERROR: {r.get('message')}")
                if r.get("details"):
                    print(f"   Details: {r.get('details')}")
    else:
        print(f"❌ Failed with status: {result.get('status')}")


if __name__ == "__main__":
    asyncio.run(test_zoho_writer())
