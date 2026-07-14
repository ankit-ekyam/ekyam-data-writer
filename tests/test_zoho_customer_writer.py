#!/usr/bin/env python3
"""
End-to-end test for Zoho Writer plugin with customers.

Tests the complete flow:
1. Fetch credentials from MongoDB
2. Load template
3. Transform Ekyam standard customer data to Zoho format
4. Push to Zoho CRM API (Contacts)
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


async def test_zoho_customer_writer():
    """Run end-to-end test of Zoho Writer plugin for customers."""
    print("=== Zoho Customer Writer End-to-End Test ===\n")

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
    print("\n2. Loading zoho_customers template...")
    mongo_uri = os.environ.get("MONGO_URI")
    client = MongoClient(mongo_uri)
    template = client["writer_config_templates"]["zoho_customers"].find_one()
    template.pop("_id", None)
    print(f"   ✓ Template loaded: {template['connector']['name']}")

    # 3. Create test customer data (Ekyam standard format)
    print("\n3. Creating test customer...")
    test_customer = {
        "ekyam_standard": {
            "customer_id": {"$numberLong": "7838341627963"},
            "customer_ref": {"$numberLong": "7838341627963"},
            "first_name": "Karissa",
            "last_name": "Nanetta",
            "full_name": "Karissa Nanetta",
            "email": "nanett@gmail.com",
            "username": "nanett@gmail.com",
            "type": "customer",
            "contact_info": {"phone": "+14344664049", "department": "", "timezone": ""},
            "preferences": {
                "opt_in_promotions": "",
                "email_marketing_state": "subscribed",
                "sms_marketing_state": "",
                "country_code": "US",
                "currency": "USD",
            },
            "is_active": True,
            "created_at": "2026-02-06T02:53:14-05:00",
            "updated_at": "2026-02-06T02:53:36-05:00",
            "intelligence": {
                "is_guest": False,
                "segments": "",
                "lifetime_value": "90.47",
                "orders_count": 1,
            },
            "addresses": [
                {
                    "address_id": {"$numberLong": "9333540290619"},
                    "first_name": "Karissa",
                    "last_name": "Nanetta",
                    "company": None,
                    "street": "3002 Northwest 65th Street",
                    "street2": None,
                    "city": "Seattle",
                    "state": "Washington",
                    "state_code": "WA",
                    "zip_code": "98117",
                    "country": "United States",
                    "country_code": "US",
                    "phone": "+14344664049",
                    "is_default": True,
                }
            ],
            "linked_business_entity_id": "",
        },
        "custom": {
            "email_marketing_consent": {
                "state": "subscribed",
                "opt_in_level": "single_opt_in",
                "consent_updated_at": "2026-02-06T02:53:18-05:00",
            },
            "verified_email": True,
            "multipass_identifier": None,
            "tax_exempt": False,
            "tax_exemptions": [],
            "last_order_id": {"$numberLong": "6297730416699"},
            "last_order_name": "#5868848",
            "note": None,
            "admin_graphql_api_id": "gid://shopify/Customer/7838341627963",
        },
    }
    print(
        f"   Name: {test_customer['ekyam_standard']['first_name']} {test_customer['ekyam_standard']['last_name']}"
    )
    print(f"   Email: {test_customer['ekyam_standard']['email']}")

    # 4. Transform
    print("\n4. Transforming to Zoho CRM format...")
    transformer = ZohoTransformerPlugin()
    transformed = await transformer.transform(test_customer, template, "customers")
    print(f"   ✓ Transformed data:")
    print(json.dumps(transformed, indent=4))

    # 5. Push to Zoho
    print("\n5. Pushing to Zoho CRM API...")
    writer = ZohoWriterPlugin()
    result = await writer.push(transformed, template, "customers", auth_context)
    print("\n6. Result:")
    print(json.dumps(result, indent=2))

    print("\n=== Test Complete ===")


if __name__ == "__main__":
    asyncio.run(test_zoho_customer_writer())
