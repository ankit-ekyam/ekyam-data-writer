import os
from pymongo import MongoClient

mongo_url = "mongodb://dev-ekyam:MoPFOCdWDMByIMH@10.0.1.4:27018/?authSource=admin&directConnection=true"
client = MongoClient(mongo_url)

client_db = client["ekyam_ekyam_ankit_db"]

connector = client_db.Connector.find_one({"machineName": "woocommerce"})
print("Connector in client DB:", connector is not None)
if not connector:
    client_db.Connector.insert_one({
        "machineName": "woocommerce",
        "organizationId": "6a4e6438e168f765da89e2bd",
        "authType": "basic",
        "deleted": False,
        "credentials": {
            "Consumer_key": "ck_f91910885beca679afda4d753d5d6d3b59db4891",
            "Consumer_secret": "cs_ce0f069f0df61adddc83112146ce56364f1ec814"
        },
        "base_url": "http://woocommerce-test.local"
    })
    print("Inserted Connector into client DB")

writer_config = client_db.WriterConfig.find_one({"connector_name": "woocommerce", "entity_name": "orders"})
print("WriterConfig in client DB:", writer_config is not None)
if not writer_config:
    client_db.WriterConfig.insert_one({
        "connector_name": "woocommerce",
        "entity_name": "orders",
        "workflow_id": "6a4e6477fc1db92266d16ad3",
        "mapping": {},
        "target_endpoint": "/wp-json/wc/v3/orders"
    })
    print("Inserted WriterConfig into client DB")

print("Done")
