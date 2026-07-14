import os
from pymongo import MongoClient

mongo_url = "mongodb://dev-ekyam:MoPFOCdWDMByIMH@10.0.1.4:27018/?authSource=admin&directConnection=true"
client = MongoClient(mongo_url)
client_db = client["ekyam_ekyam_ankit_db"]

update = {
    "$set": {
        "api": {
            "base_url": "http://woocommerce-test.local"
        }
    }
}

result = client_db.WriterConfig.update_one({"connector_name": "woocommerce", "entity_name": "orders"}, update)
print("Matched:", result.matched_count, "Modified:", result.modified_count)
