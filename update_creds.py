import os
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv(r'C:\Users\Ankit\Downloads\data-writer-env-dev\.env')
from core_lib.crypto.aes_cipher import encrypt

mongo_url = 'mongodb://dev-ekyam:MoPFOCdWDMByIMH@10.0.1.4:27018/?authSource=admin&directConnection=true'
client = MongoClient(mongo_url)
client_db = client['ekyam_ekyam_ankit_db']

consumer_key = 'ck_de78eb2e4834f0e640f6dc538645dbbf7b2a3692'
consumer_secret = 'cs_ee44b0ef8d5243b6235ba47b3bbdcd04b6691fac'

consumer_key_enc = encrypt(consumer_key)
consumer_secret_enc = encrypt(consumer_secret)

update = {
    '$set': {
        'headers.consumer_key': consumer_key_enc,
        'headers.consumer_secret': consumer_secret_enc
    }
}

result = client_db.Connector.update_one({'machineName': 'woocommerce'}, update)
print('Matched:', result.matched_count, 'Modified:', result.modified_count)
