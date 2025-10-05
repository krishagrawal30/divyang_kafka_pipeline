#!/usr/bin/env python3
"""
MongoDB Data Verification Script
Verifies data ingestion from the Kafka pipeline
"""

from pymongo import MongoClient
from config import MONGODB_URL, MONGODB_DATABASE, MONGODB_COLLECTION
import json

def verify_data():
    try:
        # Connect to MongoDB
        client = MongoClient(MONGODB_URL)
        db = client[MONGODB_DATABASE]
        collection = db[MONGODB_COLLECTION]
        
        # Get document count
        count = collection.count_documents({})
        print(f"📊 Total documents in MongoDB: {count}")
        
        if count > 0:
            print(f"\n📝 Sample documents from {MONGODB_DATABASE}.{MONGODB_COLLECTION}:")
            print("-" * 60)
            
            # Show sample documents
            for i, doc in enumerate(collection.find().limit(5), 1):
                doc_copy = doc.copy()
                doc_copy['_id'] = str(doc_copy['_id'])  # Convert ObjectId to string
                print(f"{i}. {json.dumps(doc_copy, indent=2)}")
                print("-" * 60)
            
            # Show unique age groups
            age_groups = collection.distinct('age_group')
            print(f"\n🏷️ Unique age groups found: {age_groups}")
            
            # Show latest documents
            print(f"\n⏰ Latest 3 documents:")
            for i, doc in enumerate(collection.find().sort('timestamp', -1).limit(3), 1):
                print(f"{i}. Age Group: {doc.get('age_group', 'N/A')}, "
                      f"Count: {doc.get('total_disabled_persons', 'N/A')}, "
                      f"Timestamp: {doc.get('timestamp', 'N/A')}")
        else:
            print("❌ No documents found in the collection")
            print("💡 Make sure the pipeline is running and data is being produced")
        
        client.close()
        
    except Exception as e:
        print(f"❌ Error connecting to MongoDB: {e}")

if __name__ == "__main__":
    print("🔍 MongoDB Data Verification")
    print("=" * 40)
    verify_data()