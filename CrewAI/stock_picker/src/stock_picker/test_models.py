from openai import OpenAI
from dotenv import load_dotenv
import os

load_dotenv()  # 👈 this loads the .env file

client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

try:

    models = client.models.list()
    for model in models.data:
        print(model.id)

    response = client.embeddings.create(
        model="text-embedding-3-small",
        input="This is a test sentence."
    )
    print("✅ Success! Embedding length:", len(response.data[0].embedding))
except Exception as e:
    print("❌ Error:", e)



from crewai.utilities.paths import db_storage_path
import os

storage_path = db_storage_path()
print(f"CrewAI storage location: {storage_path}")

if os.path.exists(storage_path):
    for item in os.listdir(storage_path):
        print(item)