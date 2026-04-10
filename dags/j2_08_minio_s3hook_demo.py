# dags/j2_08_minio_s3hook_demo.py
# Module 08 — TP : S3Hook — upload et vérification sur MinIO
from airflow.decorators import dag, task
from datetime import datetime
import json


@dag(
    dag_id="j2_08_minio_s3hook_demo",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["formation", "j2", "providers"],
)
def j2_minio_s3hook_demo():

    @task()
    def generate_data(ds: str = None) -> str:
        """Génère des données JSON en mémoire.
        ds = logical date du DAG Run (YYYY-MM-DD), injectée automatiquement par Airflow.
        """
        data = {
            "source": "formation",
            "date": ds,
            "records": [
                {"id": 1, "product": "Laptop", "price": 999.99},
                {"id": 2, "product": "Mouse", "price": 29.99},
                {"id": 3, "product": "Keyboard", "price": 79.99},
            ],
        }
        print(f"Données générées pour la date : {ds}")
        return json.dumps(data, indent=2)

    @task()
    def upload_to_minio(json_content: str, ds: str = None) -> str:
        """Upload le JSON sur MinIO via S3Hook.
        Le chemin inclut la date pour partitionner les données.
        """
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        # Chemin partitionné par date : raw/demo/dt=YYYY-MM-DD/products.json
        s3_key = f"raw/demo/dt={ds}/products.json"
        hook = S3Hook(aws_conn_id="minio_local")
        hook.load_string(
            string_data=json_content,
            key=s3_key,
            bucket_name="data-lake",
            replace=True,
        )
        print(f"Fichier uploadé : s3://data-lake/{s3_key}")
        return s3_key

    @task()
    def verify_upload(s3_key: str) -> None:
        """Vérifie que le fichier existe sur MinIO et affiche son contenu."""
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        hook = S3Hook(aws_conn_id="minio_local")
        exists = hook.check_for_key(key=s3_key, bucket_name="data-lake")
        if exists:
            print(f"Vérification OK : {s3_key} existe dans data-lake")
            content = hook.read_key(key=s3_key, bucket_name="data-lake")
            data = json.loads(content)
            print(f"  -> {len(data['records'])} records trouvés")
            print(f"  -> date : {data['date']}")
            for r in data["records"]:
                print(f"     [{r['id']}] {r['product']} : {r['price']}€")
        else:
            raise ValueError(f"ERREUR : {s3_key} introuvable dans data-lake !")

    json_content = generate_data()
    key = upload_to_minio(json_content)
    verify_upload(key)


j2_minio_s3hook_demo()
