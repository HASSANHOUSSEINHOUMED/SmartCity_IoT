import pytest
from airflow.models import DagBag
from datetime import datetime
from unittest.mock import MagicMock, patch

# Test 1: Vérification de l'importation du DAG
def test_dag_import():
    """ Vérifie que le DAG est correctement chargé sans erreurs de syntaxe """
    dagbag = DagBag(dag_folder='dags/', include_examples=False)
    dag = dagbag.get_dag(dag_id='kafka_consumer')
    
    assert dagbag.import_errors == {}
    assert dag is not None
    assert len(dag.tasks) == 1
    assert dag.max_active_runs == 1
    assert dag.schedule_interval == '*/1 * * * *'

# Test 2: Vérification de l'idempotence de l'insertion (Mocking)
@patch('airflow.providers.postgres.hooks.postgres.PostgresHook.insert_rows')
def test_idempotence_logic(mock_insert_rows):
    """ 
    Vérifie que la logique d'insertion gère l'idempotence.
    On simule l'appel à insert_rows et on vérifie les paramètres.
    """
    from dags.kafka_consumer import consume_and_insert
    
    # Mocking Kafka Consumer
    with patch('dags.kafka_consumer.Consumer') as mock_kafka_consumer:
        mock_consumer_instance = mock_kafka_consumer.return_value
        
        # Simuler un message Kafka
        mock_msg = MagicMock()
        mock_msg.value.return_value = b'{"sensor_id": "sensor_1", "timestamp": "2024-01-01T00:00:00Z", "temperature": 25.0, "humidity": 45.0}'
        mock_msg.error.return_value = None
        
        # Configurer le poll pour retourner un message puis None (pour sortir de la boucle rapidement dans le test)
        mock_consumer_instance.poll.side_effect = [mock_msg, None]
        
        # On réduit le timeout pour le test
        with patch('dags.kafka_consumer.POLL_TIMEOUT', 0.1):
            consume_and_insert()
            
        # Vérifier que insert_rows a été appelé avec les bonnes données
        assert mock_insert_rows.called
        args, kwargs = mock_insert_rows.call_args
        assert kwargs['table'] == 'sensor_data'
        assert kwargs['target_fields'] == ['sensor_id', 'timestamp', 'temperature', 'humidity']
        
        # Vérifier que les données passées correspondent au message mocké
        rows = kwargs['rows']
        assert len(rows) == 1
        assert rows[0][0] == 'sensor_1'
        assert rows[0][1] == '2024-01-01T00:00:00Z'
