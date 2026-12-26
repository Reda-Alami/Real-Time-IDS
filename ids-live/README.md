# Essai distribué IDS

Décompresser dans le dépôt de Reda. Le script extrait le code du Consumer au commit d57d169 dans runtime, avec les versions de démonstration de AlertManager et SecurityAggregations dont deux méthodes sont accessibles au package ids. Les sources existantes restent intactes. Prévoir Git, sbt, Python 3.9+, Java 11, HDFS et Kafka actifs, topics network-events et intrusion-alerts créés. Le broker local doit annoncer une adresse joignable par le Producer distant. Le chemin du pipeline par défaut est models/best_pipeline, avec repli sur la branche distante d’Othmane. Pour imposer un autre dossier local, définir IDS_MODEL_PATH vers un pipeline complet.

## Reda, depuis la racine du dépôt

    git fetch origin
    python3 ids-live/dashboard/test_live.py
    IDS_KAFKA_SERVERS=localhost:9092 IDS_TRIGGER_SECONDS=5 bash ids-live/run.sh demo01

Adapter le broker interne si nécessaire. Triggers acceptés 2, 5 et 10 secondes. Lancer ce programme à la place du Consumer habituel. Ne pas lancer deux instances sur les mêmes checkpoints. Le script utilise /ids/live/demo01 sur le HDFS par défaut. Les nouvelles requêtes Kafka commencent à latest. Garder le topic calme au démarrage et attendre IDS LIVE READY avant toute publication. Les requêtes événements, prédictions et rejets ont des offsets indépendants. Pour une reprise, conserver les checkpoints HDFS et le répertoire local runtime/ids-live/demo01. Pour une nouvelle expérience utiliser un nouvel identifiant.

Dans un second terminal à la racine du même dépôt

    python3 ids-live/dashboard/live.py demo01

Ouvrir http://127.0.0.1:8767 sur cette machine. L’interface attend le premier lot de prédictions. Le miroir local conserve les données de session sous runtime. Ne pas le publier. La vue générale calcule toutes les fenêtres y compris les dernières ouvertes. Les fenêtres finales sont écrites sous aggregations/security_10s_w30_v1. Sans progression du temps événementiel, le watermark ne progresse plus. Les derniers lots peuvent rester ouverts. Les alertes sont relues depuis HDFS, indépendamment du sink Kafka. Attendre le rattrapage des différentes requêtes. La livraison Kafka est au moins une fois, dédupliquer sur alert_id.

## Othmane

    IDS_KAFKA_SERVERS=172.20.10.3:9094 sbt "runMain ids.producer.NetworkEventProducer --send 10 2 demo01"

Adapter l’adresse si elle a changé. Noter le premier event_id, puis comparer les compteurs HDFS et les IDs. Mesurer les offsets du topic intrusion-alerts avant et après sur une période sans autre producteur. Comparer les clés Kafka avec les alert_id HDFS, y compris après reprise. Les anciens messages ne font pas partie du test. Pour observer les fenêtres fermées, utiliser une nouvelle session et 600 flux à 10/s pendant une minute. Ne pas réutiliser le même identifiant de replay. Aucun accès au dataset Test.

## Contrat proposé pour Reda

Écrire un objet JSON UTF-8 dans runtime/ids-live/demo01/metrics.json, via un fichier temporaire puis renommage atomique. Les champs inconnus s’affichent aussi. Exemple fictif

    {"schema_version":1,"run_id":"demo01","batch_id":2,"timestamp_utc":"2026-12-25T12:30:00Z","trigger_s":5,"input_rows_per_s":10,"processed_rows_per_s":16,"batch_duration_ms":3100,"p50_ms":920,"p95_ms":1600,"p99_ms":2200,"backlog":0}

Le dashboard filtre schema_version et run_id. Omettre les mesures indisponibles. Le backlog est fourni par Reda. Les percentiles locaux portent sur tout le replay et le débit publié est estimé à partir des heures de publication. Synchroniser les horloges des deux machines. Les mesures Spark affichées concernent la dernière progression non vide observée sur ids_predictions. Pour E1 à E5, conserver les exports complets de Reda indépendamment de cette vue. La démo relit les petits fichiers locaux à chaque changement et conserve la session en mémoire. Mesurer son coût avant les benchmarks. Le code récent de Reda devra être intégré séparément. Le paramètre REDA_REF permet de tester un autre commit compatible.
