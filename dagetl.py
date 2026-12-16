import csv
import io
from datetime import datetime, timedelta
from contextlib import closing

from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


PAYS = ["FR", "DE", "GB", "ES", "IT", "BE"]


@dag(
    dag_id="dag_etl",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10)
    },
    tags=["ETL"]
)
def processus_etl():

    # Tache 1 : Extraction
    @task
    def extraction():

        http = HttpHook(
            method="GET",
            http_conn_id="http_source"
        )

        response = http.run(
            endpoint="data.csv",
            extra_options={"timeout": 30}
        )

        print(response.text)
        return response.text

    # Tache 2 : Transformation
    @task
    def transformation(contenu):

        lecteur = csv.DictReader(io.StringIO(contenu))
        resultats = {}

        for ligne in lecteur:

            pays = ligne["country"]

            if pays in PAYS:

                valeur = int(ligne["packet_size"])

                resultats[pays] = (
                    resultats.get(pays, 0) + valeur
                )

        print(resultats)
        return resultats

    # Tache 3 : Chargement
    @task
    def chargement(resultats):

        postgres = PostgresHook(
            postgres_conn_id="postgres_warehouse"
        )

        with closing(postgres.get_conn()) as connexion:
            with connexion:
                with connexion.cursor() as curseur:

                    # Dimension pays
                    curseur.execute("""
                        CREATE TABLE IF NOT EXISTS dim_pays (
                            id_pays SERIAL PRIMARY KEY,
                            code_pays VARCHAR(2) UNIQUE NOT NULL
                        );
                    """)

                    # Dimension mesure
                    curseur.execute("""
                        CREATE TABLE IF NOT EXISTS dim_mesure (
                            id_mesure SERIAL PRIMARY KEY,
                            nom_mesure VARCHAR(50) UNIQUE NOT NULL
                        );
                    """)

                    # Table des faits
                    curseur.execute("""
                        CREATE TABLE IF NOT EXISTS table_faits (
                            id_pays INTEGER NOT NULL
                                REFERENCES dim_pays(id_pays),
                            id_mesure INTEGER NOT NULL
                                REFERENCES dim_mesure(id_mesure),
                            valeur_totale BIGINT NOT NULL,
                            PRIMARY KEY (id_pays, id_mesure)
                        );
                    """)

                    # Alimenter la dimension pays
                    for pays in PAYS:
                        curseur.execute("""
                            INSERT INTO dim_pays (code_pays)
                            VALUES (%s)
                            ON CONFLICT (code_pays) DO NOTHING;
                        """, (pays,))

                    # Alimenter la dimension mesure
                    curseur.execute("""
                        INSERT INTO dim_mesure (nom_mesure)
                        VALUES ('packet_size')
                        ON CONFLICT (nom_mesure) DO NOTHING;
                    """)

                    # Remplacer les anciens resultats
                    curseur.execute("DELETE FROM table_faits;")

                    # Alimenter la table des faits
                    for pays, total in resultats.items():

                        curseur.execute("""
                            INSERT INTO table_faits (
                                id_pays,
                                id_mesure,
                                valeur_totale
                            )
                            SELECT
                                p.id_pays,
                                m.id_mesure,
                                %s
                            FROM dim_pays p
                            CROSS JOIN dim_mesure m
                            WHERE p.code_pays = %s
                            AND m.nom_mesure = 'packet_size';
                        """, (total, pays))

        print("Chargement termine avec succes.")

    # Ordre d'execution des trois taches
    donnees = extraction()
    resultats = transformation(donnees)
    chargement(resultats)


dag_etl = processus_etl()
