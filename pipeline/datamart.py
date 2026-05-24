import argparse
import logging
import os
import sys
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel

def setup_logger(log_file):
    log_dir = os.path.dirname(log_file)
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir)
    logger = logging.getLogger('datamart')
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter('%(asctime)s [%(levelname)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
    fh = logging.FileHandler(log_file)
    fh.setFormatter(fmt)
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger

def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument('--silver-path', required=True)
    p.add_argument('--hive-db', required=True)
    p.add_argument('--pg-url', required=True)
    p.add_argument('--pg-user', required=True)
    p.add_argument('--pg-password', required=True)
    p.add_argument('--mysql-url', required=True)
    p.add_argument('--mysql-user', required=True)
    p.add_argument('--mysql-password', required=True)
    p.add_argument('--log-file', required=True)
    return p.parse_args()

def create_spark():
    return (
        SparkSession.builder
        .appName('datamart')
        .enableHiveSupport()
        .config('spark.sql.parquet.compression.codec', 'snappy')
        .getOrCreate()
    )

def write_postgres(df, table, url, user, password, logger):
    logger.info('Ecriture PostgreSQL : ' + table)
    props = {'user': user, 'password': password, 'driver': 'org.postgresql.Driver'}
    df.write.mode('overwrite').jdbc(url=url, table=table, properties=props)
    logger.info('PostgreSQL OK : ' + table)

def write_mysql(df, table, url, user, password, logger):
    logger.info('Ecriture MySQL : ' + table)
    props = {'user': user, 'password': password, 'driver': 'com.mysql.cj.jdbc.Driver'}
    df.write.mode('overwrite').jdbc(url=url, table=table, properties=props)
    logger.info('MySQL OK : ' + table)

def build_dm1(spark, df, logger):
    logger.info('--- Construction DM1 : frequentation par gare ---')
    w = Window.partitionBy('code_gare')
    dm1 = (
        df.groupBy('code_gare', 'nom_gare', 'ligne', 'service', 'annee', 'mois')
        .agg(
            F.sum('total_validations').alias('total_validations_mois'),
            F.max('pic_validations').alias('pic_mensuel'),
            F.avg('avg_ponctualite').alias('ponctualite_moyenne'),
            F.sum('nb_jours').alias('nb_jours_actifs'),
            F.avg('temperature_moyenne').alias('temp_moyenne'),
            F.sum('pluie_mensuelle').alias('pluie_totale')
        )
        .withColumn('tendance',
            F.when(
                F.col('total_validations_mois') > F.avg('total_validations_mois').over(w),
                'HAUSSE'
            ).otherwise('BAISSE')
        )
        .withColumn('loaded_at', F.current_timestamp())
    )
    logger.info('DM1 construit : ' + str(dm1.count()) + ' lignes')
    return dm1

def build_dm2(spark, df, logger):
    logger.info('--- Construction DM2 : performance reseau ---')
    df.createOrReplaceTempView('silver')
    dm2 = spark.sql('''
        SELECT service, ligne, annee, mois, type_jour,
            COUNT(DISTINCT code_gare)    AS nb_gares_actives,
            SUM(total_validations)       AS total_validations,
            AVG(avg_ponctualite)         AS taux_ponctualite_moy,
            MIN(avg_ponctualite)         AS taux_ponctualite_min,
            MAX(avg_ponctualite)         AS taux_ponctualite_max,
            AVG(temperature_moyenne)     AS temp_moyenne,
            SUM(pluie_mensuelle)         AS pluie_totale,
            current_timestamp()          AS loaded_at
        FROM silver
        GROUP BY service, ligne, annee, mois, type_jour
    ''')
    logger.info('DM2 construit : ' + str(dm2.count()) + ' lignes')
    return dm2

def build_dm3(spark, df, logger):
    logger.info('--- Construction DM3 : prediction retard meteo ---')
    df.createOrReplaceTempView('silver')
    dm3 = spark.sql('''
        SELECT ligne, service, annee, mois,
            AVG(avg_ponctualite)         AS ponctualite_moyenne,
            AVG(temperature_moyenne)     AS temperature_moyenne,
            SUM(pluie_mensuelle)         AS pluie_totale,
            CASE
                WHEN AVG(pluie_mensuelle) > 50
                     AND AVG(avg_ponctualite) < 90 THEN 'RISQUE_ELEVE'
                WHEN AVG(pluie_mensuelle) > 20
                     AND AVG(avg_ponctualite) < 93 THEN 'RISQUE_MOYEN'
                ELSE 'RISQUE_FAIBLE'
            END                          AS risque_retard,
            COUNT(*)                     AS nb_observations,
            current_timestamp()          AS loaded_at
        FROM silver
        GROUP BY ligne, service, annee, mois
        HAVING COUNT(*) >= 3
    ''')
    logger.info('DM3 construit : ' + str(dm3.count()) + ' lignes')
    return dm3

def main():
    args = parse_args()
    logger = setup_logger(args.log_file)
    logger.info('=' * 50)
    logger.info('DATAMART - Demarrage couche GOLD')
    logger.info('=' * 50)
    spark = create_spark()
    spark.sparkContext.setLogLevel('WARN')
    try:
        logger.info('Lecture depuis Parquet Silver...')
        df_silver = spark.read.parquet(args.silver_path + '/transport_enrichi')
        logger.info('Persist Silver MEMORY_AND_DISK...')
        df_silver.persist(StorageLevel.MEMORY_AND_DISK)
        nb = df_silver.count()
        logger.info('Silver charge : ' + str(nb) + ' lignes')

        dm1 = build_dm1(spark, df_silver, logger)
        dm2 = build_dm2(spark, df_silver, logger)
        dm3 = build_dm3(spark, df_silver, logger)

        write_postgres(dm1, 'dm_frequentation_gare', args.pg_url, args.pg_user, args.pg_password, logger)
        write_postgres(dm2, 'dm_performance_reseau', args.pg_url, args.pg_user, args.pg_password, logger)
        write_mysql(dm3, 'dm_prediction_retard', args.mysql_url, args.mysql_user, args.mysql_password, logger)

        df_silver.unpersist()
        logger.info('=' * 50)
        logger.info('DATAMART - Succes')
        logger.info('=' * 50)
        logger.info('Pause 120s pour Spark UI...')
        

    except Exception as e:
        logger.error('DATAMART - Erreur : ' + str(e))
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
