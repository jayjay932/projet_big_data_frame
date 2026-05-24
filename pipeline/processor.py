import argparse
import logging
import os
import sys
import time
from datetime import date
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType, FloatType
from pyspark import StorageLevel

def setup_logger(log_file):
    log_dir = os.path.dirname(log_file)
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir)
    logger = logging.getLogger('processor')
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
    p.add_argument('--raw-path', required=True)
    p.add_argument('--silver-path', required=True)
    p.add_argument('--hive-db', required=True)
    p.add_argument('--log-file', required=True)
    return p.parse_args()

def create_spark():
    return (
        SparkSession.builder
        .appName('processor')
        .enableHiveSupport()
        .config('spark.sql.parquet.compression.codec', 'snappy')
        .config('spark.sql.shuffle.partitions', '20')
        .getOrCreate()
    )

def validate_validations(df, logger):
    logger.info('--- Validation validations_gares ---')
    n0 = df.count()
    logger.info('Lignes initiales : ' + str(n0))
    df = df.filter(F.col('Code_Gare').isNotNull())
    logger.info('Regle 1 Code_Gare non null : ' + str(df.count()))
    df = df.filter(F.col('Somme_de_Montants').cast(FloatType()) >= 0)
    logger.info('Regle 2 Somme_de_Montants >= 0 : ' + str(df.count()))
    df = df.filter(F.col('Date').isNotNull())
    logger.info('Regle 3 Date non nulle : ' + str(df.count()))
    df = df.filter(F.col('Ligne').isNotNull())
    logger.info('Regle 4 Ligne non nulle : ' + str(df.count()))
    df = df.dropDuplicates(['Date', 'Code_Gare', 'Tranche_horaire'])
    logger.info('Regle 5 Deduplication : ' + str(df.count()))
    logger.info('Lignes rejetees : ' + str(n0 - df.count()))
    return df

def validate_ponctualite(df, logger):
    logger.info('--- Validation ponctualite_lignes ---')
    df = df.filter(F.col('ligne').isNotNull())
    df = df.filter(
        (F.col('taux_ponctualite').cast(FloatType()) >= 0) &
        (F.col('taux_ponctualite').cast(FloatType()) <= 100)
    )
    df = df.filter(F.col('date_col').isNotNull())
    logger.info('ponctualite apres validation : ' + str(df.count()))
    return df

def validate_meteo(df, logger):
    logger.info('--- Validation meteo_idf ---')
    df = df.filter(F.col('time').isNotNull())
    df = df.filter(
        (F.col('temperature_2m__C').cast(FloatType()) >= -30) &
        (F.col('temperature_2m__C').cast(FloatType()) <= 50)
    )
    logger.info('meteo apres validation : ' + str(df.count()))
    return df

def clean_validations(df):
    return (
        df
        .withColumnRenamed('Nom_Gare', 'nom_gare')
        .withColumnRenamed('Code_Gare', 'code_gare')
        .withColumnRenamed('Ligne', 'ligne')
        .withColumnRenamed('Date', 'date_val')
        .withColumnRenamed('Annee', 'annee')
        .withColumnRenamed('Type_jour', 'type_jour')
        .withColumnRenamed('Tranche_horaire', 'tranche_horaire')
        .withColumnRenamed('Somme_de_Montants', 'nb_validations')
        .withColumn('nb_validations', F.col('nb_validations').cast(FloatType()))
        .withColumn('date_val', F.to_date(F.col('date_val'), 'yyyy-MM-dd'))
        .withColumn('annee', F.col('annee').cast(IntegerType()))
        .withColumn('mois', F.month(F.col('date_val')))
    )

def clean_ponctualite(df, logger):
    logger.info('Colonnes ponctualite : ' + str(df.columns))
    df = (
        df
        .withColumnRenamed('date_col', 'date_ponc_raw')
        .withColumnRenamed('ligne', 'ligne_ponc')
        .withColumn('taux_ponctualite', F.col('taux_ponctualite').cast(FloatType()))
        .withColumn('annee_ponc', F.regexp_extract(F.col('date_ponc_raw'), r'(\d{4})', 1).cast(IntegerType()))
        .withColumn('mois_ponc', F.regexp_extract(F.col('date_ponc_raw'), r'-(\d{2})', 1).cast(IntegerType()))
    )
    logger.info('Nb lignes ponctualite : ' + str(df.count()))
    return df

def clean_meteo(df):
    return (
        df
        .withColumnRenamed('time', 'date_meteo_raw')
        .withColumnRenamed('temperature_2m__C', 'temperature')
        .withColumnRenamed('rain__mm', 'pluie')
        .withColumnRenamed('precipitation__mm', 'precipitation')
        .withColumn('date_meteo', F.to_date(F.col('date_meteo_raw').substr(1, 10), 'yyyy-MM-dd'))
        .withColumn('temperature', F.col('temperature').cast(FloatType()))
        .withColumn('pluie', F.col('pluie').cast(FloatType()))
        .withColumn('precipitation', F.col('precipitation').cast(FloatType()))
        .groupBy('date_meteo')
        .agg(
            F.avg('temperature').alias('temp_moy'),
            F.sum('pluie').alias('pluie_totale'),
            F.sum('precipitation').alias('precipitation_totale'),
            F.max('temperature').alias('temp_max'),
            F.min('temperature').alias('temp_min')
        )
    )

def join_datasets(df_val, df_ponc, df_meteo, logger):
    logger.info('--- Jointure J1 : validations + ponctualite ---')
    df_j1 = df_val.join(
        df_ponc,
        on=[
            df_val['ligne'] == df_ponc['ligne_ponc'],
            F.year(df_val['date_val']) == df_ponc['annee_ponc'],
            F.month(df_val['date_val']) == df_ponc['mois_ponc']
        ],
        how='left'
    ).drop('ligne_ponc').drop('mois_ponc').drop('annee_ponc')
    logger.info('J1 terminee : ' + str(df_j1.count()) + ' lignes')
    logger.info('--- Jointure J2 : J1 + meteo ---')
    df_j2 = df_j1.join(
        df_meteo,
        on=df_j1['date_val'] == df_meteo['date_meteo'],
        how='left'
    ).drop('date_meteo')
    logger.info('J2 terminee : ' + str(df_j2.count()) + ' lignes')
    return df_j2

def aggregate(df, logger):
    logger.info('--- Agregations ---')
    df_agg = (
        df.groupBy('code_gare', 'nom_gare', 'ligne', 'service', 'annee', 'mois', 'type_jour')
        .agg(
            F.sum('nb_validations').alias('total_validations'),
            F.max('nb_validations').alias('pic_validations'),
            F.avg('taux_ponctualite').alias('avg_ponctualite'),
            F.avg('temp_moy').alias('temperature_moyenne'),
            F.sum('pluie_totale').alias('pluie_mensuelle'),
            F.count('*').alias('nb_jours')
        )
    )
    logger.info('Agregations terminees : ' + str(df_agg.count()) + ' lignes')
    return df_agg

def apply_window_functions(df, logger):
    logger.info('--- Window functions ---')
    w1 = Window.partitionBy('ligne', 'annee', 'mois').orderBy(F.col('total_validations').desc())
    w2 = Window.partitionBy('ligne').orderBy('annee', 'mois').rowsBetween(-2, 0)
    w3 = Window.partitionBy('service', 'annee').orderBy('mois').rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w4 = Window.partitionBy('service', 'annee', 'mois')
    df = (
        df
        .withColumn('rang_gare_ligne', F.rank().over(w1))
        .withColumn('moy_mobile_ponctualite', F.avg('avg_ponctualite').over(w2))
        .withColumn('cumul_validations_mois', F.sum('total_validations').over(w3))
        .withColumn('pct_validations_service', F.round(F.col('total_validations') / F.sum('total_validations').over(w4) * 100, 2))
    )
    logger.info('Window functions appliquees')
    return df

def write_silver(spark, df, silver_path, hive_db, logger):
    logger.info('--- Ecriture Silver + Hive External Table ---')
    today = date.today()
    df = df.withColumn('year', F.lit(today.year)).withColumn('month', F.lit(today.month)).withColumn('day', F.lit(today.day))
    out = silver_path + '/transport_enrichi'
    df.repartition(4).write.mode('overwrite').partitionBy('year', 'month', 'day').parquet(out)
    logger.info('Parquet silver ecrit : ' + out)
    spark.sql('CREATE DATABASE IF NOT EXISTS ' + hive_db)
    spark.sql('DROP TABLE IF EXISTS ' + hive_db + '.transport_enrichi')
    spark.sql(
        'CREATE EXTERNAL TABLE ' + hive_db + '.transport_enrichi '
        '(code_gare STRING, nom_gare STRING, ligne STRING, service STRING, '
        'annee INT, mois INT, type_jour STRING, total_validations DOUBLE, '
        'pic_validations DOUBLE, avg_ponctualite DOUBLE, temperature_moyenne DOUBLE, '
        'pluie_mensuelle DOUBLE, nb_jours BIGINT, rang_gare_ligne INT, '
        'moy_mobile_ponctualite DOUBLE, cumul_validations_mois DOUBLE, '
        'pct_validations_service DOUBLE) '
        'PARTITIONED BY (year INT, month INT, day INT) '
        'STORED AS PARQUET '
        'LOCATION \'' + out + '\''
    )
    spark.sql('MSCK REPAIR TABLE ' + hive_db + '.transport_enrichi')
    logger.info('External Table Hive creee : ' + hive_db + '.transport_enrichi')

def main():
    args = parse_args()
    logger = setup_logger(args.log_file)
    logger.info('=' * 50)
    logger.info('PROCESSOR - Demarrage couche SILVER')
    logger.info('=' * 50)
    spark = create_spark()
    spark.sparkContext.setLogLevel('WARN')
    try:
        logger.info('Lecture depuis bronze...')
        df_val   = spark.read.parquet(args.raw_path + '/validations_gares')
        df_ponc  = spark.read.parquet(args.raw_path + '/ponctualite_lignes')
        df_meteo = spark.read.parquet(args.raw_path + '/meteo_idf')
        df_val   = validate_validations(df_val, logger)
        df_ponc  = validate_ponctualite(df_ponc, logger)
        df_meteo = validate_meteo(df_meteo, logger)
        df_val   = clean_validations(df_val)
        df_ponc  = clean_ponctualite(df_ponc, logger)
        df_meteo = clean_meteo(df_meteo)
        logger.info('Cache sur validations...')
        df_val.cache()
        _ = df_val.count()
        logger.info('Persist sur ponctualite...')
        df_ponc.persist(StorageLevel.MEMORY_AND_DISK)
        _ = df_ponc.count()
        df_joined = join_datasets(df_val, df_ponc, df_meteo, logger)
        df_agg    = aggregate(df_joined, logger)
        df_silver = apply_window_functions(df_agg, logger)
        write_silver(spark, df_silver, args.silver_path, args.hive_db, logger)
        df_val.unpersist()
        df_ponc.unpersist()
        logger.info('=' * 50)
        logger.info('PROCESSOR - Succes')
        logger.info('=' * 50)
        logger.info('Pause 120s pour Spark UI...')
       
    except Exception as e:
        logger.error('PROCESSOR - Erreur : ' + str(e))
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
