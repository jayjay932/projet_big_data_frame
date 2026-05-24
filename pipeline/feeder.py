import argparse
import logging
import os
import sys
import time
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def setup_logger(log_file):
    log_dir = os.path.dirname(log_file)
    if log_dir and not os.path.exists(log_dir):
        os.makedirs(log_dir)
    logger = logging.getLogger('feeder')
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
    p.add_argument('--input-validations', required=True)
    p.add_argument('--input-meteo',       required=True)
    p.add_argument('--pg-url',            required=True)
    p.add_argument('--pg-user',           required=True)
    p.add_argument('--pg-password',       required=True)
    p.add_argument('--output-path',       required=True)
    p.add_argument('--log-file',          required=True)
    return p.parse_args()

def create_spark():
    return SparkSession.builder.appName('feeder').config('spark.sql.parquet.compression.codec', 'snappy').getOrCreate()

def clean_col_name(c):
    result = ''
    for ch in c:
        code = ord(ch)
        if code < 128:
            if ch in ' ,;{}()\n\t=':
                result += '_'
            else:
                result += ch
    return result.strip('_')

def ingest_csv(spark, input_path, sep, logger):
    logger.info('Lecture CSV : ' + input_path)
    df = spark.read.option('header', 'true').option('inferSchema', 'true').option('sep', sep).option('encoding', 'latin1').csv(input_path)
    new_cols = []
    for c in df.columns:
        nc = clean_col_name(c)
        if not nc:
            nc = 'col_' + str(len(new_cols))
        new_cols.append(nc)
    for old, new in zip(df.columns, new_cols):
        df = df.withColumnRenamed(old, new)
    logger.info('Nb colonnes : ' + str(len(df.columns)))
    return df

def ingest_postgres(spark, pg_url, pg_user, pg_password, table, logger):
    logger.info('Lecture PostgreSQL table : ' + table)
    props = {'user': pg_user, 'password': pg_password, 'driver': 'org.postgresql.Driver'}
    df = spark.read.jdbc(url=pg_url, table=table, properties=props)
    logger.info('PostgreSQL nb lignes : ' + str(df.count()))
    return df

def add_partition_cols(df):
    today = date.today()
    return df.withColumn('year', F.lit(today.year)).withColumn('month', F.lit(today.month)).withColumn('day', F.lit(today.day))

def write_parquet(df, output_path, dataset_name, logger):
    out = output_path + '/' + dataset_name
    logger.info('Ecriture Parquet : ' + out)
    df.repartition(4).write.mode('overwrite').partitionBy('year', 'month', 'day').parquet(out)
    logger.info('Ecriture terminee : ' + out)

def main():
    args = parse_args()
    logger = setup_logger(args.log_file)
    logger.info('=' * 50)
    logger.info('FEEDER - Demarrage ingestion couche BRONZE')
    logger.info('=' * 50)
    spark = create_spark()
    spark.sparkContext.setLogLevel('WARN')
    try:
        # Source 1 - CSV validations_gares
        logger.info('--- Ingestion Source 1 : validations_gares (CSV) ---')
        df_val = ingest_csv(spark, args.input_validations, ';', logger)
        df_val = add_partition_cols(df_val)
        df_val.cache()
        nb_val = df_val.count()
        logger.info('validations_gares : ' + str(nb_val) + ' lignes')
        write_parquet(df_val, args.output_path, 'validations_gares', logger)

        # Source 2 - PostgreSQL ponctualite_lignes
        logger.info('--- Ingestion Source 2 : ponctualite_lignes (PostgreSQL) ---')
        df_ponc = ingest_postgres(spark, args.pg_url, args.pg_user, args.pg_password, 'ponctualite_lignes', logger)
        df_ponc = add_partition_cols(df_ponc)
        df_ponc.cache()
        nb_ponc = df_ponc.count()
        logger.info('ponctualite_lignes : ' + str(nb_ponc) + ' lignes')
        write_parquet(df_ponc, args.output_path, 'ponctualite_lignes', logger)

        # Source 3 - CSV meteo_idf
        logger.info('--- Ingestion Source 3 : meteo_idf (CSV) ---')
        df_meteo = ingest_csv(spark, args.input_meteo, ',', logger)
        df_meteo = add_partition_cols(df_meteo)
        df_meteo.cache()
        nb_meteo = df_meteo.count()
        logger.info('meteo_idf : ' + str(nb_meteo) + ' lignes')
        write_parquet(df_meteo, args.output_path, 'meteo_idf', logger)

        total = nb_val + nb_ponc + nb_meteo
        logger.info('=' * 50)
        logger.info('FEEDER - Succes | Total : ' + str(total) + ' lignes')
        logger.info('=' * 50)
        logger.info('Pause 120s pour Spark UI...')
        

    except Exception as e:
        logger.error('FEEDER - Erreur : ' + str(e))
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
