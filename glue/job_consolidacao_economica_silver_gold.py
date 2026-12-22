
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    year,
    month,
    avg,
    round as spark_round
)


# 1. Inicialização do AWS Glue e Spark

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# 2. Configurações do projeto

BUCKET_NAME = "observatorio-economico-brasil-2026"

CAMINHO_SILVER = (
    f"s3://{BUCKET_NAME}/silver/banco_central/"
)

CAMINHO_GOLD = (
    f"s3://{BUCKET_NAME}/gold/economia_mensal/"
)


# 3. Leitura da camada Silver

print("Iniciando leitura da camada Silver...")

df_ipca = spark.read.parquet(
    CAMINHO_SILVER + "ipca/"
)

df_selic = spark.read.parquet(
    CAMINHO_SILVER + "selic/"
)

df_dolar = spark.read.parquet(
    CAMINHO_SILVER + "dolar/"
)

print("Arquivos Silver carregados com sucesso!")


# 4. Consolidação mensal do IPCA

print("Consolidando IPCA...")

ipca_mensal = (
    df_ipca
    .withColumn("ano", year(col("data")))
    .withColumn("mes", month(col("data")))
    .groupBy("ano", "mes")
    .agg(
        spark_round(avg("valor"), 4).alias("ipca")
    )
)


# 5. Consolidação mensal da Selic

print("Consolidando Selic...")

selic_mensal = (
    df_selic
    .withColumn("ano", year(col("data")))
    .withColumn("mes", month(col("data")))
    .groupBy("ano", "mes")
    .agg(
        spark_round(
            avg("valor"), 4
        ).alias("selic_media")
    )
)


# 6. Consolidação mensal do dólar

print("Consolidando dólar...")

dolar_mensal = (
    df_dolar
    .withColumn("ano", year(col("data")))
    .withColumn("mes", month(col("data")))
    .groupBy("ano", "mes")
    .agg(
        spark_round(
            avg("valor"), 4
        ).alias("dolar_medio")
    )
)


# 7. Junção dos indicadores

print("Unindo os indicadores econômicos...")

df_gold = (
    ipca_mensal.alias("i")
    .join(
        selic_mensal.alias("s"),
        on=["ano", "mes"],
        how="left"
    )
    .join(
        dolar_mensal.alias("d"),
        on=["ano", "mes"],
        how="left"
    )
    .select(
        col("ano"),
        col("mes"),
        col("ipca"),
        col("selic_media"),
        col("dolar_medio")
    )
    .orderBy("ano", "mes")
)


# 8. Validação da camada Gold

print("Validando os dados consolidados...")

total_registros = df_gold.count()

if total_registros == 0:
    raise ValueError(
        "A consolidação Gold não gerou registros."
    )

registros_invalidos = df_gold.filter(
    col("ano").isNull()
    | col("mes").isNull()
    | col("ipca").isNull()
    | col("selic_media").isNull()
    | col("dolar_medio").isNull()
).count()

if registros_invalidos > 0:
    raise ValueError(
        f"Foram encontrados {registros_invalidos} "
        "registros incompletos na camada Gold."
    )

duplicidades = (
    df_gold
    .groupBy("ano", "mes")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicidades > 0:
    raise ValueError(
        "Foram encontradas duplicidades na camada Gold."
    )

print(f"Total de registros Gold: {total_registros}")
print(f"Registros inválidos: {registros_invalidos}")
print(f"Duplicidades: {duplicidades}")


# 9. Gravação na camada Gold

print("Gravando dados na camada Gold...")

(
    df_gold
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(CAMINHO_GOLD)
)

print(f"Dados gravados em: {CAMINHO_GOLD}")


# 10. Resumo da execução

print("=" * 60)
print("RESUMO DA CONSOLIDAÇÃO ECONÔMICA")
print("=" * 60)

print(f"Total de registros: {total_registros}")
print("Indicadores: IPCA, Selic e dólar")
print("Formato: Parquet")
print("Camada de destino: Gold")
print("Qualidade: Aprovada")
print("Consolidação Silver para Gold concluída!")


# 11. Finalização

job.commit()
