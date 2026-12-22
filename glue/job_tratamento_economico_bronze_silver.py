
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    lit,
    to_date,
    input_file_name,
    regexp_extract,
    row_number,
    count
)
from pyspark.sql.window import Window


# ============================================================
# 1. INICIALIZAÇÃO DO AWS GLUE E SPARK
# ============================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ============================================================
# 2. CONFIGURAÇÕES DO PROJETO
# ============================================================

BUCKET_NAME = "observatorio-economico-brasil-2026"

INDICADORES = ["ipca", "selic", "dolar"]

TOTAL_GERAL = 0
TOTAL_DUPLICADOS_REMOVIDOS = 0


# ============================================================
# 3. PROCESSAMENTO E VALIDAÇÃO DOS INDICADORES
# ============================================================

for indicador in INDICADORES:

    print("=" * 60)
    print(f"Iniciando processamento: {indicador}")
    print("=" * 60)

    caminho_bronze = (
        f"s3://{BUCKET_NAME}/bronze/banco_central/{indicador}/"
    )

    caminho_silver = (
        f"s3://{BUCKET_NAME}/silver/banco_central/{indicador}/"
    )

    # --------------------------------------------------------
    # 3.1. Leitura dos arquivos originais da camada Bronze
    # --------------------------------------------------------

    df = (
        spark.read
        .option("multiLine", "true")
        .json(caminho_bronze)
    )

    df = df.withColumn(
        "arquivo_origem",
        input_file_name()
    )

    df = df.withColumn(
        "data_ingestao",
        regexp_extract(
            col("arquivo_origem"),
            r"ingestion_date=(\d{4}-\d{2}-\d{2})",
            1
        )
    )

    total_original = df.count()

    print(f"Registros originais: {total_original}")

    if total_original == 0:
        raise ValueError(
            f"Nenhum registro encontrado para {indicador}."
        )

    # --------------------------------------------------------
    # 3.2. Conversão e padronização dos dados
    # --------------------------------------------------------

    df = (
        df
        .withColumn(
            "data",
            to_date(col("data"), "dd/MM/yyyy")
        )
        .withColumn(
            "valor",
            col("valor").cast("double")
        )
        .withColumn(
            "indicador",
            lit(indicador)
        )
    )

    # --------------------------------------------------------
    # 3.3. Verificação de campos obrigatórios
    # --------------------------------------------------------

    registros_invalidos = df.filter(
        col("data").isNull()
        | col("valor").isNull()
        | (col("data_ingestao") == "")
    )

    total_invalidos = registros_invalidos.count()

    print(f"Registros inválidos: {total_invalidos}")

    if total_invalidos > 0:

        registros_invalidos.show(10, truncate=False)

        raise ValueError(
            f"Falha de qualidade em {indicador}: "
            f"{total_invalidos} registros inválidos."
        )

    # --------------------------------------------------------
    # 3.4. Verificação de valores numéricos
    # --------------------------------------------------------

    valores_invalidos = df.filter(
        col("valor").isNull()
    ).count()

    if valores_invalidos > 0:
        raise ValueError(
            f"Existem valores não numéricos em {indicador}."
        )

    # --------------------------------------------------------
    # 3.5. Remoção controlada de duplicidades
    # --------------------------------------------------------

    janela = (
        Window
        .partitionBy("data", "indicador")
        .orderBy(
            col("data_ingestao").desc(),
            col("arquivo_origem").desc()
        )
    )

    df = df.withColumn(
        "numero_linha",
        row_number().over(janela)
    )

    df_tratado = (
        df
        .filter(col("numero_linha") == 1)
        .select("data", "indicador", "valor")
    )

    total_tratado = df_tratado.count()

    duplicados_removidos = (
        total_original - total_tratado
    )

    print(
        f"Duplicidades removidas: {duplicados_removidos}"
    )

    print(
        f"Registros após tratamento: {total_tratado}"
    )

    # --------------------------------------------------------
    # 3.6. Validação final de duplicidades
    # --------------------------------------------------------

    duplicidades_finais = (
        df_tratado
        .groupBy("data", "indicador")
        .agg(count("*").alias("quantidade"))
        .filter(col("quantidade") > 1)
        .count()
    )

    if duplicidades_finais > 0:
        raise ValueError(
            f"Foram encontradas duplicidades finais "
            f"em {indicador}."
        )

    print(
        f"Duplicidades finais: {duplicidades_finais}"
    )

    # --------------------------------------------------------
    # 3.7. Gravação dos dados validados na camada Silver
    # --------------------------------------------------------

    (
        df_tratado
        .orderBy("data")
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(caminho_silver)
    )

    print(
        f"Camada Silver atualizada: {caminho_silver}"
    )

    TOTAL_GERAL += total_tratado
    TOTAL_DUPLICADOS_REMOVIDOS += duplicados_removidos


# ============================================================
# 4. RESUMO GERAL DA EXECUÇÃO
# ============================================================

print("=" * 60)
print("RESUMO DA QUALIDADE DOS DADOS")
print("=" * 60)

print(f"Indicadores processados: {len(INDICADORES)}")

print(f"Total de registros Silver: {TOTAL_GERAL}")

print(
    "Total de duplicidades removidas: "
    f"{TOTAL_DUPLICADOS_REMOVIDOS}"
)

print("Registros inválidos: 0")
print("Duplicidades finais: 0")

print("Processamento Bronze para Silver concluído!")


# ============================================================
# 5. FINALIZAÇÃO DO JOB
# ============================================================

job.commit()
