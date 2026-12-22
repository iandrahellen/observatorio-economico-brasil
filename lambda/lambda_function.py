
import json
import boto3
import urllib.request
from datetime import datetime, timezone


# 1. Configurações do projeto
BUCKET_NAME = "observatorio-economico-brasil-2026"

URL_BASE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs"

INDICADORES = {
    "ipca": 433,
    "selic": 432,
    "dolar": 1
}

# 2. Cliente para comunicação com o Amazon S3
s3 = boto3.client("s3")


def lambda_handler(event, context):

    # 3. Data e horário da execução
    agora = datetime.now(timezone.utc)

    data_ingestao = agora.strftime("%Y-%m-%d")
    data_arquivo = agora.strftime("%Y%m%d_%H%M%S")

    data_inicial = "01/01/2020"
    data_final = agora.strftime("%d/%m/%Y")

    resultados = []
    falhas = []

    # 4. Coleta de cada indicador econômico
    for indicador, codigo in INDICADORES.items():

        print(f"Iniciando ingestão: {indicador}")

        url = (
            f"{URL_BASE}.{codigo}/dados"
            f"?formato=json"
            f"&dataInicial={data_inicial}"
            f"&dataFinal={data_final}"
        )

        try:

            # Consulta à API do Banco Central
            with urllib.request.urlopen(url, timeout=30) as resposta:
                dados = json.loads(
                    resposta.read().decode("utf-8")
                )

            # Caminho do arquivo na camada Bronze
            chave_s3 = (
                f"bronze/banco_central/{indicador}/"
                f"ingestion_date={data_ingestao}/"
                f"{indicador}_{data_arquivo}.json"
            )

            # Grava os dados originais no Amazon S3
            s3.put_object(
                Bucket=BUCKET_NAME,
                Key=chave_s3,
                Body=json.dumps(
                    dados,
                    ensure_ascii=False
                ).encode("utf-8"),
                ContentType="application/json"
            )

            resultados.append({
                "indicador": indicador,
                "registros": len(dados),
                "arquivo": chave_s3,
                "status": "sucesso"
            })

            print(
                f"Ingestão concluída: {indicador} | "
                f"Registros: {len(dados)}"
            )

        except Exception as erro:

            mensagem_erro = str(erro)

            falhas.append(indicador)

            resultados.append({
                "indicador": indicador,
                "status": "erro",
                "mensagem": mensagem_erro
            })

            print(
                f"ERRO na ingestão de {indicador}: "
                f"{mensagem_erro}"
            )

    # 5. Verificação geral da execução
    print(
        "Resultado da ingestão: "
        + json.dumps(resultados, ensure_ascii=False)
    )

    if falhas:

        raise RuntimeError(
            "Falha na ingestão dos indicadores: "
            + ", ".join(falhas)
        )

    # 6. Retorno quando todos os indicadores são coletados
    return {
        "statusCode": 200,
        "body": json.dumps(
            resultados,
            ensure_ascii=False
        )
    }
