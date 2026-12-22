# 🇧🇷 Observatório Econômico do Brasil 2026

## 📊 Sobre o projeto

O **Observatório Econômico do Brasil** é um projeto de Engenharia de Dados desenvolvido para coletar, processar, transformar e disponibilizar indicadores econômicos brasileiros utilizando serviços da AWS.

O projeto utiliza dados públicos do Banco Central do Brasil (BCB), com o objetivo de construir um pipeline de dados automatizado, organizado em camadas e preparado para consultas analíticas.

## 🎯 Objetivos

- Automatizar a ingestão de indicadores econômicos.
- Construir um Data Lake utilizando Amazon S3.
- Aplicar transformações e tratamento de dados com AWS Glue e PySpark.
- Consolidar indicadores em uma camada analítica.
- Disponibilizar dados para consultas SQL com Amazon Athena.
- Implementar monitoramento da ingestão de dados.

## 📈 Indicadores utilizados

| Indicador | Fonte | Tratamento |
|---|---|---|
| IPCA | Banco Central — SGS 433 | Dados mensais |
| Selic | Banco Central — SGS 432 | Média mensal |
| Dólar comercial | Banco Central — SGS 1 | Média mensal |

Período analisado: 2020 a 2026, conforme disponibilidade das séries consultadas.

## 🏗️ Arquitetura do projeto

```mermaid
flowchart TD
    A["Banco Central do Brasil - API SGS"]
    B["AWS Lambda - Python"]
    C[("Amazon S3 - Bronze - JSON")]
    D["AWS Glue Job 1 - PySpark"]
    E[("Amazon S3 - Silver - Parquet")]
    F["AWS Glue Job 2 - PySpark"]
    G[("Amazon S3 - Gold - Parquet")]
    H["AWS Glue Data Catalog"]
    I[("Amazon Athena - Consultas SQL")]

    J["Amazon EventBridge Scheduler"]
    K["Amazon CloudWatch - Logs e monitoramento"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I

    J -.->|Agenda ingestão| B
    J -.->|Agenda Bronze para Silver| D
    B -.->|Logs e erros| K
```
## 📸 Evidências do projeto

### Camada Bronze — Dados brutos em JSON
![Camada Bronze](docs/images/s3_bronze.png)

### Camada Silver — Dados tratados em Parquet
![Camada Silver](docs/images/s3_silver.png)

### Camada Gold — Indicadores consolidados em Parquet
![Camada Gold](docs/images/s3_gold.png)

## ☁️ Tecnologias e serviços

- **Python:** ingestão e manipulação de dados.
- **AWS Lambda:** execução da rotina de ingestão.
- **Amazon S3:** armazenamento do Data Lake.
- **AWS Glue:** processamento e transformação com PySpark.
- **AWS Glue Data Catalog:** catálogo e metadados.
- **Amazon Athena:** consultas SQL sobre os dados.
- **Amazon EventBridge Scheduler:** agendamento das execuções.
- **Amazon CloudWatch:** logs e monitoramento de erros.

## 🥉 Organização do Data Lake

O armazenamento segue a arquitetura Medalhão:

| Camada | Descrição | Formato |
|---|---|---|
| Bronze | Dados originais recebidos da API do Banco Central | JSON |
| Silver | Dados tratados, padronizados e deduplicados | Parquet |
| Gold | Indicadores consolidados por ano e mês | Parquet |

## 🔄 Pipeline de dados

1. A AWS Lambda consulta as séries econômicas disponibilizadas pelo Banco Central.
2. Os dados originais são armazenados na camada Bronze do Amazon S3.
3. O AWS Glue realiza o tratamento, padronização e deduplicação dos registros, gerando a camada Silver.
4. Um segundo Job do AWS Glue consolida os indicadores por ano e mês, gerando a camada Gold.
5. O Amazon Athena permite consultar os dados consolidados utilizando SQL.

## ✅ Validação dos dados

Na validação da camada Gold, foram obtidos os seguintes resultados:

| Verificação | Resultado |
|---|---:|
| Total de registros | 83 |
| Meses únicos | 83 |
| Registros incompletos | 0 |

Os resultados demonstram que os dados consolidados não apresentam meses duplicados nem valores ausentes nos três indicadores.

## ⏱️ Automação e monitoramento

- Agendamento diário da ingestão com EventBridge Scheduler.
- Agendamento diário do processamento Bronze → Silver.
- Monitoramento de erros da função Lambda com Amazon CloudWatch.
- Execução do processamento Silver → Gold sob demanda.

## 📁 Estrutura do repositório

```text
observatorio-economico-brasil-2026/
│
├── README.md
├── .gitignore
│
├── docs/
│   ├── images/
│   └── arquitetura/
│
├── lambda/
│   └── lambda_function.py
│
├── glue/
│   ├── job_tratamento_economico_bronze_silver.py
│   └── job_consolidacao_economica_silver_gold.py
│
└── sql/
    └── consultas_athena.sql
```

## 🔐 Segurança

O projeto utiliza controle de acesso baseado em IAM, bloqueio de acesso público ao bucket S3 e permissões específicas para os serviços envolvidos.

Nenhuma chave de acesso ou credencial deve ser disponibilizada neste repositório.

## 👩‍💻 Desenvolvimento

Projeto desenvolvido como parte da construção de portfólio na área de Engenharia de Dados, com foco em processamento de dados em nuvem e serviços AWS.

**Autora:** [iandrahellen](https://github.com/iandrahellen)
