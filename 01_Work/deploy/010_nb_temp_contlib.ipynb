# Databricks notebook source
from IPython.core.magic import register_cell_magic
@register_cell_magic
def skip(line, cell):
    pass


# COMMAND ----------

dbutils.widgets.text('data_congelamento', '2026-01-30','1.Freezing Date')


# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG silver_fins_cert

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 8
# CREATE OR REPLACE TEMP VIEW TAXAS_OPERACAO_EXT1 AS
# SELECT *, ROW_NUMBER() OVER (
#                 PARTITION BY NROOPERACAO
#                 ORDER BY DATINICIO DESC
#             ) AS rn
# FROM qg_ab_floorplan.TAXAS_OPERACAO_EXT

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 3

# COMMAND ----------

# DBTITLE 1,Untitled
# MAGIC %sql
# MAGIC -- Está view é utilizada em Contlib e Parcelas, portanto foi retirado o TEMPORARY
# MAGIC -- CREATE OR REPLACE TEMPORARY VIEW MIGRADAS_ORION AS
# MAGIC CREATE OR REPLACE VIEW wk_fins_cert.fs_latam.MIGRADAS_ORION AS
# MAGIC SELECT *
# MAGIC FROM   qg_orion.ORN_CG_CONTR
# MAGIC WHERE  CD_CARTEIRA = 3;

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 8
# CREATE OR REPLACE TEMP VIEW TAXAS_OPERACAO_EXT AS
# SELECT
#   * EXCEPT (rn)
# FROM
#   TAXAS_OPERACAO_EXT1
# WHERE
#   rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- criado com QUALIFy para substituir sub-query com rn = 1
# MAGIC CREATE OR REPLACE TEMP VIEW TAXAS_OPERACAO_EXT AS 
# MAGIC SELECT *
# MAGIC FROM   qg_ab_floorplan.TAXAS_OPERACAO_EXT
# MAGIC QUALIFY ROW_NUMBER() OVER(PARTITION BY NROOPERACAO ORDER BY DATINICIO DESC) = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 4

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 8
# CREATE OR REPLACE TEMP VIEW PROPOSTA_CREDITO_RESUMO1 AS
# SELECT *, ROW_NUMBER() OVER (
#                 PARTITION BY NROPROPOSTACREDITO
#                 ORDER BY DATAPROPOSTACREDITO DESC
#             ) AS rn
# FROM qg_ab_analisecredito.PROPOSTA_CREDITO_RESUMO

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 5

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 13
# CREATE OR REPLACE TEMP VIEW PROPOSTA_CREDITO_RESUMO AS
# SELECT * EXCEPT(rn)
# FROM PROPOSTA_CREDITO_RESUMO1
# WHERE rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- criado com QUALIFy para substituir sub-query com rn = 1
# MAGIC CREATE OR REPLACE TEMP VIEW PROPOSTA_CREDITO_RESUMO AS
# MAGIC SELECT *
# MAGIC FROM   qg_ab_analisecredito.PROPOSTA_CREDITO_RESUMO
# MAGIC QUALIFY ROW_NUMBER() OVER(PARTITION BY NROPROPOSTACREDITO ORDER BY DATAPROPOSTACREDITO DESC) = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 6

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW DB1 AS
# MAGIC SELECT NM_CONTRAT, NM_LIBERAC,
# MAGIC        SUM(QT_SALDODE) AS QT_SALDODE,
# MAGIC        SUM(VL_SALDODE) AS VL_SALDODE
# MAGIC FROM   qg_view.CG_DOCUM
# MAGIC -- GROUP BY 1, 2; -- substituindo pelos nomes das colunas (melhores práticas, e igual ou melhor para o otimizador)
# MAGIC GROUP BY NM_CONTRAT, NM_LIBERAC;

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 7

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW DB2 AS
# MAGIC SELECT NROCONTRATO,
# MAGIC        MAX(NROOPERACAO) AS NROOPERACAO,
# MAGIC        MAX(NROPROPOSTA) AS NROPROPOSTA,
# MAGIC        MIN(DATVENCTO) AS DATVENCTO
# MAGIC FROM   qg_ab_floorplan.OPERACOES
# MAGIC -- GROUP BY 1 -- substituindo pelos nome da coluna (melhores práticas, e igual ou melhor para o otimizador)
# MAGIC GROUP BY NROCONTRATO;
# MAGIC -- ORDER BY 1; -- retirando o ORDER pois só é necessário para o SAS

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 8

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW DB_ACD AS
# MAGIC SELECT
# MAGIC   --TRIM(CAST(A.NUMERO_PROPOSTA AS STRING)) AS NUMERO_PROPOSTA, -- retirando TRIM pois campo na tabela é numérico
# MAGIC   CAST(A.NUMERO_PROPOSTA AS STRING) AS NUMERO_PROPOSTA,
# MAGIC   MAX(A.DATA_FIM) AS DATA_FIM
# MAGIC FROM qg_ab_repositorio.PROPOSTA_WORKFLOW AS A
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.vw_abrt_operacoes_total AS B -- RL substituído - alinhar com Dante 
# MAGIC   ON (
# MAGIC     -- REPLACE(CAST(A.NUMERO_PROPOSTA AS STRING), ' ', '') = B.NROPROPOSTA AND ANTIGO JIAS 
# MAGIC     -- REPLACE(TRIM(CAST(A.NUMERO_PROPOSTA AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC     --
# MAGIC     -- COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE    
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '')
# MAGIC               )	  
# MAGIC     AND B.NROIDENTUNICO = 1
# MAGIC )
# MAGIC LEFT JOIN qg_ab_migracao.OPE_PIPELINE AS C
# MAGIC   ON (
# MAGIC     -- A.NUMERO_PROPOSTA = C.NM_SOLCRED
# MAGIC     -- REPLACE(TRIM(CAST(C.NM_SOLCRED AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC     --
# MAGIC     --   COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '')
# MAGIC               )	      
# MAGIC   )
# MAGIC WHERE
# MAGIC   A.CODIGO_ATIVIDADE = 94 AND
# MAGIC   B.CODPRODUTO IN ('CDC ACD RR', 'CDC ACD NR') AND
# MAGIC   A.STATUS = 'CONFIRMADA' AND
# MAGIC   A.SISTEMA = 'BA' AND
# MAGIC   C.NM_SOLCRED IS NULL
# MAGIC -- GROUP BY 1; -- substituindo pelos nome da coluna (melhores práticas, e igual ou melhor para o otimizador)
# MAGIC GROUP BY A.NUMERO_PROPOSTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 9

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW DB_NACD AS
# MAGIC SELECT
# MAGIC     --TRIM(CAST(A.NUMERO_PROPOSTA AS STRING)) AS NUMERO_PROPOSTA, -- retirando TRIM pois campo na tabela é numérico
# MAGIC     CAST(A.NUMERO_PROPOSTA AS STRING) AS NUMERO_PROPOSTA,
# MAGIC     MAX(A.DATA_FIM) AS DATA_FIM
# MAGIC FROM qg_ab_repositorio.PROPOSTA_WORKFLOW AS A
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.vw_abrt_operacoes_total AS B -- RL substituído - alinhar com Dante
# MAGIC     --
# MAGIC     -- ON TRIM(CAST(A.NUMERO_PROPOSTA AS STRING)) = B.NROPROPOSTA AND B.NROIDENTUNICO = 1
# MAGIC     -- ON REPLACE(TRIM(CAST(A.NUMERO_PROPOSTA AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC     ON 
# MAGIC     -- COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE    
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '')
# MAGIC               )	    
# MAGIC     AND B.NROIDENTUNICO = 1
# MAGIC
# MAGIC LEFT JOIN qg_ab_migracao.OPE_PIPELINE AS C
# MAGIC    -- ON A.NUMERO_PROPOSTA = C.NM_SOLCRED
# MAGIC    -- ON REPLACE(TRIM(CAST(C.NM_SOLCRED AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC    ON
# MAGIC     --    COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '')
# MAGIC               )	    
# MAGIC WHERE
# MAGIC     A.CODIGO_ATIVIDADE = 58
# MAGIC     AND A.STATUS = 'CONFIRMADA'
# MAGIC     AND A.SISTEMA = 'BA'
# MAGIC     AND B.CODPRODUTO NOT IN ('CDC ACD RR', 'CDC ACD NR')
# MAGIC     AND C.NM_SOLCRED IS NULL
# MAGIC GROUP BY A.NUMERO_PROPOSTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 10

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW DB_PIPE AS
# MAGIC SELECT
# MAGIC     -- TRIM(CAST(A.NUMERO_PROPOSTA AS STRING)) AS NUMERO_PROPOSTA, -- retirando TRIM pois campo na tabela é numérico
# MAGIC     CAST(A.NUMERO_PROPOSTA AS STRING) AS NUMERO_PROPOSTA,
# MAGIC     MAX(A.DATA_FIM) AS DATA_FIM
# MAGIC FROM
# MAGIC     qg_ab_repositorio.PROPOSTA_WORKFLOW AS A
# MAGIC LEFT JOIN
# MAGIC     wk_fins_cert.fs_latam.vw_abrt_operacoes_total AS B -- RL substituído - alinhar com Dante
# MAGIC     ON 
# MAGIC     --    COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(B.NROPROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE    
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(B.NROPROPOSTA), '[._]', '')
# MAGIC               )	     
# MAGIC     -- ON CAST(A.NUMERO_PROPOSTA AS STRING) = B.NROPROPOSTA AND B.NROIDENTUNICO = 1
# MAGIC     -- ON REPLACE(TRIM(CAST(A.NUMERO_PROPOSTA AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC     AND B.NROIDENTUNICO = 1
# MAGIC
# MAGIC LEFT JOIN
# MAGIC     qg_ab_migracao.OPE_PIPELINE AS C
# MAGIC     -- ON A.NUMERO_PROPOSTA = C.NM_SOLCRED
# MAGIC     -- ON REPLACE(TRIM(CAST(C.NM_SOLCRED AS VARCHAR(8))), '.', '') = B.NROPROPOSTA ANTIGO RL
# MAGIC     ON
# MAGIC     --    COALESCE(TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(A.NUMERO_PROPOSTA), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- = COALESCE (TRY_CAST(
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '') AS BIGINT),
# MAGIC     --    REPLACE(REPLACE(TRIM(C.NM_SOLCRED), '.', ''), '_', '')
# MAGIC     -- )
# MAGIC     -- substituindo abaixo o REPLACE por REGEXP_REPLACE
# MAGIC     COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '') AS BIGINT),
# MAGIC                       REGEXP_REPLACE(TRIM(A.NUMERO_PROPOSTA), '[._]', '')
# MAGIC             )
# MAGIC     = COALESCE(TRY_CAST(REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '') AS BIGINT),
# MAGIC                         REGEXP_REPLACE(TRIM(C.NM_SOLCRED), '[._]', '')
# MAGIC               )	  
# MAGIC WHERE
# MAGIC     A.CODIGO_ATIVIDADE = 12 
# MAGIC     AND A.STATUS = 'CONFIRMADA' 
# MAGIC     AND A.SISTEMA = 'BA'
# MAGIC     AND C.NM_SOLCRED IS NOT NULL
# MAGIC -- GROUP BY 1; -- substituindo pelos nome da coluna (melhores práticas e igual ou melhor para o otimizador)
# MAGIC GROUP BY 
# MAGIC     A.NUMERO_PROPOSTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 11

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW PROPOSTA_WORKFLOW AS
# MAGIC SELECT * FROM DB_ACD 
# MAGIC UNION ALL
# MAGIC SELECT * FROM DB_NACD 
# MAGIC UNION ALL 
# MAGIC SELECT * FROM DB_PIPE

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 12

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 30
# CREATE OR REPLACE TEMP VIEW GARANTIAS1 AS
# SELECT *,
#         ROW_NUMBER() OVER (
#             PARTITION BY OPERACAO
#             ORDER BY VALOR_ORIG DESC
#         ) AS rn
# FROM qg_ab_repositorio.GARANTIAS

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 13

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 30
# CREATE OR REPLACE TEMP VIEW GARANTIAS AS
# SELECT * EXCEPT (rn)
# FROM GARANTIAS1
# WHERE rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- criado com QUALIFy para substituir sub-query com rn = 1
# MAGIC CREATE OR REPLACE TEMP VIEW GARANTIAS AS
# MAGIC SELECT *
# MAGIC FROM   qg_ab_repositorio.GARANTIAS
# MAGIC QUALIFY ROW_NUMBER() OVER(PARTITION BY OPERACAO ORDER BY VALOR_ORIG DESC) = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 14

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 37
# CREATE OR REPLACE TEMP VIEW PESSOAS_TEMP AS
# SELECT *, 
#         ROW_NUMBER() OVER (
#             PARTITION BY CPF_CNPJ
#             ORDER BY DATA_BASE DESC
#         ) AS rn
# FROM qg_ab_repositorio.PESSOAS

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 15

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 37
# CREATE OR REPLACE TEMP VIEW PESSOAS1 AS
# SELECT *
# FROM PESSOAS_TEMP
# WHERE CPF_CNPJ <> '';

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 16

# COMMAND ----------

# %sql
# -- substituido pelo comando QUALIFY bloco 37
# CREATE OR REPLACE TEMP VIEW PESSOAS AS
# SELECT
#     * EXCEPT(rn)
# FROM
#     PESSOAS1
# WHERE
#     rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- criado com QUALIFy para substituir sub-query com rn = 1
# MAGIC CREATE OR REPLACE TEMP VIEW PESSOAS AS
# MAGIC SELECT *
# MAGIC FROM   qg_ab_repositorio.PESSOAS
# MAGIC WHERE  CPF_CNPJ <> ''
# MAGIC QUALIFY ROW_NUMBER() OVER (PARTITION BY CPF_CNPJ ORDER BY DATA_BASE DESC) = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 17

# COMMAND ----------

# %sql
# -- substituindo 'NOT IN (SELECT...' por 'LEFT JOIN... IS NULL' bloco 40
# CREATE OR REPLACE TEMP VIEW OPERACOES_DESC AS
# SELECT 
#   *
# FROM
#   qg_ab_migracao.RP_DESCASADOS
# WHERE
#   OPERACAO NOT IN (
#     SELECT
#       OPERACAO
#     FROM
#       qg_ab_repositorio.PARCELAS_PAGAS
#     WHERE
#       date_format(DATA_BASE, 'ddMMMyyyy') = '02JUL2018'
#   );

# COMMAND ----------

# %sql
# -- Essa view nao eh utilizada, portanto foi desabilitada
# CREATE OR REPLACE TEMP VIEW OPERACOES_DESC AS
# SELECT *
# FROM   qg_ab_migracao.RP_DESCASADOS d
# LEFT JOIN (SELECT *
#            FROM   qg_ab_repositorio.PARCELAS_PAGAS 
#            --
#            -- substituindo DATE_FORMAT por TO_DATE
#            --    DATE_FORMAT = Retorna STRING
#            --    TO_DATE = Retorna DATE: mais performático,️ mantém semântica correta           
#            -- WHERE  date_format(DATA_BASE, 'ddMMMyyyy') = '02JUL2018') AS p
#            WHERE TO_DATE(DATA_BASE) = '2018-07-02') AS p
#            --
# ON d.operacao = p.operacao
# WHERE p.operacao IS NULL;

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 18

# COMMAND ----------

# %sql
# -- substituindo ORDER BY direto na query com max(data) e mudar forma de selecionar max bloco 45
# CREATE OR REPLACE TEMP VIEW OPERACOES_SDO_BRUTO1 AS
#         SELECT
#             *
#         FROM
#             qg_ab_repositorio.OPERACOES_COMPLEMENTO
#         WHERE
#             DATA_BASE = (
#                 SELECT
#                     MAX(DATA_BASE)
#                 FROM
#                     qg_ab_repositorio.OPERACOES_COMPLEMENTO
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 19 - CONTLIB

# COMMAND ----------

# %sql
# -- substituindo ORDER BY direto na query com max(data) e mudar forma de selecionar max bloco 45
# CREATE OR REPLACE TEMP VIEW OPERACOES_SDO_BRUTO AS
# SELECT * FROM OPERACOES_SDO_BRUTO1 ORDER BY OPERACAO;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- substituindo ORDER BY direto na query com max(data) e mudar forma de selecionar max (sem subquery correlacionada; e melhor uso de cache e paralelismo)
# MAGIC CREATE OR REPLACE TEMP VIEW OPERACOES_SDO_BRUTO AS
# MAGIC SELECT *
# MAGIC FROM   (SELECT *, MAX(DATA_BASE) OVER () AS MAX_DATA
# MAGIC         FROM   silver_fins_cert.qg_ab_repositorio.OPERACOES_COMPLEMENTO)
# MAGIC WHERE  DATA_BASE = MAX_DATA;
# MAGIC -- ORDER BY OPERACAO; -- retirando o ORDER pois só é necessário para o SAS 

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 1

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_1
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_1 AS 
# MAGIC SELECT
# MAGIC     '01' AS OpBlocoOrigem,
# MAGIC     'RECEBIVEIS' AS OpDsBase,
# MAGIC     'RECEBIVEIS' AS OpDsCarteira,
# MAGIC     'XLS' AS OpCdSisOrig,
# MAGIC     ''    AS OpDsLegado,
# MAGIC     NULL  AS OpNr,
# MAGIC     NULL  AS OpNrSub,
# MAGIC     A.OpNrCtr AS OpNrCtr,
# MAGIC     ''    AS OpNrLib,
# MAGIC     A.OpNrCtr AS OpNrContLib,
# MAGIC     ''    AS OpNrContLib_AB,
# MAGIC     TO_DATE(A.OpDtEmiCtr) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.OpDtEmiCtr) AS OpDtCtr,
# MAGIC     TO_DATE(COALESCE(B.OpDtUltVenc, A.OpDtUltVenc)) AS OpDtMaisVen,
# MAGIC     TO_DATE(COALESCE(B.OpDtUltVenc, A.OpDtUltVenc)) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(COALESCE(B.OpDtUltVenc, A.OpDtUltVenc)) AS OpDtUltVenc,
# MAGIC     CASE WHEN B.OpVlSdoLiq > 0 THEN 'ABE' 
# MAGIC     ELSE 'LIQ' 
# MAGIC     END AS OpDsSituaca,
# MAGIC     CASE WHEN B.OpVlSdoLiq > 0 THEN TO_DATE(${data_congelamento})  
# MAGIC          ELSE TO_DATE(COALESCE(B.OpDtUltVenc, A.OpDtUltVenc)) 
# MAGIC     END AS OpDtSituaca,
# MAGIC     A.OpVlLib,
# MAGIC     A.OpVlPri,
# MAGIC     SUM(COALESCE(B.OpVlSdoLiq, 0)) AS OpVlSdoLiq,    
# MAGIC     SUM(COALESCE(B.OpVlSdoLiq, 0)) AS OpVlSdoOnBook,
# MAGIC     0    AS OpVlSdoOffBook,
# MAGIC     0    AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN D.DT_PREJUIZ IS NOT NULL THEN TRUE 
# MAGIC     ELSE FALSE 
# MAGIC     END AS OpInPreju,
# MAGIC     TO_DATE(D.DT_PREJUIZ) AS OpDtPreju,
# MAGIC     SUM(COALESCE(D.VL_PREJUIZ, 0)) AS OpVlEnvPreju,
# MAGIC     CASE 
# MAGIC         WHEN D.DT_PREJUIZ IS NOT NULL THEN COALESCE(B.OpVlSdoLiq, 0)
# MAGIC         ELSE 0 
# MAGIC     END AS OpVlPrejuAtu,
# MAGIC     NULL  AS OpTxJrsEfeOrig,
# MAGIC     NULL  AS OpTxJrsEfe,
# MAGIC     NULL  AS OpTxDelCre,
# MAGIC     NULL  AS OpTxJrsAno,
# MAGIC     D.CD_CLASCON AS OpCdClasCon,
# MAGIC     1     AS OpCdIndex,
# MAGIC     FALSE AS OpInBndu,
# MAGIC     FALSE AS OpInFidc,
# MAGIC     COALESCE(B.OpCdSeg, A.OpCdSeg) AS OpCdSeg,
# MAGIC     NULL AS OpCdLin,
# MAGIC     'Recebíveis' AS OpDsLin,
# MAGIC     NULL  AS OpCdSegLin,
# MAGIC     'Carteira Recebíveis' AS OpDsSegLinMotivo,
# MAGIC     NULL  AS OpCdPro,
# MAGIC     'Recebíveis' AS OpNmPro,
# MAGIC     ''    AS OpNmPro_AB,
# MAGIC     ''    AS OpCdModPro,
# MAGIC     FALSE AS OpInBndes,
# MAGIC     A.OpDsRecebiveis AS OpDsRecebiveis,
# MAGIC     FALSE AS OpInSubst,
# MAGIC     FALSE AS OpInOrig,
# MAGIC     ''    AS OpNrContPri,
# MAGIC     ''    AS OpCdRatTx,
# MAGIC     ''    AS OpCdCategoria,
# MAGIC     ''    AS OpDsCategoria,
# MAGIC     ''    AS OpDsPecaBem,
# MAGIC     NULL  AS OpTxJrsPerman,
# MAGIC     FALSE AS OpInCobPerman,
# MAGIC     ''    AS OpCdCondOpe,
# MAGIC     ''    AS OpDsPlano,
# MAGIC     NULL  AS OpTxJrsCar,
# MAGIC     ''    AS OpDsIndexCar,
# MAGIC     ''    AS OpDsIndiceCar,
# MAGIC     NULL  AS OpPcIndiceCar,
# MAGIC     NULL  AS OpQtPrzCarDias,
# MAGIC     NULL  AS OpDtVencCar,
# MAGIC     NULL  AS BfDtFatur,
# MAGIC     ''    AS BfNrDuplicata,
# MAGIC     ''    AS BfNrNf,
# MAGIC     ''    AS BfNrChassis,
# MAGIC     ''    AS BfNrSerie,
# MAGIC     'Recebíveis' AS BfDsPri,
# MAGIC     'Recebíveis' AS BfTpPri,
# MAGIC     COALESCE(B.OpCdSeg, A.OpCdSeg) AS BfCdSeg,
# MAGIC     A.RvNmMarca AS BfNmMarca,
# MAGIC     NULL  AS BfCdAtvUti,
# MAGIC     ''    AS BfDsAtvUti,
# MAGIC     ''    AS BfCdCnaeUti,
# MAGIC     TO_DATE(COALESCE(B.BfDtEntrega, A.BfDtEntrega)) AS BfDtEntrega,
# MAGIC     NULL AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     A.PpNrCpfCnpj AS PpNrCpfCnpj,
# MAGIC     A.PpNrCpfCnpjBase AS PpNrCpfCnpjBase,
# MAGIC     A.PpCdTpPes AS PpCdTpPes,
# MAGIC     A.PpNm AS PpNm,
# MAGIC     NULL AS PpCdAtv,
# MAGIC     ''   AS PpDsAtv,
# MAGIC     ''   AS PpCdCnae,
# MAGIC     ''   AS PsTpFluxo, -- G.PsTpFluxo
# MAGIC     ''   AS PsNmCulPriRec, -- G.PsNmCulPriRec
# MAGIC     NULL AS ScDt,
# MAGIC     'Recebíveis' AS ScNmModCnh,
# MAGIC     NULL AS ScQtPtCnh,
# MAGIC     'B'  AS ScCdRatCnh,
# MAGIC     'B'  AS ScCdRatIni,
# MAGIC     ''   AS RvNrCnpj,
# MAGIC     ''   AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     ''   AS RvNrCtrLim,
# MAGIC     ''   AS RvCdEmpFat,
# MAGIC     0    AS OpVlSdoBruto
# MAGIC FROM bronze_cert.fs_latam_statics.dtm_contlib_recebiveis_legado_20250319 AS A
# MAGIC     LEFT JOIN wk_fins_cert.fs_latam.DTM_RECEBIVEIS_SALDO AS B ON (A.OpNrCtr = B.OpNrCtr)
# MAGIC     LEFT JOIN bronze_cert.fs_latam_statics.risk_pdd_prej_offbook_202501 AS D ON (A.OpNrCtr = D.NM_CONTRAT)
# MAGIC     GROUP BY ALL
# MAGIC union all
# MAGIC SELECT DISTINCT 
# MAGIC     '01'  AS OpBlocoOrigem,  
# MAGIC     'RECEBIVEIS' AS OpDsBase, --OpDsBase - STAGE
# MAGIC     'RECEBIVEIS' AS OpDsCarteira,
# MAGIC     'XLS' AS OpCdSisOrig,
# MAGIC     ''    AS OpDsLegado,
# MAGIC     NULL  AS OpNr, --OpNr - STAGE
# MAGIC     NULL  AS OpNrSub, --OpNrSub - 0
# MAGIC     A.Attribution AS OpNrCtr, --OpNrCtr - STAGE
# MAGIC     ''    AS OpNrLib, --OpNrLib - STAGE
# MAGIC     A.Attribution AS OpNrContLib, --OpNrContLib - STAGE
# MAGIC     A.Attribution AS OpNrContLib_AB, --OpNrContLib_AB - STAGE
# MAGIC     CAST(E.DataLiberacao AS DATE) AS OpDtCtr, --OpDtCtr - STAGE
# MAGIC     CAST(E.DataLiberacao AS DATE) AS OpDtEmiCtr, --OpDtEmiCtr - STAGE
# MAGIC     NULL AS OpDtMaisVen,
# MAGIC     CAST(COALESCE(A.ActualDueDate, A.DueDate) AS DATE) AS OpDtUltVen, --OpDtUltVenc - STAGE
# MAGIC     CAST(COALESCE(A.ActualDueDate, A.DueDate) AS DATE) AS OpDtUltVencOrig, --OpDtUltVencOrig - STAGE
# MAGIC     CASE WHEN A.DebitBalance > 0 THEN 'ABE' ELSE 'LIQ' END AS OpDsSituaca, --OpDsSituaca - STAGE
# MAGIC     CASE WHEN A.DebitBalance > 0 THEN date_sub(current_date(), 1) ELSE CAST(COALESCE(A.ActualDueDate, A.DueDate) AS DATE) END AS OpDtSituaca, --OpDtSituaca - STAGE
# MAGIC     A.InvoiceValue AS OpVlLib, --OpVlLib - STAGE
# MAGIC     A.InvoiceValue AS OpVlPri, --OpVlPri - STAGE
# MAGIC     CASE WHEN A.DebitBalance > 0 THEN ROUND(A.DebitBalance,2) ELSE 0 END AS OpVlSdoLiq, --OpVlSdoLiq - STAGE
# MAGIC     CASE WHEN A.DebitBalance > 0 THEN ROUND(A.DebitBalance,2) ELSE 0 END AS OpVlSdoOnBook, --OpVlSdoLiq - STAGE
# MAGIC     0    AS OpVlSdoOffBook,
# MAGIC     0    AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN I.CodeCondition = '0009' AND H.ClosedOn IS NULL THEN TRUE ELSE FALSE END AS OpInPreju, --OpInPreju - STAGE
# MAGIC     CASE WHEN I.CodeCondition = '0009' AND H.ClosedOn IS NULL THEN I.EffectiveDate ELSE NULL END AS OpDtPreju, --OpDtPreju - STAGE
# MAGIC     CASE WHEN I.CodeCondition = '0009' AND H.ClosedOn IS NULL THEN COALESCE(I.Value,0) ELSE 0 END AS OpVlEnvPreju, --OpVlEnvPreju - STAGE
# MAGIC     CASE WHEN I.CodeCondition = '0009' AND H.ClosedOn IS NULL THEN COALESCE(A.DebitBalance,0) ELSE 0 END AS OpVlPrejuAtu, --OpVlPrejuAtu
# MAGIC     NULL  AS OpTxJrsEfe, --OpTxJrsEfe - STAGE
# MAGIC     NULL  AS OpTxJrsEfeOrig, --OpTxJrsEfeOrig - STAGE
# MAGIC     NULL  AS OpTxDelCre, --OpTxDelCre - STAGE
# MAGIC     NULL  AS OpTxJrsAno, --OpTxJrsAno - STAGE
# MAGIC     D.CD_CLASCON AS OpCdClasCon, --OpCdClasCon - STAGE
# MAGIC     1     AS OpCdIndex, --OpCdIndex - STAGE
# MAGIC     FALSE AS OpInBndu, --OpInBndu - STAGE
# MAGIC     FALSE AS OpInFidc, --OpInFidc - STAGE
# MAGIC     CASE WHEN G.ByproductCode = 'CONCESSIONÁRIO' THEN 'WS' ELSE A.BussinesDivisionCode END AS OpCdSeg, --OpCdSeg - DTM_PROPOSTAS
# MAGIC     NULL  AS OpCdLin,
# MAGIC     'Recebíveis' AS OpDsLin,
# MAGIC     ''    AS OpCdSegLin,
# MAGIC     'Carteira Recebíveis' AS OpDsSegLinMotivo,
# MAGIC     NULL  AS OpCdPro,
# MAGIC     'Recebíveis' AS OpNmPro,
# MAGIC     ''    AS OpNmPro_AB,
# MAGIC     ''    AS OpCdModPro,
# MAGIC     FALSE AS OpInBndes,
# MAGIC     CASE 
# MAGIC         WHEN G.ByproductCode = 'CONCESSIONÁRIO' THEN 'DEALER'
# MAGIC         WHEN A.ModalityDescription IN ('INTEREST','CDC - CDC.','CDC - ENTRADA','CON - CONSÓRCIO','PARTS - FORD','ROMANEIO - FPT','SUPPLIER','ECM - ENCONTRO DE CONTAS','RESALE','RETAIL','RECUP.  GARANTIA','RECUP. GARANTIA','PLANO DE MANUTENÇÃO','CDC - DEMODINÂMICA','ECM - ENCONTRO DE CONTAS','A PRAZO','DOWN PAYMENTS','LEA - LEASING','TAXA FLAT','PAGAMENTO ANTECIPADO - PEÇAS','ENCARGOS POR ATRASO','PLANOS DE MANUTENÇÃO','SUCATA','REVENDA - FORD','CONSÓRCIO ALAVANCADO','REVENDA – VW','ENTRADA') THEN 'OTHERS'
# MAGIC         WHEN A.ModalityDescription IN ('DED - DEMO DINÂMICA','CASH SALES - PARTS','PARTS','WHOLESALE','DOTAÇÃO INICIAL') THEN 'DEALER'
# MAGIC         WHEN A.ModalityDescription IN ('BNB - CARTÃO FNE BNB','FCO - FCO.','FIN - FINAME','FINAME PSI','FINAME TJLP','FIS - FINAME SIMPLIF.','FNE - FNE.','FNO - FNO.','PRA - PRONAF','PRN - PRONAMP','BND - CARTÃO BNDES','FINAME RURAL','FCO - FCO','CREDFROTA','BBA - BB AGRO') THEN 'FINAME'
# MAGIC         WHEN A.ModalityDescription IN ('ORP - ORGÃO PÚBLICO','EXERCITO') THEN 'PUB. TENDER'
# MAGIC         WHEN A.ModalityDescription IN ('MAA - MAIS ALIMENTOS','TRS - TRATOR SOLIDÁRIO','PRO - PROGER','TRS - TRATOR SOLIDÁRIO') THEN 'SOC. PROGR'
# MAGIC         WHEN A.ModalityDescription IN ('WHS - CARTEIRA','RESALE - VENDA DE AÇO','CASH SALES','WASTE') THEN 'A VISTA'
# MAGIC     ELSE NULL
# MAGIC     END   AS OpDsRecebiveis, --OpDsRecebiveis - STAGE
# MAGIC     FALSE AS OpInSubst,
# MAGIC     FALSE AS OpInOrig,
# MAGIC     ''    AS OpNrContPri,
# MAGIC     ''    AS OpCdRatTx,
# MAGIC     ''    AS OpCdCategoria,
# MAGIC     ''    AS OpDsCategoria,
# MAGIC     ''    AS OpDsPecaBem,
# MAGIC     NULL  AS OpTxJrsPerman,
# MAGIC     FALSE AS OpInCobPerman,
# MAGIC     ''    AS OpCdCondOpe,
# MAGIC     ''    AS OpDsPlano,
# MAGIC     NULL  AS OpTxJrsCar,
# MAGIC     ''    AS OpDsIndexCar,
# MAGIC     ''    AS OpDsIndiceCar,
# MAGIC     NULL  AS OpPcIndiceCar,
# MAGIC     NULL  AS OpQtPrzCarDias,
# MAGIC     NULL  AS OpDtVencCar,
# MAGIC     NULL  AS BfDtFatur,
# MAGIC     ''    AS BfNrDuplicata,
# MAGIC     ''    AS BfNrNf,
# MAGIC     ''    AS BfNrChassis,
# MAGIC     ''    AS BfNrSerie,
# MAGIC     'Recebíveis' AS BfDsPri,
# MAGIC     'Recebíveis' AS BfTpPri,
# MAGIC     ''   AS BfCdSeg,
# MAGIC     --COALESCE(B.OpCdSeg, A.OpCdSeg) AS BfCdSeg, FBC NAO LOCALIZADO
# MAGIC     ''   AS BfNmMarca,
# MAGIC     --A.RvNmMarca AS BfNmMarca, FBC NAO LOCALIZADO
# MAGIC     NULL AS BfCdAtvUti,
# MAGIC     ''   AS BfDsAtvUti,
# MAGIC     ''   AS BfCdCnaeUti,
# MAGIC     NULL AS  BfDtEntrega,
# MAGIC     --DATE_FORMAT(COALESCE(B.BfDtEntrega, A.BfDtEntrega), 'yyyy-MM-dd') AS BfDtEntrega, FBC NAO LOCALIZADO
# MAGIC     NULL AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     B.CpfCnpj AS PpNrCpfCnpj,
# MAGIC     NULL AS PpNrCpfCnpjBase,
# MAGIC     B.PersonType AS PpCdTpPes,
# MAGIC     NULL AS PpNm,
# MAGIC     NULL AS PpCdAtv,
# MAGIC     ''   AS PpDsAtv,
# MAGIC     ''   AS PpCdCnae,
# MAGIC     ''   AS PsTpFluxo,
# MAGIC     ''   AS PsNmCulPriRec,
# MAGIC     NULL AS ScDt,
# MAGIC     'Recebíveis' AS ScNmModCnh,
# MAGIC     NULL AS ScQtPtCnh,
# MAGIC     'B'  AS ScCdRatCnh,
# MAGIC     'B'  AS ScCdRatIni,
# MAGIC     ''   AS RvNrCnpj,
# MAGIC     ''   AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     ''   AS RvNrCtrLim,
# MAGIC     ''   AS RvCdEmpFat,
# MAGIC     0    AS OpVlSdoBruto
# MAGIC
# MAGIC FROM silver_fins_cert.qg_itfs_applications.invoice AS A
# MAGIC LEFT JOIN silver_fins_cert.qg_itfs_applications.customer AS B ON (A.CustomerId = B.Id)
# MAGIC LEFT JOIN silver_fins_cert.qg_itfs_applications.purchase AS E ON (A.OverdueId = E.OverdueId)
# MAGIC LEFT JOIN silver_fins_cert.qg_itfs_applications.productbyproduct AS G ON (A.ProductByProductId = G.Id)
# MAGIC LEFT JOIN silver_fins_cert.qg_itfs_applications.changetoloss AS H ON (H.Attribution = A.Attribution)
# MAGIC LEFT JOIN silver_fins_cert.qg_itfs_applications.accountingposting AS I ON (I.Attribution = A.Attribution AND I.CodeCondition = '0009')
# MAGIC LEFT JOIN bronze_cert.fs_latam_statics.risk_pdd_prej_offbook_202501 AS D ON (D.NM_CONTRAT = A.Attribution)
# MAGIC WHERE A.PortfolioId = 1

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 2

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_2
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_2 AS
# MAGIC SELECT
# MAGIC     '02' AS OpBlocoOrigem,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (401, 402, 403, 404, 405, 409) THEN 'IVECO'
# MAGIC         WHEN A.CD_CLASCON = 550 THEN 'FIDC'
# MAGIC         ELSE 'RETAIL ON'
# MAGIC     END AS OpDsBase,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (68, 94, 200, 201, 401) THEN 'LEASING'
# MAGIC         ELSE 'RETAIL'
# MAGIC     END AS OpDsCarteira,
# MAGIC     CASE 
# MAGIC         WHEN G.OpCdSisOrig IS NOT NULL AND G.OpCdSisOrig != '' THEN G.OpCdSisOrig
# MAGIC         ELSE 'VW'
# MAGIC     END AS OpCdSisOrig,
# MAGIC     '' AS OpDsLegado,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNr,
# MAGIC     -- A.NM_SOLCRED AS OpNrSub,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNrSub, -- incluido o COALESCE
# MAGIC     A.NM_CONTRAT AS OpNrCtr,
# MAGIC     A.NM_LIBERAC AS OpNrLib,
# MAGIC     CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC) AS OpNrContLib,
# MAGIC     '' AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- date_format(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     -- date_format(COALESCE(A.DT_MAISVEN, C.DT_MAISVEN), 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- date_format(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- date_format(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC     TO_DATE(COALESCE(A.DT_MAISVEN, C.DT_MAISVEN)) AS OpDtMaisVen,
# MAGIC     TO_DATE(A.DT_ULTVENC) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DT_ULTVENC) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     CASE 
# MAGIC         WHEN regexp_replace(CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC), '\\s+', '') = L.OpNrContLib THEN 'MIG'
# MAGIC         WHEN A.TP_SITUACA != 'L' AND A.CD_CLASCON = 600 THEN 'ABE'
# MAGIC         ELSE 'LIQ'
# MAGIC     END AS OpDsSituaca,
# MAGIC     CASE 
# MAGIC         WHEN (CASE 
# MAGIC             WHEN regexp_replace(CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC), '\\s+', '') = L.OpNrContLib THEN 'MIG'
# MAGIC             WHEN A.TP_SITUACA != 'L' AND A.CD_CLASCON = 600 THEN 'ABE'
# MAGIC             ELSE 'LIQ'
# MAGIC         END) = 'MIG' THEN current_date()
# MAGIC         --
# MAGIC         -- substituindo DATE_FORMAT por TO_DATE
# MAGIC         -- ELSE date_format(A.DT_SITUACA, 'yyyy-MM-dd')
# MAGIC         ELSE TO_DATE(A.DT_SITUACA)
# MAGIC         --
# MAGIC     END AS OpDtSituaca,
# MAGIC     ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC     ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC     ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoLiq,
# MAGIC     ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     0 AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN A.CD_CLASCON IN (501, 515) THEN TRUE ELSE FALSE END  AS OpInPreju,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DT_PREJUIZ, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC     TO_DATE(A.DT_PREJUIZ) AS OpDtPreju,
# MAGIC     --
# MAGIC     ROUND(A.VL_PREJUIZ, 2) AS OpVlEnvPreju,
# MAGIC     ROUND(A.VL_PREJATU, 2) AS OpVlPrejuAtu,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfeOrig,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfe,
# MAGIC     E.TX_DELCRED / 100 AS OpTxDelCre,
# MAGIC     E.TX_JUROANO / 100 AS OpTxJrsAno,
# MAGIC     A.CD_CLASCON AS OpCdClasCon,
# MAGIC     A.CD_INDEXAD AS OpCdIndex,
# MAGIC     CASE WHEN (A.CD_CLASCON = 600) THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     CASE WHEN (A.CD_CLASCON = 550) THEN TRUE ELSE FALSE END AS OpInFidc,
# MAGIC     CASE 
# MAGIC         WHEN (CASE 
# MAGIC             WHEN A.CD_PRODUTO IN (401, 402, 403, 404, 405, 409) THEN 'IVECO'
# MAGIC             WHEN A.CD_CLASCON = 550 THEN 'FIDC'
# MAGIC             ELSE 'RETAIL ON'
# MAGIC         END) = 'IVECO' THEN 'CV'
# MAGIC         ELSE G.OpCdSeg
# MAGIC     END AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     A.CD_PRODUTO AS OpCdPro,
# MAGIC     H.DS_PRODUTO AS OpNmPro,
# MAGIC     '' AS OpNmPro_AB,
# MAGIC     '' AS OpCdModPro,
# MAGIC     CASE WHEN (H.LG_FINAMES = 'S' AND A.CD_PRODUTO != 88) THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN (G.OpInSubst = 1 ) THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN (G.OpNr > 0 ) THEN TRUE ELSE FALSE END  AS OpInOrig,
# MAGIC     A.NM_CONTPRI AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     E.CD_ATIREAL AS BfCdAtvUti,
# MAGIC     I.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC     I.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     A.CD_CODICLI AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     lpad(CAST(CAST(regexp_replace(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE 
# MAGIC         WHEN D.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTR(lpad(CAST(CAST(regexp_replace(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE lpad(CAST(CAST(regexp_replace(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     D.TP_TPESSOA AS PpCdTpPes,
# MAGIC     D.NO_NOMEPES AS PpNm,
# MAGIC     D.CD_ATIVIDA AS PpCdAtv,
# MAGIC     J.DS_ATIVIDA AS PpDsAtv,
# MAGIC     J.NM_NUMIBGE AS PpCdCnae,
# MAGIC     --G.PsTpFluxo AS PsTpFluxo, JIAS NÃO ENCONTRADO 
# MAGIC     '' AS PsTpFluxo,
# MAGIC     --G.PsNmCulPriRec AS PsNmCulPriRec, JIAS NÃO ENCONTRADO
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpj IS NOT NULL AND G.RvNrCnpj != '' THEN G.RvNrCnpj
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE != '' THEN lpad(CAST(CAST(regexp_replace(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpjBase IS NOT NULL AND G.RvNrCnpjBase != '' THEN G.RvNrCnpjBase
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE != '' THEN CONCAT('000000', SUBSTR(lpad(CAST(CAST(regexp_replace(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     0 AS OpVlSdoBruto
# MAGIC FROM 
# MAGIC -- buscar a menor liberação do contrato JIAS 28 DEC 2025
# MAGIC --qg_view.CG_CONTR AS A
# MAGIC     (SELECT 
# MAGIC         FIRST(NM_SOLCRED) OVER (PARTITION BY NM_CONTRAT ORDER BY  NM_LIBERAC) AS FIRST_NM_SOLCRED, * 
# MAGIC     FROM qg_view.CG_CONTR AS A) AS A 
# MAGIC
# MAGIC     --LEFT JOIN qg_view.CG_BOLET AS B ON (A.NM_CONTRAT = B.NM_CONTRAT AND A.NM_LIBERAC = B.NM_LIBERAC) -- RL Não utilizado em nenhum campo e estava gerando duplicatas de dados
# MAGIC     LEFT JOIN qg_view.CG_BORDE AS C ON (A.NM_CONTRAT = C.NM_CONTRAT AND A.NM_LIBERAC = C.NM_LIBERAC)
# MAGIC     LEFT JOIN qg_view.CG_CLIEN AS D ON (A.CD_CODICLI = D.CD_CODICLI)
# MAGIC     LEFT JOIN qg_view.CG_SLCRE AS E ON (A.NM_SOLCRED = E.NM_SOLCRED)
# MAGIC     --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC     LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F ON (CAST(A.NM_SOLCRED AS BIGINT) = CAST(F.OpNrSub AS BIGINT)) -- incluido CAST
# MAGIC     LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G ON (CAST(F.OpNr  AS BIGINT) = CAST(G.OpNr AS BIGINT))
# MAGIC     LEFT JOIN qg_view.TG_PRODU AS H ON (A.CD_PRODUTO = H.CD_PRODUTO)
# MAGIC     LEFT JOIN qg_view.TG_ATIVI AS I ON (E.CD_ATIREAL = I.CD_ATIVIDA AND I.NM_LIGCONT IS NOT NULL)
# MAGIC     LEFT JOIN qg_view.TG_ATIVI AS J ON (D.CD_ATIVIDA = J.CD_ATIVIDA AND J.NM_LIGCONT IS NOT NULL)
# MAGIC     LEFT JOIN qg_view.TG_UNIVE AS K ON (A.CD_CONCESS = K.CD_CODIGUV)
# MAGIC     LEFT JOIN qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS AS L ON (A.NM_CONTRAT = L.OpNrCtr AND A.NM_LIBERAC = L.OpNrLib)
# MAGIC WHERE A.NM_CONTRAT != ''
# MAGIC     AND A.CD_CODICLI > 0
# MAGIC     AND A.CD_CODICLI != 1384

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 3

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_3
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_3 AS
# MAGIC SELECT DISTINCT
# MAGIC     '03' AS OpBlocoOrigem,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (401, 402, 403, 404, 405, 409) THEN 'IVECO'
# MAGIC         WHEN A.CD_CLASCON = 550 THEN 'FIDC'
# MAGIC         ELSE 'RETAIL ON'
# MAGIC     END AS OpDsBase,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (68, 94, 200, 201, 401) THEN 'LEASING'
# MAGIC         ELSE 'RETAIL'
# MAGIC     END AS OpDsCarteira,
# MAGIC     CASE 
# MAGIC         WHEN G.OpCdSisOrig IS NOT NULL AND G.OpCdSisOrig <> '' THEN G.OpCdSisOrig
# MAGIC         ELSE 'VW'
# MAGIC     END AS OpCdSisOrig,
# MAGIC     '' AS OpDsLegado,
# MAGIC     COALESCE(F.OpNr, A.NM_SOLCRED) AS OpNr,
# MAGIC     A.NM_SOLCRED AS OpNrSub,
# MAGIC     M.OpNrCtr AS OpNrCtr,
# MAGIC     A.NM_LIBERAC AS OpNrLib,
# MAGIC     REGEXP_REPLACE(M.OpNrContLib, '\\s+', '') AS OpNrContLib,
# MAGIC     M.OpNrCtrMig AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- DATE_FORMAT(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     -- DATE_FORMAT(COALESCE(A.DT_MAISVEN, C.DT_MAISVEN), 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- DATE_FORMAT(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- DATE_FORMAT(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC     TO_DATE(COALESCE(A.DT_MAISVEN, C.DT_MAISVEN)) AS OpDtMaisVen,
# MAGIC     TO_DATE(A.DT_ULTVENC) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DT_ULTVENC) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     M.OpDsSitMig AS OpDsSituaca,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- DATE_FORMAT(A.DT_SITUACA, 'yyyy-MM-dd') AS OpDtSituaca,
# MAGIC     TO_DATE(A.DT_SITUACA) AS OpDtSituaca,
# MAGIC     --
# MAGIC     ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC     ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC     ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoLiq,
# MAGIC     ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     0 AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN A.CD_CLASCON IN (501, 515) THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     -- DATE_FORMAT(A.DT_PREJUIZ, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC     TO_DATE(A.DT_PREJUIZ) AS OpDtPreju,
# MAGIC     ROUND(A.VL_PREJUIZ, 2) AS OpVlEnvPreju,
# MAGIC     ROUND(A.VL_PREJATU, 2) AS OpVlPrejuAtu,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfeOrig,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfe,
# MAGIC     E.TX_DELCRED / 100 AS OpTxDelCre,
# MAGIC     E.TX_JUROANO / 100 AS OpTxJrsAno,
# MAGIC     A.CD_CLASCON AS OpCdClasCon,
# MAGIC     A.CD_INDEXAD AS OpCdIndex,
# MAGIC     CASE WHEN A.CD_CLASCON = 600 THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     CASE WHEN A.CD_CLASCON = 550 THEN TRUE ELSE FALSE END AS OpInFidc,
# MAGIC     CASE WHEN OpDsBase = 'IVECO' THEN 'CV' ELSE G.OpCdSeg END AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     A.CD_PRODUTO AS OpCdPro,
# MAGIC     H.DS_PRODUTO AS OpNmPro,
# MAGIC     L.CODPRODUTO AS OpNmPro_AB,
# MAGIC     L.MODALIDADE_3040 AS OpCdModPro,
# MAGIC     CASE WHEN M.OpDsLegado = 'RP' THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN G.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN G.OpNr > 0 THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     A.NM_CONTPRI AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     E.CD_ATIREAL AS BfCdAtvUti,
# MAGIC     I.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC     I.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     A.CD_CODICLI AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE 
# MAGIC         WHEN D.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE LPAD(CAST(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     D.TP_TPESSOA AS PpCdTpPes,
# MAGIC     D.NO_NOMEPES AS PpNm,
# MAGIC     D.CD_ATIVIDA AS PpCdAtv,
# MAGIC     J.DS_ATIVIDA AS PpDsAtv,
# MAGIC     J.NM_NUMIBGE AS PpCdCnae,
# MAGIC     -- G.PsTpFluxo AS PsTpFluxo, JIAS CAMPO NÃO ENCONTRATO  
# MAGIC     '' AS PsTpFluxo,
# MAGIC     --G.PsNmCulPriRec AS PsNmCulPriRec, JIAS CAMPO NÃO ENCONTRATO
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpj IS NOT NULL AND G.RvNrCnpj <> '' THEN G.RvNrCnpj
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE <> '' THEN LPAD(CAST(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC         ELSE NULL
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpjBase IS NOT NULL AND G.RvNrCnpjBase <> '' THEN G.RvNrCnpjBase
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE <> '' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE NULL
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     0 AS OpVlSdoBruto
# MAGIC FROM qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS AS M
# MAGIC LEFT JOIN qg_view.CG_CONTR AS A ON (A.NM_CONTRAT = M.OpNrCtr AND A.NM_LIBERAC = M.OpNrLib)
# MAGIC LEFT JOIN qg_view.CG_BOLET AS B ON (A.NM_CONTRAT = B.NM_CONTRAT AND A.NM_LIBERAC = B.NM_LIBERAC)
# MAGIC LEFT JOIN qg_view.CG_BORDE AS C ON (A.NM_CONTRAT = C.NM_CONTRAT AND A.NM_LIBERAC = C.NM_LIBERAC)
# MAGIC LEFT JOIN qg_view.CG_CLIEN AS D ON (A.CD_CODICLI = D.CD_CODICLI)
# MAGIC LEFT JOIN qg_view.CG_SLCRE AS E ON (A.NM_SOLCRED = E.NM_SOLCRED)
# MAGIC
# MAGIC --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G ON (F.OpNr = G.OpNr)
# MAGIC
# MAGIC LEFT JOIN qg_view.TG_PRODU AS H ON (A.CD_PRODUTO = H.CD_PRODUTO)
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS I ON (E.CD_ATIREAL = I.CD_ATIVIDA AND I.NM_LIGCONT IS NOT NULL)
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS J ON (D.CD_ATIVIDA = J.CD_ATIVIDA AND J.NM_LIGCONT IS NOT NULL)
# MAGIC LEFT JOIN qg_view.TG_UNIVE AS K ON (A.CD_CONCESS = K.CD_CODIGUV)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.vw_abrt_operacoes_total -- RL substituído - alinhar com Dante
# MAGIC  AS L ON (A.NM_CONTRAT = SUBSTRING(L.OPERACAO, 1, 10) AND A.NM_LIBERAC = CONCAT(SUBSTRING('000', 1, 13 - LENGTH(L.OPERACAO)), SUBSTRING(L.OPERACAO, 11, LENGTH(L.OPERACAO) - 10)))
# MAGIC WHERE A.CD_CODICLI > 0
# MAGIC       AND A.CD_CODICLI <> 1384
# MAGIC --    AND L.NROIDENTUNICO <> 2
# MAGIC       AND M.OpDsSitMig = 'LIQ'

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 4

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_4
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_4 AS
# MAGIC SELECT DISTINCT
# MAGIC     '04' AS OpBlocoOrigem,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (401, 402, 403, 404, 405, 409) THEN 'IVECO'
# MAGIC         WHEN A.CD_CLASCON = 550 THEN 'FIDC'
# MAGIC         ELSE 'RETAIL ON'
# MAGIC     END AS OpDsBase,
# MAGIC     CASE 
# MAGIC         WHEN A.CD_PRODUTO IN (68, 94, 200, 201, 401) THEN 'LEASING'
# MAGIC         ELSE 'RETAIL'
# MAGIC     END AS OpDsCarteira,
# MAGIC     CASE 
# MAGIC         WHEN G.OpCdSisOrig IS NOT NULL AND G.OpCdSisOrig <> '' THEN G.OpCdSisOrig
# MAGIC         ELSE 'VW'
# MAGIC     END AS OpCdSisOrig,
# MAGIC     L.SISTEMA AS OpDsLegado,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNr,
# MAGIC     -- A.NM_SOLCRED AS OpNrSub,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNrSub, -- incluido o COALESCE
# MAGIC     M.OpNrCtr AS OpNrCtr,
# MAGIC     A.NM_LIBERAC AS OpNrLib,
# MAGIC     REGEXP_REPLACE(M.OpNrContLib, '\\s+', '') AS OpNrContLib,
# MAGIC     M.OpNrCtrMig AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- DATE_FORMAT(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     -- DATE_FORMAT(L.DATA_VENCIDA, 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- DATE_FORMAT(L.DATAVENCTO, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- DATE_FORMAT(L.DATAVENCTO, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC     TO_DATE(L.DATA_VENCIDA) AS OpDtMaisVen,
# MAGIC     TO_DATE(L.DATAVENCTO) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(L.DATAVENCTO) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     CASE 
# MAGIC         WHEN REGEXP_REPLACE(L.STATUS_CONTRATO, '\\s+', '') IN ('LIQUIDADO', 'BAIXADO') THEN 'LIQ'
# MAGIC         WHEN REGEXP_REPLACE(L.STATUS_CONTRATO, '\\s+', '') IN ('ESTORNADO', 'CANCELADO') THEN 'EST'
# MAGIC         ELSE 'ABE'
# MAGIC     END AS OpDsSituaca,
# MAGIC     CASE 
# MAGIC         WHEN (CASE 
# MAGIC                 WHEN REGEXP_REPLACE(L.STATUS_CONTRATO, '\\s+', '') IN ('LIQUIDADO', 'BAIXADO') THEN 'LIQ'
# MAGIC                 WHEN REGEXP_REPLACE(L.STATUS_CONTRATO, '\\s+', '') IN ('ESTORNADO', 'CANCELADO') THEN 'EST'
# MAGIC                 ELSE 'ABE'
# MAGIC               END) = 'ABE' THEN NULL
# MAGIC         --
# MAGIC         -- substituindo DATE_FORMAT por TO_DATE
# MAGIC         -- ELSE DATE_FORMAT(L.DATA_STATUS, 'yyyy-MM-dd')
# MAGIC         ELSE TO_DATE(L.DATA_STATUS)
# MAGIC         --
# MAGIC     END AS OpDtSituaca,
# MAGIC     ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC     ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC     ROUND(L.SALDO_CONTABIL, 2) AS OpVlSdoLiq,
# MAGIC     ROUND(L.SALDO_CONTABIL, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     0 AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN L.RISCO_OPERACAO = 1 THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- DATE_FORMAT(L.DATAPREJUIZO, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC     TO_DATE(L.DATAPREJUIZO) AS OpDtPreju,
# MAGIC     --
# MAGIC     CASE 
# MAGIC         WHEN L.DATAPREJUIZO IS NOT NULL AND L.DATAPREJUIZO < '2018-07-01' THEN ROUND(A.VL_PREJUIZ, 2)
# MAGIC         ELSE ROUND(L.SALDO_PREJUIZO, 2)
# MAGIC     END AS OpVlEnvPreju,
# MAGIC     ROUND(L.SALDO_ATUALIZADO_PREJ, 2) AS OpVlPrejuAtu,
# MAGIC     CASE 
# MAGIC         WHEN L.SISTEMA = 'RP' THEN L.TAXA_NOMINAL / 100
# MAGIC         ELSE L.TIR / 100
# MAGIC     END AS OpTxJrsEfeOrig,
# MAGIC     CASE 
# MAGIC         WHEN L.SISTEMA = 'RP' THEN L.TAXA_NOMINAL / 100
# MAGIC         ELSE L.TIR / 100
# MAGIC     END AS OpTxJrsEfe,
# MAGIC     E.TX_DELCRED / 100 AS OpTxDelCre,
# MAGIC     E.TX_JUROANO / 100 AS OpTxJrsAno,
# MAGIC     CASE WHEN L.RISCO_OPERACAO = 1 THEN 501 ELSE NULL END AS OpCdClasCon,
# MAGIC     A.CD_INDEXAD AS OpCdIndex,
# MAGIC     CASE WHEN L.STATUS_CONTRATO = 'BNDU' THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     CASE WHEN A.CD_CLASCON = 550 THEN TRUE ELSE FALSE END AS OpInFidc,
# MAGIC     CASE WHEN (CASE 
# MAGIC                     WHEN A.CD_PRODUTO IN (401, 402, 403, 404, 405, 409) THEN 'IVECO'
# MAGIC                     WHEN A.CD_CLASCON = 550 THEN 'FIDC'
# MAGIC                     ELSE 'RETAIL ON'
# MAGIC                 END) = 'IVECO' THEN 'CV'
# MAGIC         ELSE G.OpCdSeg
# MAGIC     END AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     A.CD_PRODUTO AS OpCdPro,
# MAGIC     H.DS_PRODUTO AS OpNmPro,
# MAGIC     L.CODPRODUTO AS OpNmPro_AB,
# MAGIC     L.MODALIDADE_3040 AS OpCdModPro,
# MAGIC     CASE WHEN M.OpDsLegado = 'RP' THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN G.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN G.OpNr > 0      THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     A.NM_CONTPRI AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     E.CD_ATIREAL AS BfCdAtvUti,
# MAGIC     I.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC     I.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     A.CD_CODICLI AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(CAST(REGEXP_REPLACE(L.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE 
# MAGIC         WHEN N.TIPO_PESSOA IN ('2', '4', '6') THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(L.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE LPAD(CAST(CAST(REGEXP_REPLACE(L.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     CASE 
# MAGIC         WHEN N.TIPO_PESSOA IN ('2', '4', '6') THEN 'J'
# MAGIC         ELSE 'F'
# MAGIC     END AS PpCdTpPes,
# MAGIC     N.NOME_CLI AS PpNm,
# MAGIC     CAST(N.COD_ATIVIDADE AS INT) AS PpCdAtv,
# MAGIC     O.NOME_SETOR AS PpDsAtv,
# MAGIC     N.COD_SETOR AS PpCdCnae,
# MAGIC     --G.PsTpFluxo AS PsTpFluxo, JIAS CAMPO NÃO ENCONTRADO 
# MAGIC     '' AS PsTpFluxo,
# MAGIC     --G.PsNmCulPriRec AS PsNmCulPriRec, JIAS CAMPO NÃO ENCONTRADO
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpj IS NOT NULL AND G.RvNrCnpj <> '' THEN G.RvNrCnpj
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE <> '' THEN LPAD(CAST(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC         ELSE NULL
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE 
# MAGIC         WHEN G.RvNrCnpjBase IS NOT NULL AND G.RvNrCnpjBase <> '' THEN G.RvNrCnpjBase
# MAGIC         WHEN K.NM_CGCUNVE IS NOT NULL AND K.NM_CGCUNVE <> '' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE NULL
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     0 AS OpVlSdoBruto
# MAGIC FROM qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS AS M
# MAGIC
# MAGIC -- buscar a menor liberação do contrato JIAS 28 DEC 2025
# MAGIC -- LEFT JOIN qg_view.CG_CONTR AS A ON (A.NM_CONTRAT = M.OpNrCtr AND A.NM_LIBERAC = M.OpNrLib)
# MAGIC LEFT JOIN (
# MAGIC     SELECT 
# MAGIC         FIRST(NM_SOLCRED) OVER (PARTITION BY NM_CONTRAT ORDER BY  NM_LIBERAC) AS FIRST_NM_SOLCRED, * 
# MAGIC     FROM qg_view.CG_CONTR AS A)
# MAGIC     AS A ON (A.NM_CONTRAT = M.OpNrCtr AND A.NM_LIBERAC = M.OpNrLib)
# MAGIC
# MAGIC LEFT JOIN qg_view.CG_BOLET AS B ON (A.NM_CONTRAT = B.NM_CONTRAT AND A.NM_LIBERAC = B.NM_LIBERAC)
# MAGIC LEFT JOIN qg_view.CG_BORDE AS C ON (A.NM_CONTRAT = C.NM_CONTRAT AND A.NM_LIBERAC = C.NM_LIBERAC)
# MAGIC LEFT JOIN qg_view.CG_CLIEN AS D ON (A.CD_CODICLI = D.CD_CODICLI)
# MAGIC LEFT JOIN qg_view.CG_SLCRE AS E ON (A.NM_SOLCRED = E.NM_SOLCRED)
# MAGIC --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G ON (F.OpNr = G.OpNr)
# MAGIC LEFT JOIN qg_view.TG_PRODU AS H ON (A.CD_PRODUTO = H.CD_PRODUTO)
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS I ON (E.CD_ATIREAL = I.CD_ATIVIDA AND I.NM_LIGCONT IS NOT NULL)
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS J ON (D.CD_ATIVIDA = J.CD_ATIVIDA AND J.NM_LIGCONT IS NOT NULL)
# MAGIC LEFT JOIN qg_view.TG_UNIVE AS K ON (A.CD_CONCESS = K.CD_CODIGUV)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.vw_abrt_operacoes_total AS L ON (A.NM_CONTRAT = SUBSTRING(TRIM(L.OPERACAO), 1, 10) AND A.NM_LIBERAC = CONCAT(SUBSTRING('000', 1, 13 - LENGTH(TRIM(L.OPERACAO))), SUBSTRING(TRIM(L.OPERACAO), 11, LENGTH(TRIM(L.OPERACAO)) - 10)))
# MAGIC LEFT JOIN PESSOAS AS N ON (L.CPF_CNPJ = N.CPF_CNPJ)
# MAGIC LEFT JOIN qg_ab_repositorio.SETORES_DE_ATIVIDADE AS O ON (N.COD_SETOR = O.COD_SETOR)
# MAGIC WHERE A.CD_CODICLI > 0
# MAGIC     AND A.CD_CODICLI <> 1384
# MAGIC     AND L.NROIDENTUNICO <> 2
# MAGIC     AND M.OpDsSitMig = 'ABE'	

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 5

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_5
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_5 AS
# MAGIC SELECT DISTINCT
# MAGIC     '05' AS OpBlocoOrigem,
# MAGIC     'RETAIL ON' AS OpDsBase,
# MAGIC     CASE 
# MAGIC         WHEN H.DESCRICAO_PRODUTO IN ('CPR-F FP', 'CPR-F DEALER') THEN 'WHOLESALE'
# MAGIC         ELSE 'RETAIL'
# MAGIC     END AS OpDsCarteira,
# MAGIC     CASE 
# MAGIC         WHEN G.OpCdSisOrig != '' THEN G.OpCdSisOrig
# MAGIC         ELSE 'COR'
# MAGIC     END AS OpCdSisOrig,
# MAGIC     A.SISTEMA AS OpDsLegado,
# MAGIC     CASE 
# MAGIC         WHEN B.OpIn7030 = 1 THEN O.NM_SOLCRED
# MAGIC         -- ELSE COALESCE(F.OpNr, SPLIT(A.NROPROPOSTA,'.')[0])  JIAS SPLIT RETORNANDO VAZIO
# MAGIC         ELSE COALESCE(F.OpNr, TRIM(A.NROPROPOSTA))
# MAGIC     END AS OpNr,
# MAGIC     NULL AS OpNrSub,
# MAGIC     CASE 
# MAGIC         WHEN LENGTH(TRIM(A.OPERACAO)) = 14 THEN TRIM(A.OPERACAO)
# MAGIC         ELSE CONCAT(SUBSTRING('00000000000000', 1, 14 - LENGTH(TRIM(A.OPERACAO))), TRIM(A.OPERACAO))
# MAGIC     END AS OpNrCtr,
# MAGIC     '' AS OpNrLib,
# MAGIC     CASE 
# MAGIC         WHEN LENGTH(A.OPERACAO) = 14 THEN TRIM(A.OPERACAO)
# MAGIC         ELSE CONCAT(SUBSTRING('00000000000000', 1, 14 - LENGTH(TRIM(A.OPERACAO))), TRIM(A.OPERACAO))
# MAGIC     END AS OpNrContLib,
# MAGIC     A.OPERACAO AS OpNrContLib_AB,
# MAGIC     CASE 
# MAGIC         --
# MAGIC         -- substituindo DATE_FORMAT por TO_DATE
# MAGIC         -- WHEN B.OpIn7030 = 1 THEN date_format(O.DT_EMISSAO, 'yyyy-MM-dd')
# MAGIC         WHEN B.OpIn7030 = 1 THEN TO_DATE(O.DT_EMISSAO)
# MAGIC         -- WHEN A.CODPRODUTO IN ('CDC ACD RR', 'CDC ACD NR') THEN date_format(K.DATA_FIM, 'yyyy-MM-dd')
# MAGIC         WHEN A.CODPRODUTO IN ('CDC ACD RR', 'CDC ACD NR') THEN TO_DATE(K.DATA_FIM)
# MAGIC         -- ELSE date_format(A.DATAINICIO, 'yyyy-MM-dd')
# MAGIC         ELSE TO_DATE(A.DATAINICIO)
# MAGIC         --
# MAGIC     END AS OpDtEmiCtr,
# MAGIC     CASE 
# MAGIC         --
# MAGIC         -- substituindo DATE_FORMAT por TO_DATE
# MAGIC         -- WHEN B.OpIn7030 = 1 THEN date_format(O.DT_EMISSAO, 'yyyy-MM-dd')
# MAGIC         WHEN B.OpIn7030 = 1 THEN TO_DATE(O.DT_EMISSAO)
# MAGIC         -- WHEN A.CODPRODUTO IN ('CDC ACD RR', 'CDC ACD NR') THEN TO_DATEK.DATA_FIM)
# MAGIC         WHEN A.CODPRODUTO IN ('CDC ACD RR', 'CDC ACD NR') THEN TO_DATE(K.DATA_FIM)
# MAGIC         -- ELSE date_format(A.DATAINICIO, 'yyyy-MM-dd')
# MAGIC         ELSE TO_DATE(A.DATAINICIO)
# MAGIC         --
# MAGIC     END AS OpDtCtr,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DATA_VENCIDA, 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- date_format(A.DATAVENCTO, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- date_format(A.DATAVENCTO, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DATA_VENCIDA) AS OpDtMaisVen,
# MAGIC     TO_DATE(A.DATAVENCTO  ) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DATAVENCTO  ) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     CASE 
# MAGIC         WHEN TRIM(A.STATUS_CONTRATO) IN ('LIQUIDADO', 'BAIXADO') THEN 'LIQ'
# MAGIC         WHEN TRIM(A.STATUS_CONTRATO) IN ('ESTORNADO', 'CANCELADO') THEN 'EST'
# MAGIC         ELSE 'ABE'
# MAGIC     END AS OpDsSituaca,
# MAGIC     CASE 
# MAGIC         WHEN CASE WHEN TRIM(A.STATUS_CONTRATO) IN ('LIQUIDADO', 'BAIXADO') THEN 'LIQ'
# MAGIC                   WHEN TRIM(A.STATUS_CONTRATO) IN ('ESTORNADO', 'CANCELADO') THEN 'EST'
# MAGIC         --
# MAGIC         -- substituindo DATE_FORMAT por TO_DATE
# MAGIC                   -- ELSE 'ABE' END = 'ABE' THEN date_format(A.DATAINICIO, 'yyyy-MM-dd')
# MAGIC                   ELSE 'ABE' END = 'ABE' THEN TO_DATE(A.DATAINICIO)
# MAGIC         -- ELSE date_format(A.DATA_STATUS, 'yyyy-MM-dd')
# MAGIC         ELSE TO_DATE(A.DATA_STATUS)
# MAGIC         --
# MAGIC     END AS OpDtSituaca,
# MAGIC     ROUND(A.VALOR_LIQUIDO, 2) AS OpVlLib,
# MAGIC     ROUND(A.SALDO_PRINCIPAL, 2) AS OpVlPri,
# MAGIC     /* Código anterior: ROUND(A.SALDO_CONTABIL, 2) AS OpVlSdoLiq,
# MAGIC     Lógica apurada Dante: CASE WHEN A.STATUS_CONTRATO NOT IN ('LIQUIDADO','BAIXADO','ESTORNADO') -- SE FOR UM CONTRATO ABERTO
# MAGIC                  AND A.RISCO_OPERACAO = 1                                         -- SE FOR UM CONTRATO EM PREJUÍZO  
# MAGIC                      THEN IIF(A.SALDO_ATUALIZADO_PREJ > 0, A.SALDO_ATUALIZADO_PREJ, 0)            -- RECEBE O SALDO EM PREJUÍZO ATUALIZADO (SE FOR MENOR QUE ZERO RECEBE ZERO)
# MAGIC                      ELSE A.SALDO_CONTABIL                             END                    /*OK*/ AS OpVlNetBalanceAcct
# MAGIC     */
# MAGIC     CASE WHEN A.STATUS_CONTRATO NOT IN ('LIQUIDADO','BAIXADO','ESTORNADO') -- SE FOR UM CONTRATO ABERTO
# MAGIC                  AND A.RISCO_OPERACAO = 1                                  -- SE FOR UM CONTRATO EM PREJUÍZO  
# MAGIC                      THEN IF(A.SALDO_ATUALIZADO_PREJ > 0, A.SALDO_ATUALIZADO_PREJ, 0) -- RECEBE O SALDO EM PREJUÍZO ATUALIZADO (SE FOR MENOR QUE ZERO, RECEBE ZERO)
# MAGIC                      ELSE A.SALDO_CONTABIL                             
# MAGIC                      END  AS OpVlSdoLiq,
# MAGIC     ROUND(A.SALDO_CONTABIL, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     0 AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN A.RISCO_OPERACAO = 1 THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DATAPREJUIZO, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC     TO_DATE(A.DATAPREJUIZO) AS OpDtPreju,
# MAGIC     --
# MAGIC     ROUND(A.SALDO_PREJUIZO, 2) AS OpVlEnvPreju,
# MAGIC     ROUND(A.SALDO_ATUALIZADO_PREJ, 2) AS OpVlPrejuAtu,
# MAGIC     CASE 
# MAGIC         WHEN A.SISTEMA = 'RP' THEN A.TAXA_NOMINAL / 100
# MAGIC         ELSE A.TIR / 100
# MAGIC     END AS OpTxJrsEfeOrig,
# MAGIC     CASE 
# MAGIC         WHEN A.SISTEMA = 'RP' THEN A.TAXA_NOMINAL / 100
# MAGIC         ELSE A.TIR / 100
# MAGIC     END AS OpTxJrsEfe,
# MAGIC     0 AS OpTxDelCre,
# MAGIC     CASE 
# MAGIC         WHEN A.PERIOD_TAXA_NOMINAL = '04' THEN POWER(1 + A.TAXA_NOMINAL / 100, 12) - 1
# MAGIC         ELSE A.TAXA_NOMINAL / 100
# MAGIC     END AS OpTxJrsAno,
# MAGIC     CASE 
# MAGIC         WHEN (CASE WHEN A.RISCO_OPERACAO = 1 THEN 1 ELSE 0 END) = 1 THEN 501
# MAGIC         ELSE NULL
# MAGIC     END AS OpCdClasCon,
# MAGIC     CASE 
# MAGIC         WHEN A.INDEXADOR = 'PRE' THEN 1
# MAGIC         ELSE NULL
# MAGIC     END AS OpCdIndex,
# MAGIC     CASE WHEN A.STATUS_CONTRATO = 'BNDU' THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     FALSE AS OpInFidc,
# MAGIC     CASE 
# MAGIC         WHEN (CASE WHEN G.OpCdSisOrig != '' THEN G.OpCdSisOrig ELSE 'COR' END) = 'IVECO' THEN 'CV'
# MAGIC         ELSE G.OpCdSeg
# MAGIC     END AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     NULL AS OpCdPro,
# MAGIC     H.DESCRICAO_PRODUTO AS OpNmPro,
# MAGIC     H.PRODUTO_GERENCIAL AS OpNmPro_AB,
# MAGIC     A.MODALIDADE_3040 AS OpCdModPro,
# MAGIC     CASE WHEN TRIM(A.SISTEMA) = 'RP' 
# MAGIC     AND TRIM(H.DESCRICAO_PRODUTO) NOT IN ('PRONAF EQUALIZADO STN','MODERFROTA EQUALIZADO STN','MODERFROTA PRONAMP EQUALIZADO STN','PRONAMP EQUALIZADO STN')
# MAGIC     THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     --RL Segunda parte da regra levantada em 29/12/2025 com base na F_CTR. No SAS consta como IF OpDsCarteira  = 'LEASING' AND OpCdPro IN (68,94) THEN OpInBndes = 1
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN G.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN G.OpNr > 0 THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     '' AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     CAST(M.CNAEINVESTIMENTO AS BIGINT) AS BfCdAtvUti,
# MAGIC     N.DESCRICAO AS BfDsAtvUti,
# MAGIC     M.CNAEINVESTIMENTO AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     NULL AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(CAST(REGEXP_REPLACE(A.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE 
# MAGIC         WHEN D.TIPO_PESSOA IN ('2', '4', '6') THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(A.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE LPAD(CAST(CAST(REGEXP_REPLACE(A.CPF_CNPJ, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     CASE 
# MAGIC         WHEN D.TIPO_PESSOA IN ('2', '4', '6') THEN 'J'
# MAGIC         ELSE 'F'
# MAGIC     END AS PpCdTpPes,
# MAGIC     D.NOME_CLI AS PpNm,
# MAGIC     CAST(D.COD_ATIVIDADE AS BIGINT) AS PpCdAtv,
# MAGIC     E.NOME_SETOR AS PpDsAtv,
# MAGIC     D.COD_SETOR AS PpCdCnae,
# MAGIC     '' AS PsTpFluxo,
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE 
# MAGIC         WHEN P.OPERACAO != '' THEN P.CNPJ_ORIGEM_NEGOCIO
# MAGIC         WHEN B.OpIn7030 = 1 THEN LPAD(CAST(CAST(REGEXP_REPLACE(Q.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0')
# MAGIC         ELSE A.CNPJ_ORIGEM_NEGOCIO
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE 
# MAGIC         WHEN P.OPERACAO != '' THEN CONCAT('000000', SUBSTRING(P.CNPJ_ORIGEM_NEGOCIO, 1, 8))
# MAGIC         WHEN B.OpIn7030 = 1 THEN CONCAT('000000', SUBSTRING(LPAD(CAST(CAST(REGEXP_REPLACE(Q.NM_CGCUNVE, '[./-]', '') AS BIGINT) AS STRING), 14, '0'), 1, 8))
# MAGIC         ELSE CONCAT('000000', SUBSTRING(A.CNPJ_ORIGEM_NEGOCIO, 1, 8))
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     R.VALOR_BRUTO AS OpVlSdoBruto
# MAGIC FROM wk_fins_cert.fs_latam.vw_abrt_operacoes_total AS A -- RL substituído alinhar com Dante
# MAGIC LEFT JOIN qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS AS B ON (TRIM(A.OPERACAO) = TRIM(B.OpNrCtrMig))
# MAGIC LEFT JOIN PESSOAS AS D ON (A.CPF_CNPJ = D.CPF_CNPJ)
# MAGIC LEFT JOIN qg_ab_repositorio.SETORES_DE_ATIVIDADE AS E ON (D.COD_SETOR = E.COD_SETOR)
# MAGIC --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE_SAS AS F ON (CAST(A.NROPROPOSTA AS BIGINT) = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F ON (CAST(A.NROPROPOSTA AS BIGINT) = F.OpNrSub)
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G ON (F.OpNr = G.OpNr AND G.OpCdSisOrig = 'COR')
# MAGIC LEFT JOIN qg_ab_repositorio.PRODUTOS AS H ON (TRIM(A.SISTEMA) = TRIM(H.SISTEMA) AND TRIM(A.CODPRODUTO) = TRIM(H.PRODUTO_GERENCIAL))
# MAGIC LEFT JOIN GARANTIAS AS I ON (A.OPERACAO = I.OPERACAO AND I.IND_BEM_FINANCIADO = 'S')
# MAGIC LEFT JOIN qg_ab_repositorio.EQUIPAMENTOS AS J ON (I.COD_EQUIPAMENTO = J.CODEQUIPAMENTO AND I.IND_BEM_FINANCIADO = 'S')
# MAGIC LEFT JOIN PROPOSTA_WORKFLOW AS K ON (TRIM(A.NROPROPOSTA) = TRIM(K.NUMERO_PROPOSTA) AND A.NROIDENTUNICO = 1)
# MAGIC LEFT JOIN PROPOSTA_CREDITO_RESUMO AS M ON (CAST(A.OPERACAO AS BIGINT) = M.NROPROPOSTACREDITO)
# MAGIC LEFT JOIN qg_ab_infobanc.SETORES_CNAE AS N ON (M.CNAEINVESTIMENTO = N.SUBCLASSE AND N.SUBCLASSE != '')
# MAGIC LEFT JOIN qg_view.CG_CONTR AS O ON (SUBSTRING(A.OPERACAO, 1, 10) = O.NM_CONTRAT)
# MAGIC LEFT JOIN qg_ab_migracao.OPE_PIPELINE AS P ON (A.OPERACAO = P.OPERACAO AND A.NROIDENTUNICO = 1)
# MAGIC LEFT JOIN qg_view.TG_UNIVE AS Q ON (O.CD_CONCESS = Q.CD_CODIGUV)
# MAGIC LEFT JOIN OPERACOES_SDO_BRUTO AS R ON (A.OPERACAO = R.OPERACAO)
# MAGIC WHERE A.SISTEMA != 'OC'
# MAGIC   AND A.OPERACAO != ''
# MAGIC   AND A.CPF_CNPJ != ''
# MAGIC   AND A.NROIDENTUNICO != 2
# MAGIC   AND (
# MAGIC     NOT EXISTS (
# MAGIC       SELECT 1
# MAGIC       FROM qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS X
# MAGIC       WHERE TRIM(X.OpNrCtrMig) = TRIM(A.OPERACAO)
# MAGIC     )
# MAGIC     OR B.OpIn7030 = 1
# MAGIC   )

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 6

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_6
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_6 AS
# MAGIC SELECT
# MAGIC     '06' AS OpBlocoOrigem,
# MAGIC     'RETAIL OFF' AS OpDsBase,
# MAGIC     'RETAIL' AS OpDsCarteira,
# MAGIC     COALESCE(G.OpCdSisOrig, 'VW') AS OpCdSisOrig,
# MAGIC     '' AS OpDsLegado,
# MAGIC     COALESCE(F.OpNr, A.NM_SOLCRED) AS OpNr,
# MAGIC     A.NM_SOLCRED AS OpNrSub,
# MAGIC     A.NM_CONTRAT AS OpNrCtr,
# MAGIC     A.NM_LIBERAC AS OpNrLib,
# MAGIC     CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC) AS OpNrContLib,
# MAGIC     '' AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- date_format(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     -- date_format(C.DT_MAISVEN, 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- date_format(A.DT_VENCULT, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- date_format(A.DT_VENCULT, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC     TO_DATE(C.DT_MAISVEN) AS OpDtMaisVen,
# MAGIC     TO_DATE(A.DT_VENCULT) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DT_VENCULT) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     CASE WHEN TRIM(C.DS_SITUACA) = 'EST' THEN 'EST'
# MAGIC          WHEN TRIM(C.DS_SITUACA) = 'LIQ' THEN 'LIQ'
# MAGIC          ELSE 'ABE'
# MAGIC     END AS OpDsSituaca,
# MAGIC     NULL AS OpDtSituaca,
# MAGIC     ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC     ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC     ROUND(M.VL_SALDODE, 2) AS OpVlSdoLiq,
# MAGIC     ROUND(M.VL_SALDODE, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     1 AS OpInConv,
# MAGIC     C.CD_CONVENI AS OpCdConv,
# MAGIC     UPPER(L.DS_CONVENI) AS OpDsConv,
# MAGIC     CASE WHEN N.DT_PREJUIZ IS NOT NULL THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     N.DT_PREJUIZ AS OpDtPreju,
# MAGIC     ROUND(COALESCE(N.VL_PREJUIZ, 0), 2) AS OpVlEnvPreju,
# MAGIC     ROUND(COALESCE(N.VL_PREJATU, 0), 2) AS OpVlPrejuAtu,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfeOrig,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfe,
# MAGIC     H.TX_DELCRED / 100 AS OpTxDelCre,
# MAGIC     H.TX_JUROANO / 100 AS OpTxJrsAno,
# MAGIC     COALESCE(N.CD_CLASCON, A.CD_CLASSCON) AS OpCdClasCon,
# MAGIC     A.CD_INDEXAD AS OpCdIndex,
# MAGIC     CASE WHEN A.CD_CLASSCON = 600 THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     FALSE AS OpInFidc,
# MAGIC     G.OpCdSeg AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     A.CD_PRODUTO AS OpCdPro,
# MAGIC     E.DS_PRODUTO AS OpNmPro,
# MAGIC     '' AS OpNmPro_AB,
# MAGIC     '' AS OpCdModPro,
# MAGIC     CASE WHEN E.LG_FINAMES = 'S' AND A.CD_PRODUTO <> 88 THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN G.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN G.OpNr > 0 THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     '' AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     H.CD_ATIREAL AS BfCdAtvUti,
# MAGIC     I.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC     I.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     C.CD_CODICLI AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(regexp_replace(D.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE WHEN D.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(regexp_replace(D.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC          ELSE LPAD(CAST(regexp_replace(D.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     D.TP_TPESSOA AS PpCdTpPes,
# MAGIC     D.NO_NOMEPES AS PpNm,
# MAGIC     D.CD_ATIVIDA AS PpCdAtv,
# MAGIC     J.DS_ATIVIDA AS PpDsAtv,
# MAGIC     J.NM_NUMIBGE AS PpCdCnae,
# MAGIC     '' AS PsTpFluxo,
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE WHEN G.RvNrCnpj <> '' THEN G.RvNrCnpj
# MAGIC          WHEN K.NM_CGCUNVE <> '' THEN LPAD(CAST(regexp_replace(K.NM_CGCUNVE, '[^0-9]', '') AS BIGINT), 14, '0')
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE WHEN G.RvNrCnpjBase <> '' THEN G.RvNrCnpjBase
# MAGIC          WHEN K.NM_CGCUNVE <> '' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(regexp_replace(K.NM_CGCUNVE, '[^0-9]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     0 AS OpVlSdoBruto
# MAGIC FROM qg_view.CG_BOLET AS A
# MAGIC LEFT JOIN qg_view.CG_CONTR AS B 
# MAGIC   ON A.NM_CONTRAT = B.NM_CONTRAT 
# MAGIC  AND A.NM_LIBERAC = B.NM_LIBERAC
# MAGIC LEFT JOIN qg_view.CG_BORDE AS C 
# MAGIC   ON A.NM_CONTRAT = C.NM_CONTRAT 
# MAGIC  AND A.NM_LIBERAC = C.NM_LIBERAC
# MAGIC LEFT JOIN qg_view.CG_CLIEN AS D 
# MAGIC   ON C.CD_CODICLI = D.CD_CODICLI
# MAGIC LEFT JOIN qg_view.TG_PRODU AS E 
# MAGIC   ON A.CD_PRODUTO = E.CD_PRODUTO
# MAGIC --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE AS F 
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F 
# MAGIC   ON A.NM_SOLCRED = F.OpNrSub
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G 
# MAGIC   ON F.OpNr = G.OpNr
# MAGIC LEFT JOIN qg_view.CG_SLCRE AS H 
# MAGIC   ON A.NM_SOLCRED = H.NM_SOLCRED
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS I 
# MAGIC   ON H.CD_ATIREAL = I.CD_ATIVIDA AND I.NM_LIGCONT IS NOT NULL
# MAGIC LEFT JOIN qg_view.TG_ATIVI AS J 
# MAGIC   ON D.CD_ATIVIDA = J.CD_ATIVIDA AND J.NM_LIGCONT IS NOT NULL
# MAGIC LEFT JOIN qg_view.TG_UNIVE AS K 
# MAGIC   ON A.CD_REVENDE = K.CD_CODIGUV
# MAGIC LEFT JOIN qg_view.TG_CONVE AS L 
# MAGIC   ON C.CD_CONVENI = L.CD_CONVENI
# MAGIC LEFT JOIN qg_ab_migracao.OPE_PIPELINE AS O 
# MAGIC   ON A.NM_CONTRAT = O.NM_CONTRAT AND A.NM_LIBERAC = O.NM_LIBERAC
# MAGIC LEFT JOIN DB1 AS M 
# MAGIC   ON A.NM_CONTRAT = M.NM_CONTRAT AND A.NM_LIBERAC = M.NM_LIBERAC
# MAGIC LEFT JOIN bronze_cert.fs_latam_statics.risk_pdd_prej_offbook_202501 AS N 
# MAGIC   ON A.NM_CONTRAT = N.NM_CONTRAT AND A.NM_LIBERAC = N.NM_LIBERAC
# MAGIC WHERE A.NM_CONTRAT <> '' 
# MAGIC   AND C.CD_CODICLI > 0 
# MAGIC   AND B.NM_CONTRAT IS NULL
# MAGIC   AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM qg_ab_migracao.OPE_PIPELINE X
# MAGIC         WHERE X.NM_CONTRAT = A.NM_CONTRAT
# MAGIC           AND X.NM_LIBERAC = A.NM_LIBERAC
# MAGIC       )
# MAGIC   AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM wk_fins_cert.fs_latam.MIGRADAS_ORION Y
# MAGIC         WHERE Y.NM_CONTRAT = A.NM_CONTRAT
# MAGIC           AND Y.NM_LIBERAC = A.NM_LIBERAC
# MAGIC       )
# MAGIC   AND C.CD_CONVENI <> 0

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 7

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_7
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_7 AS
# MAGIC
# MAGIC SELECT
# MAGIC     '07' AS OpBlocoOrigem,
# MAGIC     'RETAIL OFF' AS OpDsBase,
# MAGIC     'RETAIL' AS OpDsCarteira,
# MAGIC     COALESCE(G.OpCdSisOrig, 'VW') AS OpCdSisOrig,
# MAGIC     'ORN' AS OpDsLegado,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNr,
# MAGIC     -- A.NM_SOLCRED AS OpNrSub,
# MAGIC     COALESCE(F.OpNr, A.FIRST_NM_SOLCRED) AS OpNrSub, -- incluido o COALESCE
# MAGIC     A.NM_CONTRAT AS OpNrCtr,
# MAGIC     A.NM_LIBERAC AS OpNrLib,
# MAGIC     CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC) AS OpNrContLib,
# MAGIC     '' AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- DATE_FORMAT(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     -- DATE_FORMAT(C.DT_MAISVEN, 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC     -- DATE_FORMAT(A.DT_VENCULT, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- DATE_FORMAT(A.DT_VENCULT, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC     TO_DATE(C.DT_MAISVEN) AS OpDtMaisVen,
# MAGIC     TO_DATE(A.DT_VENCULT) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DT_VENCULT) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     M.DS_SITUACA AS OpDsSituaca,
# MAGIC     NULL AS OpDtSituaca,
# MAGIC     ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC     ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC     ROUND(M.VL_SDATLIQ, 2) AS OpVlSdoLiq,
# MAGIC     ROUND(M.VL_SDATLIQ, 2) AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     1 AS OpInConv,
# MAGIC     M.CD_CONVENI AS OpCdConv,
# MAGIC     UPPER(L.DS_CONVENI) AS OpDsConv,
# MAGIC     CASE WHEN M.DT_PREJUIZ IS NOT NULL THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE    
# MAGIC     -- DATE_FORMAT(M.DT_PREJUIZ, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC     TO_DATE(M.DT_PREJUIZ) AS OpDtPreju,
# MAGIC     --
# MAGIC     ROUND(COALESCE(M.VL_PREJUIZ, 0), 2) AS OpVlEnvPreju,
# MAGIC     ROUND(COALESCE(M.VL_SDOCONT, 0), 2) AS OpVlPrejuAtu,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfeOrig,
# MAGIC     A.TX_EFEJURO / 100 AS OpTxJrsEfe,
# MAGIC     H.TX_DELCRED / 100 AS OpTxDelCre,
# MAGIC     H.TX_JUROANO / 100 AS OpTxJrsAno,
# MAGIC     COALESCE(N.CD_CLASCON, A.CD_CLASSCON) AS OpCdClasCon,
# MAGIC     A.CD_INDEXAD AS OpCdIndex,
# MAGIC     CASE WHEN A.CD_CLASSCON = 600 THEN TRUE ELSE FALSE END AS OpInBndu,
# MAGIC     FALSE AS OpInFidc,
# MAGIC     G.OpCdSeg AS OpCdSeg,
# MAGIC     G.OpCdLin AS OpCdLin,
# MAGIC     G.OpDsLin AS OpDsLin,
# MAGIC     G.OpCdSegLin AS OpCdSegLin,
# MAGIC     G.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     A.CD_PRODUTO AS OpCdPro,
# MAGIC     E.DS_PRODUTO AS OpNmPro,
# MAGIC     '' AS OpNmPro_AB,
# MAGIC     '' AS OpCdModPro,
# MAGIC     CASE WHEN E.CD_NATSERA = 'RE' AND A.CD_PRODUTO <> 88 THEN TRUE ELSE FALSE END AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN G.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN G.OpNr > 0 THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     '' AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     G.BfDsPri AS BfDsPri,
# MAGIC     G.BfTpPri AS BfTpPri,
# MAGIC     G.BfCdSeg AS BfCdSeg,
# MAGIC     G.BfNmMarcaPri AS BfNmMarca,
# MAGIC     H.CD_ATIREAL AS BfCdAtvUti,
# MAGIC     I.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC     I.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     M.CD_CODICLI AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE WHEN D.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTR(LPAD(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC          ELSE LPAD(CAST(REGEXP_REPLACE(D.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0')
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     D.TP_TPESSOA AS PpCdTpPes,
# MAGIC     D.NO_NOMEPES AS PpNm,
# MAGIC     D.CD_ATIVIDA AS PpCdAtv,
# MAGIC     J.DS_ATIVIDA AS PpDsAtv,
# MAGIC     J.NM_NUMIBGE AS PpCdCnae,
# MAGIC     '' AS PsTpFluxo,
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     G.ScDt AS ScDt,
# MAGIC     G.ScNmModCnh AS ScNmModCnh,
# MAGIC     G.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     G.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     G.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE WHEN G.RvNrCnpj <> '' THEN G.RvNrCnpj
# MAGIC          WHEN K.NM_CGCUNVE <> '' THEN LPAD(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT), 14, '0')
# MAGIC     END AS RvNrCnpj,
# MAGIC     CASE WHEN G.RvNrCnpjBase <> '' THEN G.RvNrCnpjBase
# MAGIC          WHEN K.NM_CGCUNVE <> '' THEN CONCAT('000000', SUBSTR(LPAD(CAST(REGEXP_REPLACE(K.NM_CGCUNVE, '[./-]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC     END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     0 AS OpVlSdoBruto
# MAGIC FROM 
# MAGIC     -- recuperar a primeira liberação do contrato 28 DEC 2025 
# MAGIC     -- qg_view.CG_BOLET
# MAGIC     (
# MAGIC     
# MAGIC     SELECT 
# MAGIC         FIRST(NM_SOLCRED) OVER (PARTITION BY NM_CONTRAT ORDER BY  NM_LIBERAC) AS FIRST_NM_SOLCRED, * 
# MAGIC     FROM qg_view.CG_BOLET AS A    
# MAGIC     ) AS A
# MAGIC     
# MAGIC     LEFT JOIN qg_view.CG_BORDE AS C ON (A.NM_CONTRAT = C.NM_CONTRAT AND A.NM_LIBERAC = C.NM_LIBERAC)
# MAGIC     LEFT JOIN qg_orion.ORN_CG_CONTR AS M ON (A.NM_CONTRAT = M.NM_CONTRAT AND A.NM_LIBERAC = M.NM_LIBERAC)
# MAGIC     LEFT JOIN qg_orion.ORN_CG_CLIEN AS D ON (M.CD_CODICLI = D.CD_CODICLI)
# MAGIC     LEFT JOIN qg_orion.ORN_TG_PRODU AS E ON (A.CD_PRODUTO = E.CD_PRODUTO)
# MAGIC     --LEFT JOIN wk_fins_cert.fs_latam.DTM_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC     LEFT JOIN wk_fins_cert.fs_latam.VW_SUBOPE AS F ON (A.NM_SOLCRED = F.OpNrSub)
# MAGIC     LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS G ON (F.OpNr = G.OpNr)
# MAGIC     LEFT JOIN qg_view.CG_SLCRE AS H ON (A.NM_SOLCRED = H.NM_SOLCRED)
# MAGIC     LEFT JOIN qg_orion.ORN_TG_ATIVI AS I ON (H.CD_ATIREAL = I.CD_ATIVIDA AND I.NM_LIGCONT IS NOT NULL)
# MAGIC     LEFT JOIN qg_orion.ORN_TG_ATIVI AS J ON (D.CD_ATIVIDA = J.CD_ATIVIDA AND J.NM_LIGCONT IS NOT NULL)
# MAGIC     LEFT JOIN qg_orion.ORN_TG_UNIVE AS K ON (M.CD_REVENDE = K.CD_CODIGUV)
# MAGIC     LEFT JOIN qg_orion.ORN_TG_CONVE AS L ON (M.CD_CONVENI = L.CD_CONVENI)
# MAGIC     LEFT JOIN qg_ab_migracao.OPE_PIPELINE AS O ON (A.NM_CONTRAT = O.NM_CONTRAT AND A.NM_LIBERAC = O.NM_LIBERAC)
# MAGIC     LEFT JOIN bronze_cert.fs_latam_statics.risk_pdd_prej_offbook_202501 AS N ON (A.NM_CONTRAT = N.NM_CONTRAT AND A.NM_LIBERAC = N.NM_LIBERAC)
# MAGIC WHERE A.NM_CONTRAT <> ''
# MAGIC   AND C.CD_CODICLI > 0
# MAGIC   AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM qg_ab_migracao.OPE_PIPELINE X
# MAGIC         WHERE X.NM_CONTRAT = O.NM_CONTRAT
# MAGIC           AND X.NM_LIBERAC = O.NM_LIBERAC
# MAGIC       )
# MAGIC   AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM wk_fins_cert.fs_latam.MIGRADAS_ORION Y
# MAGIC         WHERE Y.NM_CONTRAT = A.NM_CONTRAT
# MAGIC           AND Y.NM_LIBERAC = A.NM_LIBERAC
# MAGIC       );

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 8

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_8
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_8 AS
# MAGIC SELECT
# MAGIC 	'08' AS OpBlocoOrigem,
# MAGIC 	'ORION' AS OpDsBase,
# MAGIC 	'RETAIL' AS OpDsCarteira,
# MAGIC 	'ORN' AS OpCdSisOrig,
# MAGIC 	'' AS OpDsLegado,
# MAGIC 	COALESCE(CAST(TRY_CAST(TRY_CAST(TRIM(A.NM_SOLCRED) AS DOUBLE) AS BIGINT) AS STRING), split(TRIM(A.NM_SOLCRED), '.')[0]) AS OpNr,
# MAGIC 	A.NM_SOLCRED AS OpNrSub,
# MAGIC 	A.NM_CONTRAT AS OpNrCtr,
# MAGIC 	A.NM_LIBERAC AS OpNrLib,
# MAGIC 	CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC) AS OpNrContLib,
# MAGIC 	'' AS OpNrContLib_AB,
# MAGIC   --
# MAGIC   -- substituindo DATE_FORMAT por TO_DATE	
# MAGIC 	-- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC 	TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC 	-- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC 	TO_DATE(A.DT_EMISSAO) AS OpDtCtr,
# MAGIC   --
# MAGIC 	NULL AS OpDtMaisVen,
# MAGIC 	NULL AS OpDtUltVencOrig,
# MAGIC 	NULL AS OpDtUltVenc,
# MAGIC 	A.DS_SITUACA AS OpDsSituaca,
# MAGIC 	NULL AS OpDtSituaca,
# MAGIC 	ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC 	ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC 	ROUND(A.VL_SDOCONT, 2) AS OpVlSdoLiq,
# MAGIC 	ROUND(A.VL_SDOCONT, 2) AS OpVlSdoOnBook,
# MAGIC 	0 AS OpVlSdoOffBook,
# MAGIC 	0 AS OpInConv,
# MAGIC 	NULL AS OpCdConv,
# MAGIC 	'' AS OpDsConv,
# MAGIC 	CASE WHEN A.DT_PREJUIZ IS NOT NULL THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- DATE_FORMAT(A.DT_PREJUIZ, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC 	TO_DATE(A.DT_PREJUIZ) AS OpDtPreju,
# MAGIC   --
# MAGIC 	CASE WHEN A.DT_PREJUIZ IS NOT NULL THEN ROUND(J.OpVlSdoLiq, 2) ELSE 0.00 END AS OpVlEnvPreju,
# MAGIC 	CASE WHEN A.DT_PREJUIZ IS NOT NULL THEN ROUND(A.VL_SDOCONT, 2) ELSE 0.00 END AS OpVlPrejuAtu,
# MAGIC 	0 AS OpTxJrsEfeOrig,
# MAGIC 	0 AS OpTxJrsEfe,
# MAGIC 	0 AS OpTxDelCre,
# MAGIC 	B.TX_JUROTAX / 100 AS OpTxJrsAno,
# MAGIC 	CASE WHEN A.DT_PREJUIZ IS NOT NULL THEN 501 ELSE NULL END AS OpCdClasCon,
# MAGIC 	C.CD_INDEXAD AS OpCdIndex,
# MAGIC 	CAST(J.OpInBndu AS BOOLEAN) AS OpInBndu,
# MAGIC 	FALSE AS OpInFidc,
# MAGIC 	'CV' AS OpCdSeg,
# MAGIC 	0 AS OpCdLin,
# MAGIC 	'' AS OpDsLin,
# MAGIC 	'CV' AS OpCdSegLin,
# MAGIC 	'' AS OpDsSegLinMotivo,
# MAGIC 	C.CD_PRODUTO AS OpCdPro,
# MAGIC 	D.DS_PRODUTO AS OpNmPro,
# MAGIC 	'' AS OpNmPro_AB,
# MAGIC 	'' AS OpCdModPro,
# MAGIC 	FALSE AS OpInBndes,
# MAGIC 	'' AS OpDsRecebiveis,
# MAGIC 	FALSE AS OpInSubst,
# MAGIC 	FALSE AS OpInOrig,
# MAGIC 	'' AS OpNrContPri,
# MAGIC 	'' AS OpCdRatTx,
# MAGIC 	'' AS OpCdCategoria,
# MAGIC 	'' AS OpDsCategoria,
# MAGIC 	'' AS OpDsPecaBem,
# MAGIC 	0 AS OpTxJrsPerman,
# MAGIC 	NULL AS OpInCobPerman,
# MAGIC 	'' AS OpCdCondOpe,
# MAGIC 	'' AS OpDsPlano,
# MAGIC 	0 AS OpTxJrsCar,
# MAGIC 	'' AS OpDsIndexCar,
# MAGIC 	'' AS OpDsIndiceCar,
# MAGIC 	0 AS OpPcIndiceCar,
# MAGIC 	NULL AS OpQtPrzCarDias,
# MAGIC 	NULL AS OpDtVencCar,
# MAGIC 	NULL AS BfDtFatur,
# MAGIC 	'' AS BfNrDuplicata,
# MAGIC 	'' AS BfNrNf,
# MAGIC 	'' AS BfNrChassis,
# MAGIC 	'' AS BfNrSerie,
# MAGIC 	'' AS BfDsPri,
# MAGIC 	'' AS BfTpPri,
# MAGIC 	'CV' AS BfCdSeg,
# MAGIC 	'IVECO' AS BfNmMarca,
# MAGIC 	F.CD_ATIVIDA AS BfCdAtvUti,
# MAGIC 	H.DS_ATIVIDA AS BfDsAtvUti,
# MAGIC 	H.NM_NUMIBGE AS BfCdCnaeUti,
# MAGIC 	NULL AS BfDtEntrega,
# MAGIC 	A.CD_CODICLI AS PpCdView,
# MAGIC 	NULL AS PpCdAb,
# MAGIC 	NULL AS PpCdAbMatriz,
# MAGIC 	LPAD(CAST(REGEXP_REPLACE(F.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0') AS PpNrCpfCnpj,
# MAGIC 	CASE 
# MAGIC 		WHEN I.TP_PESSOA = 'J' THEN CONCAT('000000', SUBSTR(LPAD(CAST(REGEXP_REPLACE(F.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC 		ELSE LPAD(CAST(REGEXP_REPLACE(F.NM_CGCECPF, '[^0-9]', '') AS BIGINT), 14, '0')
# MAGIC 	END AS PpNrCpfCnpjBase,
# MAGIC 	I.TP_PESSOA AS PpCdTpPes,
# MAGIC 	F.NO_NOMEPES AS PpNm,
# MAGIC 	H.CD_ATIVIDA AS PpCdAtv,
# MAGIC 	H.DS_ATIVIDA AS PpDsAtv,
# MAGIC 	H.NM_NUMIBGE AS PpCdCnae,
# MAGIC 	'Outros' AS PsTpFluxo,
# MAGIC 	'' AS PsNmCulPriRec,
# MAGIC 	NULL AS ScDt,
# MAGIC 	'' AS ScNmModCnh,
# MAGIC 	0 AS ScQtPtCnh,
# MAGIC 	'' AS ScCdRatCnh,
# MAGIC 	'' AS ScCdRatIni,
# MAGIC 	LPAD(CAST(REGEXP_REPLACE(G.NM_CGCUNVE, '[^0-9]', '') AS BIGINT), 14, '0') AS RvNrCnpj,
# MAGIC 	CONCAT('000000', SUBSTR(LPAD(CAST(REGEXP_REPLACE(G.NM_CGCUNVE, '[^0-9]', '') AS BIGINT), 14, '0'), 1, 8)) AS RvNrCnpjBase,
# MAGIC 	NULL AS RvInFundo,
# MAGIC 	NULL AS RvInPur,
# MAGIC 	'' AS RvNrCtrLim,
# MAGIC 	'' AS RvCdEmpFat,
# MAGIC 	0 AS OpVlSdoBruto
# MAGIC FROM qg_orion.ORN_CG_CONTR AS A
# MAGIC 	LEFT JOIN qg_orion.ORN_CG_BOLET AS B ON (A.NM_CONTRAT = B.NM_CONTRAT AND A.NM_LIBERAC = B.NM_LIBERAC)
# MAGIC 	LEFT JOIN qg_orion.ORN_CG_BORDE AS C ON (A.NM_CONTRAT = C.NM_CONTRAT AND A.NM_LIBERAC = C.NM_LIBERAC)
# MAGIC 	LEFT JOIN qg_orion.ORN_TG_PRODU AS D ON (C.CD_PRODUTO = D.CD_PRODUTO)
# MAGIC 	--LEFT JOIN qg_orion.ORN_CG_BENFI AS E ON (A.NM_CONTRAT = E.NM_CONTRAT AND A.NM_LIBERAC = E.NM_LIBERAC) -- RL Não utilizado em nenhum campo e estava gerando duplicatas de dados idênticos
# MAGIC 	LEFT JOIN qg_orion.ORN_CG_CLIEN AS F ON (A.CD_CODICLI = F.CD_CODICLI)
# MAGIC 	LEFT JOIN qg_orion.ORN_TG_UNIVE AS G ON (A.CD_REVENDE = G.CD_CODIGUV)
# MAGIC 	LEFT JOIN qg_orion.ORN_TG_ATIVI AS H ON (F.CD_ATIVIDA = H.CD_ATIVIDA)
# MAGIC 	LEFT JOIN wk_fins_cert.fs_latam.risk_tipo_pessoa_orion AS I ON (A.CD_CODICLI = I.CD_CODICLI)
# MAGIC 	LEFT JOIN wk_fins_cert.fs_latam.dtm_saldo_inicial_orion AS J ON (A.NM_CONTRAT = J.OpNrCtr AND A.NM_LIBERAC = J.OpNrLib)
# MAGIC WHERE A.CD_CARTEIRA IN (1, 2)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 9

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_9
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_9 AS
# MAGIC SELECT
# MAGIC 	'09' AS OpBlocoOrigem,
# MAGIC 	'WHOLESALE' AS OpDsBase,
# MAGIC 	'WHOLESALE' AS OpDsCarteira,
# MAGIC 	'VW' AS OpCdSisOrig,
# MAGIC 	'' AS OpDsLegado,
# MAGIC 	COALESCE(TRY_CAST(TRY_CAST(TRIM(A.NM_SOLCRED) AS BIGINT) AS STRING), SPLIT(TRIM(A.NM_SOLCRED), '.')[0]) AS OpNr,
# MAGIC 	A.NM_SOLCRED AS OpNrSub,
# MAGIC 	A.NM_CONTRAT AS OpNrCtr,
# MAGIC 	A.NM_LIBERAC AS OpNrLib,
# MAGIC 	CONCAT(A.NM_CONTRAT, '/', A.NM_LIBERAC) AS OpNrContLib,
# MAGIC 	'' AS OpNrContLib_AB,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- DATE_FORMAT(A.DT_EMISSAO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC 	-- DATE_FORMAT(A.DT_CADASTR, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC 	-- DATE_FORMAT(A.DT_MAISVEN, 'yyyy-MM-dd') AS OpDtMaisVen,
# MAGIC 	-- DATE_FORMAT(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC 	-- DATE_FORMAT(A.DT_ULTVENC, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC 	TO_DATE(A.DT_EMISSAO) AS OpDtEmiCtr,
# MAGIC 	TO_DATE(A.DT_CADASTR) AS OpDtCtr,
# MAGIC 	TO_DATE(A.DT_MAISVEN) AS OpDtMaisVen,
# MAGIC 	TO_DATE(A.DT_ULTVENC) AS OpDtUltVencOrig,
# MAGIC 	TO_DATE(A.DT_ULTVENC) AS OpDtUltVenc,
# MAGIC   --
# MAGIC 	CASE WHEN REGEXP_REPLACE(A.TP_SITUACA, '\\s+', '') = 'L' THEN 'LIQ'
# MAGIC 		 WHEN A.DT_PREJUIZ IS NOT NULL THEN 'ABE'
# MAGIC 		 ELSE 'MIG'
# MAGIC 	END AS OpDsSituaca,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- DATE_FORMAT(A.DT_SITUACA, 'yyyy-MM-dd') AS OpDtSituaca,
# MAGIC 	TO_DATE(A.DT_SITUACA) AS OpDtSituaca,
# MAGIC 	--
# MAGIC 	ROUND(A.VL_LIBERAD, 2) AS OpVlLib,
# MAGIC 	ROUND(A.VL_PRINCIP, 2) AS OpVlPri,
# MAGIC 	ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoLiq,
# MAGIC 	ROUND(A.VL_SDATLIQ, 2) AS OpVlSdoOnBook,
# MAGIC 	0 AS OpVlSdoOffBook,
# MAGIC 	0 AS OpInConv,
# MAGIC 	NULL AS OpCdConv,
# MAGIC 	'BANCO CNH' AS OpDsConv,
# MAGIC 	CASE WHEN A.CD_CLASCON IN (501, 515) THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- DATE_FORMAT(A.DT_PREJUIZ, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC 	TO_DATE(A.DT_PREJUIZ) AS OpDtPreju,
# MAGIC 	--
# MAGIC 	ROUND(A.VL_PREJUIZ, 2) AS OpVlEnvPreju,
# MAGIC 	CASE WHEN A.CD_CLASCON IN (501, 515) THEN ROUND(A.VL_SDATLIQ, 2) ELSE 0 END AS OpVlPrejuAtu,
# MAGIC 	A.TX_EFEJURO / 100 AS OpTxJrsEfeOrig,
# MAGIC 	A.TX_EFEJURO / 100 AS OpTxJrsEfe,
# MAGIC 	NULL AS OpTxDelCre,
# MAGIC 	NULL AS OpTxJrsAno,
# MAGIC 	A.CD_CLASCON AS OpCdClasCon,
# MAGIC 	A.CD_INDEXAD AS OpCdIndex,
# MAGIC 	CASE WHEN A.CD_CLASCON = 600 THEN TRUE ELSE FALSE END  AS OpInBndu,
# MAGIC 	CASE WHEN A.CD_CLASCON = 550 THEN TRUE ELSE FALSE END AS OpInFidc,
# MAGIC 	'WS' AS OpCdSeg,
# MAGIC 	NULL AS OpCdLin,
# MAGIC 	'' AS OpDsLin,
# MAGIC 	'WS' AS OpCdSegLin,
# MAGIC 	'Linha' AS OpDsSegLinMotivo,
# MAGIC 	A.CD_PRODUTO AS OpCdPro,
# MAGIC 	C.DS_PRODUTO AS OpNmPro,
# MAGIC 	'' AS OpNmPro_AB,
# MAGIC 	'' AS OpCdModPro,
# MAGIC 	FALSE AS OpInBndes,
# MAGIC 	'' AS OpDsRecebiveis,
# MAGIC 	FALSE AS OpInSubst,
# MAGIC 	FALSE AS OpInOrig,
# MAGIC 	A.NM_CONTPRI AS OpNrContPri,
# MAGIC 	'' AS OpCdRatTx,
# MAGIC 	'' AS OpCdCategoria,
# MAGIC 	'' AS OpDsCategoria,
# MAGIC 	'' AS OpDsPecaBem,
# MAGIC 	NULL AS OpTxJrsPerman,
# MAGIC 	NULL AS OpInCobPerman,
# MAGIC 	'' AS OpCdCondOpe,
# MAGIC 	'' AS OpDsPlano,
# MAGIC 	NULL AS OpTxJrsCar,
# MAGIC 	'' AS OpDsIndexCar,
# MAGIC 	'' AS OpDsIndiceCar,
# MAGIC 	NULL AS OpPcIndiceCar,
# MAGIC 	NULL AS OpQtPrzCarDias,
# MAGIC 	NULL AS OpDtVencCar,
# MAGIC 	NULL AS BfDtFatur,
# MAGIC 	'' AS BfNrDuplicata,
# MAGIC 	'' AS BfNrNf,
# MAGIC 	'' AS BfNrChassis,
# MAGIC 	'' AS BfNrSerie,
# MAGIC 	'' AS BfDsPri,
# MAGIC 	'' AS BfTpPri,
# MAGIC 	'WS' AS BfCdSeg,
# MAGIC 	'Wholesale' AS BfNmMarca,
# MAGIC 	NULL AS BfCdAtvUti,
# MAGIC 	'' AS BfDsAtvUti,
# MAGIC 	'' AS BfCdCnaeUti,
# MAGIC 	NULL AS BfDtEntrega,
# MAGIC 	A.CD_CODICLI AS PpCdView,
# MAGIC 	NULL AS PpCdAb,
# MAGIC 	NULL AS PpCdAbMatriz,
# MAGIC 	LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0') AS PpNrCpfCnpj,
# MAGIC 	CASE WHEN B.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC 		 ELSE LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0')
# MAGIC 	END AS PpNrCpfCnpjBase,
# MAGIC 	B.TP_TPESSOA AS PpCdTpPes,
# MAGIC 	B.NO_NOMEPES AS PpNm,
# MAGIC 	B.CD_ATIVIDA AS PpCdAtv,
# MAGIC 	H.DS_ATIVIDA AS PpDsAtv,
# MAGIC 	H.NM_NUMIBGE AS PpCdCnae,
# MAGIC 	'' AS PsTpFluxo,
# MAGIC 	'' AS PsNmCulPriRec,
# MAGIC 	NULL AS ScDt,
# MAGIC 	'Wholesale' AS ScNmModCnh,
# MAGIC 	NULL AS ScQtPtCnh,
# MAGIC 	REGEXP_REPLACE(F.DS_RATADEQ, '\\s+', '') AS ScCdRatCnh,
# MAGIC 	REGEXP_REPLACE(F.DS_RATADEQ, '\\s+', '') AS ScCdRatIni,
# MAGIC 	LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0') AS RvNrCnpj,
# MAGIC 	CASE WHEN B.TP_TPESSOA = 'J' THEN CONCAT('000000', SUBSTRING(LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0'), 1, 8))
# MAGIC 		 ELSE LPAD(CAST(REGEXP_REPLACE(B.NM_CGCECPF, '[./-]', '') AS BIGINT), 14, '0')
# MAGIC 	END AS RvNrCnpjBase,
# MAGIC 	NULL AS RvInFundo,
# MAGIC 	NULL AS RvInPur,
# MAGIC 	'' AS RvNrCtrLim,
# MAGIC 	'' AS RvCdEmpFat,
# MAGIC 	0 AS OpVlSdoBruto
# MAGIC FROM qg_floor.CG_CONTR AS A
# MAGIC 	LEFT JOIN qg_floor.CG_CLIEN AS B ON (A.CD_CODICLI = B.CD_CODICLI)
# MAGIC 	LEFT JOIN qg_floor.TG_PRODU AS C ON (A.CD_PRODUTO = C.CD_PRODUTO)
# MAGIC 	LEFT JOIN qg_floor.CG_SLCRE AS F ON (A.NM_SOLCRED = F.NM_SOLCRED)
# MAGIC 	LEFT JOIN qg_view.TG_ATIVI AS H ON (B.CD_ATIVIDA = H.CD_ATIVIDA AND H.NM_LIGCONT IS NOT NULL)

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 10

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_10
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_10 AS
# MAGIC SELECT
# MAGIC 	'10' AS OpBlocoOrigem,
# MAGIC 	'WHOLESALE' AS OpDsBase,
# MAGIC 	'WHOLESALE' AS OpDsCarteira,
# MAGIC 	'COR' AS OpCdSisOrig,
# MAGIC 	'' AS OpDsLegado,
# MAGIC 	COALESCE(TRY_CAST(TRY_CAST(TRIM(A.NROOPERACAO) AS BIGINT) AS STRING), SPLIT(TRIM(A.NROOPERACAO),'.')[0]) AS OpNr,
# MAGIC 	A.NROPROPOSTA AS OpNrSub,
# MAGIC 	CASE WHEN LENGTH(A.NROCONTRATO) = 14 THEN A.NROCONTRATO
# MAGIC 		 ELSE LPAD(A.NROCONTRATO, 14, '0')
# MAGIC 	END AS OpNrCtr,
# MAGIC 	'' AS OpNrLib,
# MAGIC 	CASE WHEN LENGTH(A.NROCONTRATO) = 14 THEN A.NROCONTRATO
# MAGIC 		 ELSE LPAD(A.NROCONTRATO, 14, '0')
# MAGIC 	END AS OpNrContLib,
# MAGIC 	A.NROCONTRATO AS OpNrContLib_AB,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- date_format(COALESCE(R.DATAINICIOORIGINAL, A.DATINICIO), 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC 	-- date_format(A.DATINICIO, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC 	TO_DATE(COALESCE(R.DATAINICIOORIGINAL, A.DATINICIO)) AS OpDtEmiCtr,
# MAGIC 	TO_DATE(A.DATINICIO) AS OpDtCtr,
# MAGIC 	NULL AS OpDtMaisVen,
# MAGIC 	-- date_format(COALESCE(R.DATAVENCTOORIGINAL, Z.DATVENCTO), 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC 	-- date_format(A.DATVENCTO, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC 	TO_DATE(COALESCE(R.DATAVENCTOORIGINAL, Z.DATVENCTO)) AS OpDtUltVencOrig,
# MAGIC 	TO_DATE(A.DATVENCTO) AS OpDtUltVenc,
# MAGIC 	CASE WHEN A.STATUS IN ('L', 'R') THEN 'LIQ'
# MAGIC 		 ELSE 'ABE'
# MAGIC 	END AS OpDsSituaca,
# MAGIC 	-- date_format(A.DATSTATUS, 'yyyy-MM-dd') AS OpDtSituaca,
# MAGIC 	TO_DATE(A.DATSTATUS) AS OpDtSituaca,
# MAGIC 	--
# MAGIC 	A.VLRPRINCIPAL AS OpVlLib,
# MAGIC 	A.VLRPRINCIPAL AS OpVlPri,
# MAGIC 	F.SALDO_OPERACAO AS OpVlSdoLiq,
# MAGIC 	F.SALDO_OPERACAO AS OpVlSdoOnBook,
# MAGIC 	0 AS OpVlSdoOffBook,
# MAGIC 	NULL AS OpInConv,
# MAGIC 	NULL AS OpCdConv,
# MAGIC 	'BANCO CNH' AS OpDsConv,
# MAGIC 	--
# MAGIC   -- substituindo DATE_FORMAT por TO_DATE	
# MAGIC 	-- CASE WHEN date_format(A.DATPREJUIZO, 'yyyy-MM-dd') IS NOT NULL THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC 	-- date_format(A.DATPREJUIZO, 'yyyy-MM-dd') AS OpDtPreju,
# MAGIC 	CASE WHEN TO_DATE(A.DATPREJUIZO) IS NOT NULL THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC 	TO_DATE(A.DATPREJUIZO) AS OpDtPreju,
# MAGIC 	--
# MAGIC 	V.SDOPREJUIZO AS OpVlEnvPreju,
# MAGIC 	V.SDOPREJUIZO AS OpVlPrejuAtu,
# MAGIC 	A.TAXAJUROS / 100 AS OpTxJrsEfeOrig,
# MAGIC 	CASE WHEN S.TAXA / 100 IS NOT NULL THEN S.TAXA / 100
# MAGIC 		 ELSE A.TAXAJUROS / 100
# MAGIC 	END AS OpTxJrsEfe,
# MAGIC 	NULL AS OpTxDelCre,
# MAGIC 	A.TAXAEFETIVA / 100 AS OpTxJrsAno,
# MAGIC 	CASE WHEN A.SITUACAO = 'P' THEN 501
# MAGIC 		 ELSE NULL
# MAGIC 	END AS OpCdClasCon,
# MAGIC 	CASE WHEN A.TIPJUROS = 'PRE' THEN 1
# MAGIC 		 ELSE NULL
# MAGIC 	END AS OpCdIndex,
# MAGIC 	FALSE AS OpInBndu,
# MAGIC 	FALSE AS OpInFidc,
# MAGIC 	'WS' AS OpCdSeg,
# MAGIC 	NULL AS OpCdLin,
# MAGIC 	CASE WHEN D.CODGARANTIA IS NOT NULL AND D.CODGARANTIA != '' THEN D.CODGARANTIA
# MAGIC 		 WHEN A.TIPOOPERACAO = 'I' THEN 'IOF'
# MAGIC 		 WHEN A.TIPOOPERACAO = 'A' THEN 'IOF ADICIONAL'
# MAGIC 		 WHEN A.TIPOOPERACAO = 'M' THEN 'IOF FABRICA'
# MAGIC 	END AS OpDsLin,
# MAGIC 	'WS' AS OpCdSegLin,
# MAGIC 	'Linha' AS OpDsSegLinMotivo,
# MAGIC 	A.CODPRODUTO AS OpCdPro,
# MAGIC 	B.DESPRODUTO AS OpNmPro,
# MAGIC 	'' AS OpNmPro_AB,
# MAGIC 	A.CODMODALIDADENCR AS OpCdModPro,
# MAGIC 	FALSE AS OpInBndes,
# MAGIC 	'' AS OpDsRecebiveis,
# MAGIC 	FALSE AS OpInSubst,
# MAGIC 	FALSE AS OpInOrig,
# MAGIC 	'' AS OpNrContPri,
# MAGIC 	A.RATING_FP AS OpCdRatTx,
# MAGIC 	D.CODCATEGORIA AS OpCdCategoria,
# MAGIC 	CASE WHEN A.CODPRODUTO = 3 THEN 'USADOS'
# MAGIC 		 WHEN D.CODCATEGORIA = '01' THEN 'MAQUINAS'
# MAGIC 		 WHEN D.CODCATEGORIA = '02' THEN 'PEÇAS'
# MAGIC 		 WHEN D.CODCATEGORIA = '03' THEN 'USADOS'
# MAGIC 		 WHEN D.CODCATEGORIA = '04' THEN 'PT'
# MAGIC 	END AS OpDsCategoria,
# MAGIC 	D.CODGARANTIA AS OpDsPecaBem,
# MAGIC 	A.TAXAPERMAN / 100 AS OpTxJrsPerman,
# MAGIC 	CASE WHEN A.COBPERMAN = 'S' THEN TRUE ELSE FALSE END AS OpInCobPerman,
# MAGIC 	J.CONDICAOOPERACIONAL AS OpCdCondOpe,
# MAGIC 	K.DESPLANOCONDICOES AS OpDsPlano,
# MAGIC 	N.TXACARENCIA / 100 AS OpTxJrsCar,
# MAGIC 	N.TIPJUROSCARENCIA AS OpDsIndexCar,
# MAGIC 	N.CODINDICECARENCIA AS OpDsIndiceCar,
# MAGIC 	N.PERCINDICECARENCIA AS OpPcIndiceCar,
# MAGIC 	N.PRZCARENCIA AS OpQtPrzCarDias,
# MAGIC 	--
# MAGIC 	-- substituindo DATE_FORMAT por TO_DATE
# MAGIC 	-- date_format(X.DATVENCTO, 'yyyy-MM-dd') AS OpDtVencCar,
# MAGIC 	-- date_format(D.NF_DATEMISSAO, 'yyyy-MM-dd') AS BfDtFatur,
# MAGIC 	TO_DATE(X.DATVENCTO) AS OpDtVencCar,
# MAGIC 	TO_DATE(D.NF_DATEMISSAO) AS BfDtFatur,
# MAGIC 	--
# MAGIC 	J.NRODUPLICATA AS BfNrDuplicata,
# MAGIC 	D.NF_NRO AS BfNrNf,
# MAGIC 	D.NROCHASSI AS BfNrChassis,
# MAGIC 	D.NROSERIE AS BfNrSerie,
# MAGIC 	D.DESGARANTIA AS BfDsPri,
# MAGIC 	CASE WHEN D.CODCATEGORIA = '02' THEN 'PEÇAS'
# MAGIC 		 ELSE Q.DESCRICAO
# MAGIC 	END AS BfTpPri,
# MAGIC 	L.DESCRICAO AS BfCdSeg,
# MAGIC 	O.NOME_MARCA AS BfNmMarca,
# MAGIC 	NULL AS BfCdAtvUti,
# MAGIC 	'' AS BfDsAtvUti,
# MAGIC 	'' AS BfCdCnaeUti,
# MAGIC 	NULL AS BfDtEntrega,
# MAGIC 	NULL AS PpCdView,
# MAGIC 	CAST(E.CODCLIENTE AS BIGINT) AS PpCdAb,
# MAGIC 	CAST(T.CODCLIENTE AS BIGINT) AS PpCdAbMatriz,
# MAGIC 	A.CNPJCPF AS PpNrCpfCnpj,
# MAGIC 	CASE WHEN E.TIPOPESSOA = 'J' THEN CONCAT('000000', SUBSTRING(A.CNPJCPF, 1, 8))
# MAGIC 		 ELSE A.CNPJCPF
# MAGIC 	END AS PpNrCpfCnpjBase,
# MAGIC 	E.TIPOPESSOA AS PpCdTpPes,
# MAGIC 	E.NOMERAZAO AS PpNm,
# MAGIC 	NULL AS PpCdAtv,
# MAGIC 	'' AS PpDsAtv,
# MAGIC 	'' AS PpCdCnae,
# MAGIC 	'' AS PsTpFluxo,
# MAGIC 	'' AS PsNmCulPriRec,
# MAGIC 	NULL AS ScDt,
# MAGIC 	'Wholesale' AS ScNmModCnh,
# MAGIC 	NULL AS ScQtPtCnh,
# MAGIC 	I.DESCRICAO AS ScCdRatCnh,
# MAGIC 	I.DESCRICAO AS ScCdRatIni,
# MAGIC 	A.CNPJCPF AS RvNrCnpj,
# MAGIC 	CONCAT('000000', SUBSTRING(A.CNPJCPF, 1, 8)) AS RvNrCnpjBase,
# MAGIC 	CASE WHEN A.UTILIZA_FUNDO = 'S' THEN TRUE ELSE FALSE END AS RvInFundo,
# MAGIC 	CASE WHEN A.PUR = 'S' THEN TRUE ELSE FALSE END AS RvInPur,
# MAGIC 	J.NROLIMITE AS RvNrCtrLim,
# MAGIC 	U.CODEMPRESA AS RvCdEmpFat,
# MAGIC 	0 AS OpVlSdoBruto
# MAGIC FROM DB2 AS Z
# MAGIC INNER JOIN qg_ab_floorplan.OPERACOES AS A 
# MAGIC 	ON Z.NROCONTRATO = A.NROCONTRATO AND Z.NROOPERACAO = A.NROOPERACAO
# MAGIC LEFT JOIN qg_ab_floorplan.PRODUTOS AS B 
# MAGIC 	ON A.CODPRODUTO = B.CODPRODUTO
# MAGIC LEFT JOIN qg_ab_floorplan.GARANTIAS AS D 
# MAGIC 	ON A.NROOPERACAO = D.NROOPERACAO AND D.SEQGARANTIA = 1
# MAGIC LEFT JOIN qg_ab_analisecredito.PROPONENTE AS E 
# MAGIC 	ON A.CNPJCPF = E.CPFCNPJ
# MAGIC LEFT JOIN qg_ab_taxamedia.OPERACOES_INTEGRACAO AS F 
# MAGIC --
# MAGIC -- substituindo DATE_FORMAT por TO_DATE
# MAGIC --	ON A.NROCONTRATO = F.NUMOPERACAO AND date_format(F.DATA_BASE, 'yyyy-MM-dd') = DATE_FORMAT(current_date(), 'yyyy-MM-dd')
# MAGIC 	ON A.NROCONTRATO = F.NUMOPERACAO AND TO_DATE(F.DATA_BASE) = '${data_congelamento}'
# MAGIC --
# MAGIC LEFT JOIN qg_ab_infobanc.ORIGEMNEGOCIO AS G 
# MAGIC 	ON A.CNPJCPF = G.CNPJORIGEMNEGOCIO
# MAGIC LEFT JOIN qg_ab_infobanc.ORIGEMNEGOCIO AS H 
# MAGIC 	ON G.CNPJMATRIZ = H.CNPJORIGEMNEGOCIO
# MAGIC LEFT JOIN qg_ab_infobanc.ORIGEMNEGOCIO_QUALIFICACAO AS I 
# MAGIC 	ON H.CODQUALIFICACAO = I.CODIGO
# MAGIC LEFT JOIN qg_ab_floorplan.PROPOSTAS AS J 
# MAGIC 	ON A.NROPROPOSTA = J.NROPROPOSTA
# MAGIC LEFT JOIN qg_ab_floorplan.PLANOS_CONDICOES AS K 
# MAGIC 	ON J.CODPLANO = K.CODPLANO AND J.CODPLANOCONDICOESCAR = K.CODPLANOCONDICOES
# MAGIC LEFT JOIN qg_ab_infobanc.SEGMENTOS AS L 
# MAGIC 	ON D.CODSEGMENTO = L.CODIGO
# MAGIC LEFT JOIN qg_ab_floorplan.IMPORTACAO_FP_PROPOSTAS AS N 
# MAGIC 	ON A.NROPROPOSTA = N.NROPROPOSTA
# MAGIC LEFT JOIN qg_ab_infobanc.MARCAS_EQUIPAMENTOS AS O 
# MAGIC 	ON D.CODMARCA = O.CODMARCA
# MAGIC LEFT JOIN qg_ab_infobanc.MODELOS_EQUIPAMENTOS AS P 
# MAGIC 	ON D.CODMODELO = P.CODMODELO
# MAGIC LEFT JOIN qg_ab_infobanc.GRUPOS_EQUIPAMENTOS AS Q 
# MAGIC 	ON P.CODGRUPO_EQUIPAMENTO = Q.CODIGO
# MAGIC LEFT JOIN qg_ab_floorplan.PROPOSTAS_MIGRADAS AS R 
# MAGIC 	ON A.NROPROPOSTA = R.NROPROPOSTA
# MAGIC LEFT JOIN TAXAS_OPERACAO_EXT AS S 
# MAGIC 	ON A.NROOPERACAO = S.NROOPERACAO
# MAGIC LEFT JOIN qg_ab_analisecredito.PROPONENTE AS T 
# MAGIC 	ON H.CNPJMATRIZ = T.CPFCNPJ
# MAGIC LEFT JOIN qg_ab_floorplan.PROPOSTAS AS U 
# MAGIC 	ON A.NROPROPOSTA = U.NROPROPOSTA
# MAGIC LEFT JOIN qg_ab_floorplan.SALDOS_PREJUIZO AS V 
# MAGIC 	ON A.NROOPERACAO = V.NROOPERACAO
# MAGIC LEFT JOIN qg_ab_floorplan.PARCELAS AS X 
# MAGIC 	ON A.NROOPERACAO = X.NROOPERACAO AND X.TIPPARCELA = 'C'

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Parte 11

# COMMAND ----------

# DBTITLE 1,CONTLIB_TEMP_11
# MAGIC %sql 
# MAGIC CREATE OR REPLACE TEMP VIEW CONTLIB_TEMP_11 AS
# MAGIC SELECT
# MAGIC     '11' AS OpBlocoOrigem,
# MAGIC     'RETAIL ON' AS OpDsBase,
# MAGIC     'RETAIL' AS OpDsCarteira,
# MAGIC     CASE WHEN B.OpCdSisOrig != '' THEN B.OpCdSisOrig ELSE 'COR' END AS OpCdSisOrig,
# MAGIC     '' AS OpDsLegado,
# MAGIC     COALESCE(CAST(TRY_CAST(A.NUMCTR AS DECIMAL(10,0)) AS STRING), SPLIT(A.NUMCTR, '_')[0])  AS OpNr,
# MAGIC     NULL AS OpNrSub,
# MAGIC     CASE 
# MAGIC         WHEN LENGTH(A.NUMCTR) = 14 THEN A.NUMCTR
# MAGIC         ELSE CONCAT(SUBSTR('00000000000000', 1, 14 - LENGTH(A.NUMCTR)), A.NUMCTR)
# MAGIC     END AS OpNrCtr,
# MAGIC     '' AS OpNrLib,
# MAGIC     CASE 
# MAGIC         WHEN LENGTH(A.NUMCTR) = 14 THEN A.NUMCTR
# MAGIC         ELSE CONCAT(SUBSTR('00000000000000', 1, 14 - LENGTH(A.NUMCTR)), A.NUMCTR)
# MAGIC     END AS OpNrContLib,
# MAGIC     A.NUMCTR AS OpNrContLib_AB,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DATACADASTRO, 'yyyy-MM-dd') AS OpDtEmiCtr,
# MAGIC     -- date_format(A.DATAINICIO, 'yyyy-MM-dd') AS OpDtCtr,
# MAGIC     TO_DATE(A.DATACADASTRO) AS OpDtEmiCtr,
# MAGIC     TO_DATE(A.DATAINICIO) AS OpDtCtr,
# MAGIC     NULL AS OpDtMaisVen,
# MAGIC     -- date_format(A.DATAVENCIMENTO, 'yyyy-MM-dd') AS OpDtUltVencOrig,
# MAGIC     -- date_format(A.DATAVENCIMENTO, 'yyyy-MM-dd') AS OpDtUltVenc,
# MAGIC     TO_DATE(A.DATAVENCIMENTO) AS OpDtUltVencOrig,
# MAGIC     TO_DATE(A.DATAVENCIMENTO) AS OpDtUltVenc,
# MAGIC     --
# MAGIC     CASE 
# MAGIC         WHEN TRIM(A.STATUS) IN ('LIQUIDADO', 'BAIXADO') THEN 'LIQ'
# MAGIC         WHEN TRIM(A.STATUS) = 'ESTORNADO' THEN 'EST'
# MAGIC         WHEN TRIM(A.STATUS) = 'CANCELADO' THEN 'CAN'
# MAGIC         ELSE 'ABE'
# MAGIC     END AS OpDsSituaca,
# MAGIC     --
# MAGIC     -- substituindo DATE_FORMAT por TO_DATE
# MAGIC     -- date_format(A.DATASTATUS, 'yyyy-MM-dd') AS OpDtSituaca,
# MAGIC     TO_DATE(A.DATASTATUS) AS OpDtSituaca,
# MAGIC     --
# MAGIC     ROUND(A.VLRLIQUIDO, 2) AS OpVlLib,
# MAGIC     ROUND(A.VLRFINANCIADO, 2) AS OpVlPri,
# MAGIC     CASE 
# MAGIC         WHEN TRIM(A.STATUS) IN ('LIQUIDADO', 'BAIXADO', 'ESTORNADO') THEN 0.00
# MAGIC         ELSE COALESCE(F.SALDO_OPERACAO, 0.00)
# MAGIC     END AS OpVlSdoLiq,
# MAGIC     CASE 
# MAGIC         WHEN TRIM(A.STATUS) IN ('LIQUIDADO', 'BAIXADO', 'ESTORNADO') THEN 0.00
# MAGIC         ELSE COALESCE(F.SALDO_OPERACAO, 0.00)
# MAGIC     END AS OpVlSdoOnBook,
# MAGIC     0 AS OpVlSdoOffBook,
# MAGIC     0 AS OpInConv,
# MAGIC     NULL AS OpCdConv,
# MAGIC     'BANCO CNH' AS OpDsConv,
# MAGIC     CASE WHEN A.INDTRANSFPREJ = 'S' THEN TRUE ELSE FALSE END AS OpInPreju,
# MAGIC     NULL AS OpDtPreju,
# MAGIC     NULL AS OpVlEnvPreju,
# MAGIC     ROUND(O.SALDO_PREJUIZO, 2) AS OpVlPrejuAtu,
# MAGIC     (A.PERCJUROS / 12) / 100 AS OpTxJrsEfeOrig,
# MAGIC     (A.PERCJUROS / 12) / 100 AS OpTxJrsEfe,
# MAGIC     0 AS OpTxDelCre,
# MAGIC     A.PERCJUROS / 100 AS OpTxJrsAno,
# MAGIC     NULL AS OpCdClasCon,
# MAGIC     CASE WHEN A.INDTIPJUROS = 'PRE' THEN 1 ELSE NULL END AS OpCdIndex,
# MAGIC     FALSE AS OpInBndu,
# MAGIC     FALSE AS OpInFidc,
# MAGIC     CASE WHEN OpDsBase = 'IVECO' THEN 'CV' ELSE B.OpCdSeg END AS OpCdSeg,
# MAGIC     B.OpCdLin AS OpCdLin,
# MAGIC     B.OpDsLin AS OpDsLin,
# MAGIC     B.OpCdSegLin AS OpCdSegLin,
# MAGIC     B.OpDsSegLinMotivo AS OpDsSegLinMotivo,
# MAGIC     NULL AS OpCdPro,
# MAGIC     E.NOME AS OpNmPro,
# MAGIC     E.NOME AS OpNmPro_AB,
# MAGIC     E.CODMODALIDADENCR AS OpCdModPro,
# MAGIC     FALSE AS OpInBndes,
# MAGIC     '' AS OpDsRecebiveis,
# MAGIC     CASE WHEN B.OpInSubst = 1 THEN TRUE ELSE FALSE END AS OpInSubst,
# MAGIC     CASE WHEN B.OpNr > 0 THEN TRUE ELSE FALSE END AS OpInOrig,
# MAGIC     '' AS OpNrContPri,
# MAGIC     '' AS OpCdRatTx,
# MAGIC     '' AS OpCdCategoria,
# MAGIC     '' AS OpDsCategoria,
# MAGIC     '' AS OpDsPecaBem,
# MAGIC     NULL AS OpTxJrsPerman,
# MAGIC     NULL AS OpInCobPerman,
# MAGIC     '' AS OpCdCondOpe,
# MAGIC     '' AS OpDsPlano,
# MAGIC     NULL AS OpTxJrsCar,
# MAGIC     '' AS OpDsIndexCar,
# MAGIC     '' AS OpDsIndiceCar,
# MAGIC     NULL AS OpPcIndiceCar,
# MAGIC     NULL AS OpQtPrzCarDias,
# MAGIC     NULL AS OpDtVencCar,
# MAGIC     NULL AS BfDtFatur,
# MAGIC     '' AS BfNrDuplicata,
# MAGIC     '' AS BfNrNf,
# MAGIC     '' AS BfNrChassis,
# MAGIC     '' AS BfNrSerie,
# MAGIC     B.BfDsPri AS BfDsPri,
# MAGIC     B.BfTpPri AS BfTpPri,
# MAGIC     B.BfCdSeg AS BfCdSeg,
# MAGIC     B.BfNmMarcaPri AS BfNmMarca,
# MAGIC     CAST(M.CNAEINVESTIMENTO AS DECIMAL(8,0)) AS BfCdAtvUti,
# MAGIC     N.DESCRICAO AS BfDsAtvUti,
# MAGIC     M.CNAEINVESTIMENTO AS BfCdCnaeUti,
# MAGIC     NULL AS BfDtEntrega,
# MAGIC     NULL AS PpCdView,
# MAGIC     NULL AS PpCdAb,
# MAGIC     NULL AS PpCdAbMatriz,
# MAGIC     LPAD(CAST(REGEXP_REPLACE(A.CGC_CPF, '[./-]', '') AS BIGINT), 14, '0') AS PpNrCpfCnpj,
# MAGIC     CASE 
# MAGIC         WHEN C.TIPO_PESSOA IN ('2', '4', '6') THEN CONCAT('000000', SUBSTR(PpNrCpfCnpj, 1, 8))
# MAGIC         ELSE PpNrCpfCnpj
# MAGIC     END AS PpNrCpfCnpjBase,
# MAGIC     CASE WHEN C.TIPO_PESSOA IN ('2', '4', '6') THEN 'J' ELSE 'F' END AS PpCdTpPes,
# MAGIC     C.NOME_CLI AS PpNm,
# MAGIC     CAST(C.COD_ATIVIDADE AS DECIMAL(8,0)) AS PpCdAtv,
# MAGIC     D.NOME_SETOR AS PpDsAtv,
# MAGIC     C.COD_SETOR AS PpCdCnae,
# MAGIC     --B.PsTpFluxo AS PsTpFluxo, JIAS NÃO ENCONTRADO
# MAGIC     '' AS PsTpFluxo, 
# MAGIC     --B.PsNmCulPriRec AS PsNmCulPriRec, JIAS NÃO ENCONTRADO
# MAGIC     '' AS PsNmCulPriRec,
# MAGIC     B.ScDt AS ScDt,
# MAGIC     B.ScNmModCnh AS ScNmModCnh,
# MAGIC     B.ScQtPtCnh AS ScQtPtCnh,
# MAGIC     B.ScCdRatCnh AS ScCdRatCnh,
# MAGIC     B.ScCdRatIni AS ScCdRatIni,
# MAGIC     CASE WHEN B.RvNrCnpj != '' THEN B.RvNrCnpj END AS RvNrCnpj,
# MAGIC     CASE WHEN B.RvNrCnpjBase != '' THEN B.RvNrCnpjBase END AS RvNrCnpjBase,
# MAGIC     NULL AS RvInFundo,
# MAGIC     NULL AS RvInPur,
# MAGIC     '' AS RvNrCtrLim,
# MAGIC     '' AS RvCdEmpFat,
# MAGIC     P.VALOR_BRUTO AS OpVlSdoBruto
# MAGIC
# MAGIC FROM qg_ab_operacao.CONTRATOS_VAREJO AS A
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.DTM_PROPOSTAS AS B ON (B.OpNr = CAST(A.NUMCTR AS DECIMAL(8,0)) AND B.OpCdSisOrig = 'COR')
# MAGIC LEFT JOIN PESSOAS AS C ON (A.CGC_CPF = C.CPF_CNPJ)
# MAGIC LEFT JOIN qg_ab_repositorio.SETORES_DE_ATIVIDADE AS D ON (C.COD_SETOR = D.COD_SETOR)
# MAGIC LEFT JOIN qg_ab_operacao.PRODUTOS AS E ON (A.CODPRODUTO = E.CODPRODUTO)
# MAGIC --
# MAGIC -- substituindo DATE_FORMAT por TO_DATE
# MAGIC -- LEFT JOIN qg_ab_taxamedia.OPERACOES_INTEGRACAO AS F ON (A.NUMCTR = F.NUMOPERACAO AND date_format(F.DATA_BASE, 'yyyy-MM-dd') = DATE_FORMAT(current_date(), 'yyyy-MM-dd') )
# MAGIC LEFT JOIN qg_ab_taxamedia.OPERACOES_INTEGRACAO AS F ON (A.NUMCTR = F.NUMOPERACAO AND TO_DATE(F.DATA_BASE) = '${data_congelamento}' )
# MAGIC --
# MAGIC LEFT JOIN PROPOSTA_CREDITO_RESUMO AS M ON (CAST(A.NUMCTR AS DECIMAL(8,0)) = M.NROPROPOSTACREDITO)
# MAGIC LEFT JOIN qg_ab_infobanc.SETORES_CNAE AS N ON (M.CNAEINVESTIMENTO = N.SUBCLASSE AND N.SUBCLASSE != '')
# MAGIC LEFT JOIN qg_ab_operacao.OPERACOES_INTEGRACAO_TXMD AS O ON (A.NUMCTR = O.NUMOPERACAO)
# MAGIC LEFT JOIN OPERACOES_SDO_BRUTO AS P ON (A.NUMCTR = P.OPERACAO)

# COMMAND ----------

# MAGIC %md
# MAGIC ####  SQL/PYSPARK CODING VERSION - Block 20 - Consolidando

# COMMAND ----------

# DBTITLE 1,TMP__VIEW_CONTLIB
# MAGIC %sql
# MAGIC -- Etapa 1: Aplicar transformação na coluna OpDsCarteira
# MAGIC CREATE OR REPLACE TEMP VIEW TMP__VIEW_CONTLIB AS
# MAGIC SELECT DISTINCT 
# MAGIC 	A.OpBlocoOrigem,
# MAGIC 	A.OpDsBase,
# MAGIC 	CASE 
# MAGIC 		WHEN A.OpDsCarteira = 'CPR DEALER' THEN 'WHOLESALE'
# MAGIC 		ELSE A.OpDsCarteira
# MAGIC 	END AS OpDsCarteira,
# MAGIC 	A.OpCdSisOrig,
# MAGIC 	A.OpDsLegado,
# MAGIC 	A.OpNr,
# MAGIC 	A.OpNrSub,
# MAGIC 	A.OpNrCtr,
# MAGIC 	A.OpNrLib,
# MAGIC 	A.OpNrContLib,
# MAGIC 	A.OpNrContLib_AB,
# MAGIC 	A.OpDtEmiCtr,
# MAGIC 	null OpDtLiqLib,
# MAGIC 	A.OpDtCtr,
# MAGIC 	A.OpDtMaisVen,
# MAGIC 	A.OpDtUltVencOrig,
# MAGIC 	A.OpDtUltVenc,
# MAGIC 	A.OpDsSituaca,
# MAGIC 	A.OpDtSituaca,
# MAGIC 	A.OpVlLib,
# MAGIC 	A.OpVlPri,
# MAGIC 	A.OpVlSdoLiq,
# MAGIC 	A.OpVlSdoOnBook,
# MAGIC 	A.OpVlSdoOffBook,
# MAGIC 	A.OpInConv,
# MAGIC 	A.OpCdConv,
# MAGIC 	A.OpDsConv,
# MAGIC 	A.OpInPreju,
# MAGIC 	A.OpDtPreju,
# MAGIC 	A.OpVlEnvPreju,
# MAGIC 	A.OpVlPrejuAtu,
# MAGIC 	A.OpTxJrsEfeOrig,
# MAGIC 	A.OpTxJrsEfe,
# MAGIC 	A.OpTxDelCre,
# MAGIC 	A.OpTxJrsAno,
# MAGIC 	A.OpCdClasCon,
# MAGIC 	A.OpCdIndex,
# MAGIC 	A.OpInBndu,
# MAGIC 	A.OpInFidc,
# MAGIC 	A.OpCdSeg,
# MAGIC 	A.OpCdLin,
# MAGIC 	A.OpDsLin,
# MAGIC 	A.OpCdSegLin,
# MAGIC 	A.OpDsSegLinMotivo,
# MAGIC 	A.OpCdPro,
# MAGIC 	A.OpNmPro,
# MAGIC 	A.OpNmPro_AB,
# MAGIC 	A.OpCdModPro,
# MAGIC 	A.OpInBndes,
# MAGIC 	A.OpDsRecebiveis,
# MAGIC 	A.OpInSubst,
# MAGIC 	A.OpInOrig,
# MAGIC 	A.OpNrContPri,
# MAGIC 	A.OpCdRatTx,
# MAGIC 	A.OpCdCategoria,
# MAGIC 	A.OpDsCategoria,
# MAGIC 	A.OpDsPecaBem,
# MAGIC 	A.OpTxJrsPerman,
# MAGIC 	A.OpInCobPerman,
# MAGIC 	A.OpCdCondOpe,
# MAGIC 	A.OpDsPlano,
# MAGIC 	A.OpTxJrsCar,
# MAGIC 	A.OpDsIndexCar,
# MAGIC 	A.OpDsIndiceCar,
# MAGIC 	A.OpPcIndiceCar,
# MAGIC 	A.OpQtPrzCarDias,
# MAGIC 	A.OpDtVencCar,
# MAGIC 	A.BfDtFatur,
# MAGIC 	A.BfNrDuplicata,
# MAGIC 	A.BfNrNf,
# MAGIC 	A.BfNrChassis,
# MAGIC 	A.BfNrSerie,
# MAGIC 	A.BfDsPri,
# MAGIC 	A.BfTpPri,
# MAGIC 	A.BfCdSeg,
# MAGIC 	A.BfNmMarca,
# MAGIC 	A.BfCdAtvUti,
# MAGIC 	A.BfDsAtvUti,
# MAGIC 	A.BfCdCnaeUti,
# MAGIC 	A.BfDtEntrega,
# MAGIC 	A.PpCdView,
# MAGIC 	A.PpCdAb,
# MAGIC 	A.PpCdAbMatriz,
# MAGIC 	A.PpNrCpfCnpj,
# MAGIC 	A.PpNrCpfCnpjBase,
# MAGIC 	A.PpCdTpPes,
# MAGIC 	A.PpNm,
# MAGIC 	A.PpCdAtv,
# MAGIC 	A.PpDsAtv,
# MAGIC 	A.PpCdCnae,
# MAGIC 	A.PsTpFluxo,
# MAGIC 	A.PsNmCulPriRec,
# MAGIC 	A.ScDt,
# MAGIC 	A.ScNmModCnh,
# MAGIC 	A.ScQtPtCnh,
# MAGIC 	A.ScCdRatCnh,
# MAGIC 	A.ScCdRatIni,
# MAGIC 	A.RvNrCnpj,
# MAGIC 	A.RvNrCnpjBase,
# MAGIC 	A.RvInFundo,
# MAGIC 	A.RvInPur,
# MAGIC 	A.RvNrCtrLim,
# MAGIC 	A.RvCdEmpFat,
# MAGIC 	A.OpVlSdoBruto,
# MAGIC 	CASE 
# MAGIC         WHEN A.OpNrContLib = B.OpNrContLib AND A.OpDsSituaca = 'MIG' THEN 1
# MAGIC         ELSE 0
# MAGIC     END AS OpInMig,
# MAGIC 	(CASE WHEN B.OpNrContLib IS NOT NULL AND B.OpNrContLib <> '' THEN 1 ELSE 0 END) AS OpInLibEst,
# MAGIC 	--'' AS OpDsStLib,
# MAGIC 	concat(substring(A.OpBlocoOrigem, 1, 2),'-',lpad(cast(A.OpNrCtr AS string), 14, '0'),'-',lpad(cast(COALESCE(A.OpNrLib,'') AS string), 3, '0')) AS OpNrContlink,
# MAGIC 	COALESCE(C.GeCdView,A.PpCdView) AS GeCdView,
# MAGIC 	COALESCE(C.GeNrCpfCnpjBase,A.PpNrCpfCnpjBase) AS GeNrCpfCnpjBase,
# MAGIC 	COALESCE(C.GeCdTpPes,A.PpCdTpPes) AS GeCdTpPes,
# MAGIC 	COALESCE(C.GeNmCtl,A.PpNm) AS GeNmCtl,
# MAGIC 	COALESCE(C.GeNm,A.PpNm) AS GeNm,
# MAGIC 	CASE WHEN D.PpNrCpfCnpj IS NOT NULL AND D.PpNrCpfCnpj <> '' THEN TRUE ELSE FALSE END AS PpInKeyAcc,
# MAGIC     D.PpCdRatKeyAcc,
# MAGIC     D.PpDtRatKeyAcc,
# MAGIC     D.PpDsMotKeyAcc
# MAGIC FROM (
# MAGIC 	-- Union de todas as views temporárias criadas anteriormente
# MAGIC 	SELECT * FROM CONTLIB_TEMP_1
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_2
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_3
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_4
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_5
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_6
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_7
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_8
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_9
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_10
# MAGIC 	UNION ALL
# MAGIC 	SELECT * FROM CONTLIB_TEMP_11
# MAGIC ) AS A 
# MAGIC 	LEFT JOIN qg_fs_latam_statics.ABRT_OPERACOES_MIGRADAS AS B 
# MAGIC     ON A.OpNrContLib = B.OpNrContLib
# MAGIC 	/*JOIN MEMBROS ECONOMICO*/
# MAGIC 	LEFT JOIN wk_fins_cert.fs_latam.tmp_membros_grupo_economico c
# MAGIC 	ON (A.PpNrCpfCnpjBase = C.MbNrCpfCnpjBase)
# MAGIC 	
# MAGIC 	LEFT JOIN  silver_fins_cert.qg_sharepoint.fs_latam_strategic_accounts d 
# MAGIC 	ON (A.PpNrCpfCnpj = D.PpNrCpfCnpj 
# MAGIC 	AND A.PpCdTpPes = D.PpCdTpPes)

# COMMAND ----------

# MAGIC %md
# MAGIC ####Grupo Economico

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace temp view TMP__VIEW_CONTLIB AS
# MAGIC /*GRUPO ECONOMICO*/
# MAGIC WITH GRUPO_ECONOMICO AS (
# MAGIC select a.*,
# MAGIC 	COALESCE(b.GeCdView,A.PpCdView) AS GeCdView,
# MAGIC 	COALESCE(b.GeNrCpfCnpjBase,A.PpNrCpfCnpjBase) AS GeNrCpfCnpjBase,
# MAGIC 	COALESCE(b.GeCdTpPes,A.PpCdTpPes) AS GeCdTpPes,
# MAGIC 	COALESCE(b.GeNmCtl,A.PpNm) AS GeNmCtl,
# MAGIC 	COALESCE(b.GeNm,A.PpNm) AS GeNm
# MAGIC from TMP__VIEW_CONTLIB a
# MAGIC LEFT JOIN wk_fins_cert.fs_latam.tmp_membros_grupo_economico b
# MAGIC 	ON (a.PpNrCpfCnpjBase = b.MbNrCpfCnpjBase)
# MAGIC )
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace temp view TMP__VIEW_PARCELAS AS
# MAGIC SELECT DISTINCT
# MAGIC     OpNrContLib,
# MAGIC     OpNrContLib_AB,
# MAGIC     COUNT(*) AS OpQtPar,
# MAGIC     COUNT(CASE WHEN OpDsStPar = 'LIQ' THEN 1 END) AS OpQtParLiq,
# MAGIC     COUNT(CASE WHEN OpDsStPar IN ('ABE', '') THEN 1 END) AS OpQtParAbe,
# MAGIC     COUNT(CASE WHEN OpDsStPar = 'EST' THEN 1 END) AS OpQtParEst,
# MAGIC     COUNT(CASE WHEN OpDsStPar = 'MIG' THEN 1 END) AS OpQtParMig,
# MAGIC     MIN(CASE WHEN OpDsStPar = 'ABE' THEN OpDtVcmPar ELSE NULL END) AS OpDtMaisVenTemp,
# MAGIC     MIN(OpDtVcmPar) AS OpDtVcmPriPar,
# MAGIC     MIN(OpDtBxPar) AS OpDtPriPgt,
# MAGIC     MAX(OpDtVcmPar) AS OpDtVcmUltPar,
# MAGIC     MAX(OpDtBxPar) AS OpDtUltPgt,
# MAGIC     MAX(OpDtCadBxPar) AS OpDtCadUltPgt,
# MAGIC     MAX(OpQtAtrPar) AS OpQtMaxAtr,
# MAGIC     MAX(OpQtAtrPar) AS OpQtAtr,
# MAGIC     MAX(OpQtUltAtr) AS OpQtAtrAtu,
# MAGIC     COUNT(CASE WHEN OpQtAtrPar > 0 THEN 1 END) AS OpQtVezesAtr,
# MAGIC     MIN(OpDtIniAtr) AS OpDtPriAtr,
# MAGIC     MAX(OpDtFimAtr) AS OpDtUltAtr,
# MAGIC     SUM(OpVlVrg) AS OpVlVrg,
# MAGIC     SUM(OpVlPar) AS OpVlVcm,
# MAGIC     ROUND(SUM(OpVlSdoLiq), 2) AS OpVlSdoLiqPar,
# MAGIC     ROUND(SUM(OpVlSdoOnBook), 2) AS OpVlSdoOnBookPar,
# MAGIC     ROUND(SUM(OpVlSdoOffBook), 2) AS OpVlSdoOffBookPar,
# MAGIC     ROUND(SUM(OpVlSdoPri), 2) AS OpVlSdoPri,
# MAGIC     ROUND(SUM(OpVlSdoJrs), 2) AS OpVlSdoJrs,
# MAGIC     ROUND(SUM(OpVlSdoVenc), 2) AS OpVlSdoVenc,
# MAGIC     ROUND(SUM(OpVlBxPriPar), 2) AS OpVlBxPri,
# MAGIC     ROUND(SUM(OpVlBxTotPar), 2) AS OpVlBxTot,
# MAGIC     ROUND(SUM(OpVlBxVrg), 2) AS OpVlBxVrg,
# MAGIC     ROUND(SUM(OpVlBxReneg), 2) AS OpVlBxReneg,
# MAGIC     ROUND(SUM(OpVlBxEstorno), 2) AS OpVlBxEstorno,
# MAGIC     ROUND(SUM(OpVlBxCaixa), 2) AS OpVlBxCaixa,
# MAGIC     ROUND(SUM(OpVlBxLiqInt), 2) AS OpVlBxLiqInt,
# MAGIC     ROUND(SUM(OpVlBxDacao), 2) AS OpVlBxDacao,
# MAGIC     ROUND(SUM(OpVlBxDesconto), 2) AS OpVlBxDesconto,
# MAGIC     ROUND(SUM(OpVlDesconto), 2) AS OpVlDesconto,
# MAGIC     ROUND(SUM(OpVlBxLsgCedido), 2) AS OpVlBxLsgCedido,
# MAGIC     ROUND(SUM(OpVlBxFundo), 2) AS OpVlBxFundo,
# MAGIC     ROUND(SUM(OpVlBxFundao), 2) AS OpVlBxFundao,
# MAGIC     ROUND(SUM(OpVlBxVendaEquip), 2) AS OpVlBxVendaEquip,
# MAGIC     ROUND(SUM(OpVlBxSinistro), 2) AS OpVlBxSinistro,
# MAGIC     ROUND(SUM(OpVlBxWHSUsados), 2) AS OpVlBxWHSUsados,
# MAGIC     ROUND(SUM(OpVlBxFGIVencidas), 2) AS OpVlBxFGIVencidas,
# MAGIC     ROUND(SUM(OpVlBxFGIVincendas), 2) AS OpVlBxFGIVincendas,
# MAGIC     ROUND(SUM(OpVlBxSemMotivo), 2) AS OpVlBxSemMotivo,
# MAGIC     ROUND(SUM(OpVlBxWHSFloorplan), 2) AS OpVlBxWHSFloorplan,
# MAGIC     ROUND(SUM(OpVlParAbeVcm), 2) AS OpVlSdoVcm,
# MAGIC     MAX(OpQtPrzDeco) AS OpQtPrzDeco,
# MAGIC     ROUND(SUM(OpVlVencido), 2) AS OpVlVencido,
# MAGIC     ROUND(SUM(OpVlVencer), 2) AS OpVlVencer,
# MAGIC     ROUND(SUM(OpVlMenos90), 2) AS OpVlMenos90,
# MAGIC     ROUND(SUM(OpVlMais90), 2) AS OpVlMais90,
# MAGIC     ROUND(SUM(OpVlMenos360), 2) AS OpVlMenos360,
# MAGIC     ROUND(SUM(OpVlMais360), 2) AS OpVlMais360,
# MAGIC     ROUND(SUM(OpVlVencidoOn), 2) AS OpVlVencidoOn,
# MAGIC     ROUND(SUM(OpVlVencerOn), 2) AS OpVlVencerOn,
# MAGIC     ROUND(SUM(OpVlMenos90On), 2) AS OpVlMenos90On,
# MAGIC     ROUND(SUM(OpVlMais90On), 2) AS OpVlMais90On,
# MAGIC     ROUND(SUM(OpVlMenos360On), 2) AS OpVlMenos360On,
# MAGIC     ROUND(SUM(OpVlMais360On), 2) AS OpVlMais360On,
# MAGIC     ROUND(SUM(OpVlVencidoOff), 2) AS OpVlVencidoOff,
# MAGIC     ROUND(SUM(OpVlVencerOff), 2) AS OpVlVencerOff,
# MAGIC     ROUND(SUM(OpVlMenos90Off), 2) AS OpVlMenos90Off,
# MAGIC     ROUND(SUM(OpVlMais90Off), 2) AS OpVlMais90Off,
# MAGIC     ROUND(SUM(OpVlMenos360Off), 2) AS OpVlMenos360Off,
# MAGIC     ROUND(SUM(OpVlMais360Off), 2) AS OpVlMais360Off
# MAGIC FROM wk_fins_cert.fs_latam.tmp_parcelas
# MAGIC GROUP BY ALL
# MAGIC qualify row_number() over (partition by OpNrContLib,OpNrContLib_AB order by OpNrContLib ASC,OpNrContLib_AB ASC) = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW TMP__VIEW_CONLIB_PARCELAS AS
# MAGIC SELECT 
# MAGIC cont.OpBlocoOrigem,
# MAGIC cont.OpDsBase,
# MAGIC cont.OpDsCarteira,
# MAGIC cont.OpCdSisOrig,
# MAGIC cont.OpDsLegado,
# MAGIC cont.OpNr,
# MAGIC cont.OpNrSub,
# MAGIC cont.OpNrCtr,
# MAGIC cont.OpNrLib,
# MAGIC cont.OpNrContLib,
# MAGIC cont.OpNrContLib_AB,
# MAGIC cont.OpDtEmiCtr,
# MAGIC cont.OpDtLiqLib,
# MAGIC cont.OpDtCtr,
# MAGIC cont.OpDtMaisVen,
# MAGIC cont.OpDtUltVencOrig,
# MAGIC cont.OpDtUltVenc,
# MAGIC cont.OpDsSituaca,
# MAGIC cont.OpDtSituaca,
# MAGIC cont.OpVlLib,
# MAGIC cont.OpVlPri,
# MAGIC cont.OpVlSdoLiq,
# MAGIC cont.OpVlSdoOnBook,
# MAGIC cont.OpVlSdoOffBook,
# MAGIC cont.OpInConv,
# MAGIC cont.OpCdConv,
# MAGIC cont.OpDsConv,
# MAGIC cont.OpInPreju,
# MAGIC cont.OpDtPreju,
# MAGIC cont.OpVlEnvPreju,
# MAGIC cont.OpVlPrejuAtu,
# MAGIC cont.OpTxJrsEfeOrig,
# MAGIC cont.OpTxJrsEfe,
# MAGIC cont.OpTxDelCre,
# MAGIC cont.OpTxJrsAno,
# MAGIC cont.OpCdClasCon,
# MAGIC cont.OpCdIndex,
# MAGIC cont.OpInBndu,
# MAGIC cont.OpInFidc,
# MAGIC cont.OpCdSeg,
# MAGIC cont.OpCdLin,
# MAGIC cont.OpDsLin,
# MAGIC cont.OpCdSegLin,
# MAGIC cont.OpDsSegLinMotivo,
# MAGIC cont.OpCdPro,
# MAGIC cont.OpNmPro,
# MAGIC cont.OpNmPro_AB,
# MAGIC cont.OpCdModPro,
# MAGIC cont.OpInBndes,
# MAGIC cont.OpDsRecebiveis,
# MAGIC cont.OpInSubst,
# MAGIC cont.OpInOrig,
# MAGIC cont.OpNrContPri,
# MAGIC cont.OpCdRatTx,
# MAGIC cont.OpCdCategoria,
# MAGIC cont.OpDsCategoria,
# MAGIC cont.OpDsPecaBem,
# MAGIC cont.OpTxJrsPerman,
# MAGIC cont.OpInCobPerman,
# MAGIC cont.OpCdCondOpe,
# MAGIC cont.OpDsPlano,
# MAGIC cont.OpTxJrsCar,
# MAGIC cont.OpDsIndexCar,
# MAGIC cont.OpDsIndiceCar,
# MAGIC cont.OpPcIndiceCar,
# MAGIC cont.OpQtPrzCarDias,
# MAGIC cont.OpDtVencCar,
# MAGIC cont.BfDtFatur,
# MAGIC cont.BfNrDuplicata,
# MAGIC cont.BfNrNf,
# MAGIC cont.BfNrChassis,
# MAGIC cont.BfNrSerie,
# MAGIC cont.BfDsPri,
# MAGIC cont.BfTpPri,
# MAGIC cont.BfCdSeg,
# MAGIC cont.BfNmMarca,
# MAGIC cont.BfCdAtvUti,
# MAGIC cont.BfDsAtvUti,
# MAGIC cont.BfCdCnaeUti,
# MAGIC cont.BfDtEntrega,
# MAGIC cont.PpCdView,
# MAGIC cont.PpCdAb,
# MAGIC cont.PpCdAbMatriz,
# MAGIC cont.PpNrCpfCnpj,
# MAGIC cont.PpNrCpfCnpjBase,
# MAGIC cont.PpCdTpPes,
# MAGIC cont.PpNm,
# MAGIC cont.PpCdAtv,
# MAGIC cont.PpDsAtv,
# MAGIC cont.PpCdCnae,
# MAGIC cont.PsTpFluxo,
# MAGIC cont.PsNmCulPriRec,
# MAGIC cont.ScDt,
# MAGIC cont.ScNmModCnh,
# MAGIC cont.ScQtPtCnh,
# MAGIC cont.ScCdRatCnh,
# MAGIC cont.ScCdRatIni,
# MAGIC cont.RvNrCnpj,
# MAGIC cont.RvNrCnpjBase,
# MAGIC cont.RvInFundo,
# MAGIC cont.RvInPur,
# MAGIC cont.RvNrCtrLim,
# MAGIC cont.RvCdEmpFat,
# MAGIC cont.OpVlSdoBruto,
# MAGIC cont.OpInMig,
# MAGIC cont.OpInLibEst,
# MAGIC --cont.OpDsStLib,
# MAGIC cont.OpNrContlink,
# MAGIC cont.GeCdView,
# MAGIC cont.GeNrCpfCnpjBase,
# MAGIC --cont.GeCd,
# MAGIC cont.GeNmCtl,
# MAGIC cont.GeNm,
# MAGIC cont.PpInKeyAcc,
# MAGIC cont.PpCdRatKeyAcc,
# MAGIC cont.PpDtRatKeyAcc,
# MAGIC cont.PpDsMotKeyAcc,
# MAGIC parc.OpQtPar,
# MAGIC parc.OpQtParLiq,
# MAGIC parc.OpQtParAbe,
# MAGIC parc.OpQtParEst,
# MAGIC parc.OpQtParMig,
# MAGIC parc.OpDtMaisVenTemp,
# MAGIC parc.OpDtVcmPriPar,
# MAGIC parc.OpDtPriPgt,
# MAGIC parc.OpDtVcmUltPar,
# MAGIC parc.OpDtUltPgt,
# MAGIC parc.OpDtCadUltPgt,
# MAGIC parc.OpQtMaxAtr,
# MAGIC parc.OpQtAtr,
# MAGIC parc.OpQtAtrAtu,
# MAGIC parc.OpQtVezesAtr,
# MAGIC parc.OpDtPriAtr,
# MAGIC parc.OpDtUltAtr,
# MAGIC parc.OpVlVrg,
# MAGIC parc.OpVlVcm,
# MAGIC parc.OpVlSdoLiqPar,
# MAGIC parc.OpVlSdoOnBookPar,
# MAGIC parc.OpVlSdoOffBookPar,
# MAGIC parc.OpVlSdoPri,
# MAGIC parc.OpVlSdoJrs,
# MAGIC parc.OpVlSdoVenc,
# MAGIC parc.OpVlBxPri,
# MAGIC parc.OpVlBxTot,
# MAGIC parc.OpVlBxVrg,
# MAGIC parc.OpVlBxReneg,
# MAGIC parc.OpVlBxEstorno,
# MAGIC parc.OpVlBxCaixa,
# MAGIC parc.OpVlBxLiqInt,
# MAGIC parc.OpVlBxDacao,
# MAGIC parc.OpVlBxDesconto,
# MAGIC parc.OpVlDesconto,
# MAGIC parc.OpVlBxLsgCedido,
# MAGIC parc.OpVlBxFundo,
# MAGIC parc.OpVlBxFundao,
# MAGIC parc.OpVlBxVendaEquip,
# MAGIC parc.OpVlBxSinistro,
# MAGIC parc.OpVlBxWHSUsados,
# MAGIC parc.OpVlBxFGIVencidas,
# MAGIC parc.OpVlBxFGIVincendas,
# MAGIC parc.OpVlBxSemMotivo,
# MAGIC parc.OpVlBxWHSFloorplan,
# MAGIC parc.OpVlSdoVcm,
# MAGIC parc.OpQtPrzDeco,
# MAGIC parc.OpVlVencido,
# MAGIC parc.OpVlVencer,
# MAGIC parc.OpVlMenos90,
# MAGIC parc.OpVlMais90,
# MAGIC parc.OpVlMenos360,
# MAGIC parc.OpVlMais360,
# MAGIC parc.OpVlVencidoOn,
# MAGIC parc.OpVlVencerOn,
# MAGIC parc.OpVlMenos90On,
# MAGIC parc.OpVlMais90On,
# MAGIC parc.OpVlMenos360On,
# MAGIC parc.OpVlMais360On,
# MAGIC parc.OpVlVencidoOff,
# MAGIC parc.OpVlVencerOff,
# MAGIC parc.OpVlMenos90Off,
# MAGIC parc.OpVlMais90Off,
# MAGIC parc.OpVlMenos360Off,
# MAGIC parc.OpVlMais360Off
# MAGIC
# MAGIC FROM TMP__VIEW_CONTLIB cont
# MAGIC left join TMP__VIEW_PARCELAS parc on cont.OpNrContLib <=> parc.OpNrContLib and cont.OpNrContLib_AB <=> parc.OpNrContLib_AB
# MAGIC --where cont.opnrctr like '%2098748%'

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace temp view TMP__CONTLIB AS 
# MAGIC SELECT A.*,
# MAGIC CASE
# MAGIC     WHEN OpDsSituaca = 'MIG' THEN 'MIG'
# MAGIC     WHEN OpDsBase = 'WHOLESALE' AND OpCdSisOrig = 'COR' THEN OpDsSituaca
# MAGIC     WHEN OpQtPar IS NULL OR OpInLibEst = 1 OR OpDsSituaca = 'EST' THEN 'EST'
# MAGIC     --WHEN OpDsPro = 'Leasing' AND OpDsSituaca = 'LIQ' AND ROUND(OpVlBxTot) = ROUND(OpVlBxVrg + OpVlBxEstorno) THEN 'EST'
# MAGIC     WHEN OpQtParAbe = 0 THEN 'LIQ'
# MAGIC     WHEN OpDsSituaca IN ('LIQ','EST') THEN 'LIQ'
# MAGIC     ELSE 'ABE'
# MAGIC END AS OpDsStLib,
# MAGIC CASE
# MAGIC     WHEN 
# MAGIC         (CASE
# MAGIC             WHEN OpDsSituaca = 'MIG' THEN 'MIG'
# MAGIC             WHEN OpDsBase = 'WHOLESALE' AND OpCdSisOrig = 'COR' THEN OpDsSituaca
# MAGIC             WHEN OpQtPar IS NULL OR OpInLibEst = 1 OR OpDsSituaca = 'EST' THEN 'EST'
# MAGIC             --WHEN OpDsPro = 'Leasing' AND OpDsSituaca = 'LIQ' AND ROUND(OpVlBxTot) = ROUND(OpVlBxVrg + OpVlBxEstorno) THEN 'EST'
# MAGIC             WHEN OpQtParAbe = 0 THEN 'LIQ'
# MAGIC             WHEN OpDsSituaca IN ('LIQ','EST') THEN 'LIQ'
# MAGIC             ELSE 'ABE'
# MAGIC         END = 'EST') AND OpInLibEst = 0
# MAGIC     THEN 1
# MAGIC     ELSE OpInLibEst
# MAGIC END AS OpInLibEst_
# MAGIC FROM TMP__VIEW_CONLIB_PARCELAS A

# COMMAND ----------

# MAGIC %md
# MAGIC ### Criando estrutura da tabela contlib para depois usar o insert

# COMMAND ----------

# MAGIC %skip
# MAGIC INSERT INTO wk_fins_cert.fs_latam.TMP_CONTLIB_ BY NAME 
# MAGIC SELECT 
# MAGIC OpNrContlink
# MAGIC ,OpBlocoOrigem
# MAGIC ,OpDsBase
# MAGIC ,OpDsCarteira
# MAGIC ,OpCdSisOrig
# MAGIC ,OpNr
# MAGIC ,OpNrSub
# MAGIC ,OpNrCtr
# MAGIC ,OpNrLib
# MAGIC ,OpNrContLib
# MAGIC ,OpNrContLib_AB
# MAGIC ,OpInLibEst_ as OpInLibEst
# MAGIC ,OpInSubst
# MAGIC ,OpInOrig
# MAGIC ,OpCdClasCon
# MAGIC ,OpCdIndex
# MAGIC --,OpDsIndex
# MAGIC ,OpInBndu
# MAGIC ,OpInFidc
# MAGIC ,OpCdSeg
# MAGIC ,OpCdSegLin
# MAGIC ,OpDsSegLinMotivo
# MAGIC --,OpCdSegPro
# MAGIC --,OpDsSegProMotivo
# MAGIC --,OpCdSegOpe
# MAGIC --,OpDsSegOpeMotivo
# MAGIC --,OpInRetailWhs
# MAGIC ,cast(OpCdLin as int) as OpCdLin
# MAGIC ,OpDsLin
# MAGIC ,cast(OpCdPro as int) as OpCdPro
# MAGIC ,OpNmPro
# MAGIC --,OpDsPro
# MAGIC ,OpInBndes
# MAGIC ,OpCdModPro
# MAGIC ,OpDsRecebiveis
# MAGIC ,OpInConv
# MAGIC ,OpCdConv
# MAGIC ,OpDsConv
# MAGIC ,OpDtEmiCtr
# MAGIC ,OpDtCtr
# MAGIC ,OpDtLiqLib
# MAGIC --,OpDtCadLiqLib
# MAGIC --,OpDtMigLib
# MAGIC ,OpDsStLib
# MAGIC ,OpDtSituaca
# MAGIC ,OpDsSituaca
# MAGIC --,OpNrCtrOrig
# MAGIC --,OpDtEmiCtrOrig
# MAGIC --,OpNmProOrig
# MAGIC ,OpDtMaisVen
# MAGIC ,OpDtUltVencOrig
# MAGIC ,OpDtUltVenc
# MAGIC ,OpInPreju
# MAGIC ,OpDtPreju
# MAGIC ,OpVlEnvPreju
# MAGIC ,OpVlPrejuAtu
# MAGIC --,OpInNorma
# MAGIC --,OpDtNorma
# MAGIC --,OpInRefin
# MAGIC --,OpDtRefin
# MAGIC --,OpInOld
# MAGIC --,OpDtOld
# MAGIC ,OpVlVrg
# MAGIC ,OpVlLib
# MAGIC ,OpVlPri
# MAGIC ,OpVlVcm
# MAGIC --,OpVlHip
# MAGIC --,OpPcHip
# MAGIC ,OpVlBxPri
# MAGIC ,OpVlBxTot
# MAGIC ,OpVlBxVrg
# MAGIC ,OpVlBxReneg
# MAGIC ,OpVlBxEstorno
# MAGIC ,OpVlBxCaixa
# MAGIC ,OpVlBxLiqInt
# MAGIC ,OpVlBxDacao
# MAGIC ,OpVlBxDesconto
# MAGIC ,OpVlDesconto
# MAGIC ,OpVlBxLsgCedido
# MAGIC ,OpVlBxFundo
# MAGIC ,OpVlBxFundao
# MAGIC ,OpVlBxVendaEquip
# MAGIC ,OpVlBxSinistro
# MAGIC ,OpVlBxWHSUsados
# MAGIC ,OpVlBxFGIVencidas
# MAGIC ,OpVlBxFGIVincendas
# MAGIC ,OpVlBxSemMotivo
# MAGIC ,OpVlBxWHSFloorplan
# MAGIC ,1 as OpInPortfolio
# MAGIC --,OpDsOrigSdo
# MAGIC ,OpVlSdoLiqPar
# MAGIC --,OpVlSdoLiqView
# MAGIC --,OpVlSdoLiq_511
# MAGIC ,OpVlSdoLiq
# MAGIC ,OpVlSdoOnBook
# MAGIC ,OpVlSdoOffBook
# MAGIC ,OpVlSdoPri
# MAGIC ,OpVlSdoJrs
# MAGIC ,OpVlSdoVenc
# MAGIC --,OpVlSdoVencido
# MAGIC --,OpVlSdoVencer
# MAGIC ,OpVlVencido
# MAGIC ,OpVlVencer
# MAGIC ,OpVlMenos90
# MAGIC ,OpVlMais90
# MAGIC ,OpVlMenos360
# MAGIC ,OpVlMais360
# MAGIC --,OpVlSdoVencidoOn
# MAGIC --,OpVlSdoVencerOn
# MAGIC ,OpVlVencidoOn
# MAGIC ,OpVlVencerOn
# MAGIC ,OpVlMenos90On
# MAGIC ,OpVlMais90On
# MAGIC ,OpVlMenos360On
# MAGIC ,OpVlMais360On
# MAGIC --,OpVlSdoVencidoOff
# MAGIC --,OpVlSdoVencerOff
# MAGIC ,OpVlVencidoOff
# MAGIC ,OpVlVencerOff
# MAGIC ,OpVlMenos90Off
# MAGIC ,OpVlMais90Off
# MAGIC ,OpVlMenos360Off
# MAGIC ,OpVlMais360Off
# MAGIC ,OpVlSdoVcm
# MAGIC --,OpPcSdoVcm
# MAGIC --,OpPcSdoPri
# MAGIC --,OpQtMobLib
# MAGIC ,OpQtPar
# MAGIC ,OpQtParLiq
# MAGIC ,OpQtParAbe
# MAGIC ,OpQtParEst
# MAGIC ,OpQtParMig
# MAGIC ,OpDtVcmPriPar
# MAGIC ,OpDtPriPgt
# MAGIC ,OpDtVcmUltPar
# MAGIC ,OpDtUltPgt
# MAGIC ,OpDtCadUltPgt
# MAGIC ,OpDtPriAtr
# MAGIC ,OpDtUltAtr
# MAGIC ,OpQtMaxAtr
# MAGIC ,OpQtAtrAtu
# MAGIC ,OpQtVezesAtr
# MAGIC ,OpTxJrsEfeOrig
# MAGIC ,OpTxJrsEfe
# MAGIC ,OpTxDelCre
# MAGIC ,OpTxJrsAno
# MAGIC --,OpTxJrsDia
# MAGIC --,OpQtDiasAno
# MAGIC --,OpQtPrzMesEfe
# MAGIC ,OpQtPrzDeco
# MAGIC ,OpNrContPri
# MAGIC --,OpNrCosif
# MAGIC --,OpNrCosif3PriDig
# MAGIC --,OpDsProCont
# MAGIC --,OpCdRatTx
# MAGIC --,OpCdCategoria
# MAGIC --,OpDsCategoria
# MAGIC --,OpDsPecaBem
# MAGIC --,OpTxJrsPerman
# MAGIC --,OpInCobPerman
# MAGIC --,OpCdCondOpe
# MAGIC --,OpDsPlano
# MAGIC --,OpTxJrsCar
# MAGIC --,OpDsIndexCar
# MAGIC --,OpDsIndiceCar
# MAGIC --,OpPcIndiceCar
# MAGIC --,OpQtPrzCarDias
# MAGIC --,OpDtVencCar
# MAGIC ,PpCdView
# MAGIC ,PpCdAb
# MAGIC ,PpCdAbMatriz
# MAGIC ,PpNrCpfCnpj
# MAGIC ,PpNrCpfCnpjBase
# MAGIC ,PpCdTpPes
# MAGIC ,PpNm
# MAGIC --,PpInRev
# MAGIC --,PpInOld
# MAGIC ,PpInKeyAcc
# MAGIC ,PpCdRatKeyAcc
# MAGIC ,PpDtRatKeyAcc
# MAGIC ,PpDsMotKeyAcc
# MAGIC --,PpCdSeg
# MAGIC --,PpDsMotivoSeg
# MAGIC ,GeCdView
# MAGIC ,GeNrCpfCnpjBase
# MAGIC --,GeCdTpPes
# MAGIC ,GeNmCtl
# MAGIC ,GeNm
# MAGIC ,BfDtFatur
# MAGIC ,BfNrDuplicata
# MAGIC ,BfNrNf
# MAGIC ,BfNrChassis
# MAGIC ,BfNrSerie
# MAGIC ,BfDsPri
# MAGIC ,BfTpPri
# MAGIC ,BfCdSeg
# MAGIC ,BfNmMarca
# MAGIC ,cast(BfCdAtvUti as int) as BfCdAtvUti
# MAGIC ,BfDsAtvUti
# MAGIC ,BfCdCnaeUti
# MAGIC ,BfDtEntrega
# MAGIC ,PpCdAtv
# MAGIC ,PpDsAtv
# MAGIC ,PpCdCnae
# MAGIC ,PsTpFluxo
# MAGIC ,PsNmCulPriRec
# MAGIC ,ScDt
# MAGIC ,ScNmModCnh
# MAGIC ,ScQtPtCnh
# MAGIC ,ScCdRatCnh
# MAGIC ,ScCdRatIni
# MAGIC ,RvNrCnpj
# MAGIC ,RvNrCnpjBase
# MAGIC --,RvNm
# MAGIC --,RvNmAbrev
# MAGIC --,RvCdSeg
# MAGIC --,RvNmMarca
# MAGIC --,RvInFundo
# MAGIC --,RvInPur
# MAGIC --,RvNrCtrLim
# MAGIC --,RvCdEmpFat
# MAGIC ,OpVlSdoBruto
# MAGIC ,OpQtAtr
# MAGIC  FROM TMP__CONTLIB

# COMMAND ----------

# MAGIC %skip
# MAGIC CREATE OR REPLACE TABLE wk_fins_cert.fs_latam.TMP_CONTLIB_ (
# MAGIC   OpNrContlink STRING,
# MAGIC   OpBlocoOrigem STRING,
# MAGIC   OpDsBase STRING,
# MAGIC   OpDsCarteira STRING,
# MAGIC   OpCdSisOrig STRING,
# MAGIC   OpNr INT,
# MAGIC   OpNrSub INT,
# MAGIC   OpNrCtr STRING,
# MAGIC   OpNrLib STRING,
# MAGIC   OpNrContLib STRING,
# MAGIC   OpNrContLib_AB STRING,
# MAGIC   OpInLibEst SMALLINT,
# MAGIC   OpInSubst SMALLINT,
# MAGIC   OpInOrig SMALLINT,
# MAGIC   OpCdClasCon SMALLINT,
# MAGIC   OpCdIndex SMALLINT,
# MAGIC   OpDsIndex STRING,
# MAGIC   OpInBndu SMALLINT,
# MAGIC   OpInFidc SMALLINT,
# MAGIC   OpCdSeg STRING,
# MAGIC   OpCdSegLin STRING,
# MAGIC   OpDsSegLinMotivo STRING,
# MAGIC   OpCdSegPro STRING,
# MAGIC   OpDsSegProMotivo STRING,
# MAGIC   OpCdSegOpe STRING,
# MAGIC   OpDsSegOpeMotivo STRING,
# MAGIC   OpInRetailWhs SMALLINT,
# MAGIC   OpCdLin INT,
# MAGIC   OpDsLin STRING,
# MAGIC   OpCdPro INT,
# MAGIC   OpNmPro STRING,
# MAGIC   OpDsPro STRING,
# MAGIC   OpInBndes SMALLINT,
# MAGIC   OpCdModPro STRING,
# MAGIC   OpDsRecebiveis STRING,
# MAGIC   OpInConv SMALLINT,
# MAGIC   OpCdConv SMALLINT,
# MAGIC   OpDsConv STRING,
# MAGIC   OpDtEmiCtr DATE,
# MAGIC   OpDtCtr DATE,
# MAGIC   OpDtLiqLib DATE,
# MAGIC   OpDtCadLiqLib DATE,
# MAGIC   OpDtMigLib DATE,
# MAGIC   OpDsStLib STRING,
# MAGIC   OpDtSituaca DATE,
# MAGIC   OpDsSituaca STRING,
# MAGIC   OpNrCtrOrig STRING,
# MAGIC   OpDtEmiCtrOrig DATE,
# MAGIC   OpNmProOrig STRING,
# MAGIC   OpDtMaisVen DATE,
# MAGIC   OpDtUltVencOrig DATE,
# MAGIC   OpDtUltVenc DATE,
# MAGIC   OpInPreju SMALLINT,
# MAGIC   OpDtPreju DATE,
# MAGIC   OpVlEnvPreju DOUBLE,
# MAGIC   OpVlPrejuAtu DOUBLE,
# MAGIC   OpInNorma SMALLINT,
# MAGIC   OpDtNorma DATE,
# MAGIC   OpInRefin SMALLINT,
# MAGIC   OpDtRefin DATE,
# MAGIC   OpInOld SMALLINT,
# MAGIC   OpDtOld DATE,
# MAGIC   OpVlVrg DOUBLE,
# MAGIC   OpVlLib DOUBLE,
# MAGIC   OpVlPri DOUBLE,
# MAGIC   OpVlVcm DOUBLE,
# MAGIC   OpVlHip DOUBLE,
# MAGIC   OpPcHip DOUBLE,
# MAGIC   OpVlBxPri DOUBLE,
# MAGIC   OpVlBxTot DOUBLE,
# MAGIC   OpVlBxVrg DOUBLE,
# MAGIC   OpVlBxReneg DOUBLE,
# MAGIC   OpVlBxEstorno DOUBLE,
# MAGIC   OpVlBxCaixa DOUBLE,
# MAGIC   OpVlBxLiqInt DOUBLE,
# MAGIC   OpVlBxDacao DOUBLE,
# MAGIC   OpVlBxDesconto DOUBLE,
# MAGIC   OpVlDesconto DOUBLE,
# MAGIC   OpVlBxLsgCedido DOUBLE,
# MAGIC   OpVlBxFundo DOUBLE,
# MAGIC   OpVlBxFundao DOUBLE,
# MAGIC   OpVlBxVendaEquip DOUBLE,
# MAGIC   OpVlBxSinistro DOUBLE,
# MAGIC   OpVlBxWHSUsados DOUBLE,
# MAGIC   OpVlBxFGIVencidas DOUBLE,
# MAGIC   OpVlBxFGIVincendas DOUBLE,
# MAGIC   OpVlBxSemMotivo DOUBLE,
# MAGIC   OpVlBxWHSFloorplan DOUBLE,
# MAGIC   OpInPortfolio SMALLINT,
# MAGIC   OpDsOrigSdo STRING,
# MAGIC   OpVlSdoLiqPar DOUBLE,
# MAGIC   OpVlSdoLiqView DOUBLE,
# MAGIC   OpVlSdoLiq_511 DOUBLE,
# MAGIC   OpVlSdoLiq DOUBLE,
# MAGIC   OpVlSdoOnBook DOUBLE,
# MAGIC   OpVlSdoOffBook DOUBLE,
# MAGIC   OpVlSdoPri DOUBLE,
# MAGIC   OpVlSdoJrs DOUBLE,
# MAGIC   OpVlSdoVenc DOUBLE,
# MAGIC   OpVlSdoVencido DOUBLE,
# MAGIC   OpVlSdoVencer DOUBLE,
# MAGIC   OpVlVencido DOUBLE,
# MAGIC   OpVlVencer DOUBLE,
# MAGIC   OpVlMenos90 DOUBLE,
# MAGIC   OpVlMais90 DOUBLE,
# MAGIC   OpVlMenos360 DOUBLE,
# MAGIC   OpVlMais360 DOUBLE,
# MAGIC   OpVlSdoVencidoOn DOUBLE,
# MAGIC   OpVlSdoVencerOn DOUBLE,
# MAGIC   OpVlVencidoOn DOUBLE,
# MAGIC   OpVlVencerOn DOUBLE,
# MAGIC   OpVlMenos90On DOUBLE,
# MAGIC   OpVlMais90On DOUBLE,
# MAGIC   OpVlMenos360On DOUBLE,
# MAGIC   OpVlMais360On DOUBLE,
# MAGIC   OpVlSdoVencidoOff DOUBLE,
# MAGIC   OpVlSdoVencerOff DOUBLE,
# MAGIC   OpVlVencidoOff DOUBLE,
# MAGIC   OpVlVencerOff DOUBLE,
# MAGIC   OpVlMenos90Off DOUBLE,
# MAGIC   OpVlMais90Off DOUBLE,
# MAGIC   OpVlMenos360Off DOUBLE,
# MAGIC   OpVlMais360Off DOUBLE,
# MAGIC   OpVlSdoVcm DOUBLE,
# MAGIC   OpPcSdoVcm DOUBLE,
# MAGIC   OpPcSdoPri DOUBLE,
# MAGIC   OpQtMobLib SMALLINT,
# MAGIC   OpQtPar SMALLINT,
# MAGIC   OpQtParLiq SMALLINT,
# MAGIC   OpQtParAbe SMALLINT,
# MAGIC   OpQtParEst SMALLINT,
# MAGIC   OpQtParMig SMALLINT,
# MAGIC   OpDtVcmPriPar DATE,
# MAGIC   OpDtPriPgt DATE,
# MAGIC   OpDtVcmUltPar DATE,
# MAGIC   OpDtUltPgt DATE,
# MAGIC   OpDtCadUltPgt DATE,
# MAGIC   OpDtPriAtr DATE,
# MAGIC   OpDtUltAtr DATE,
# MAGIC   OpQtMaxAtr SMALLINT,
# MAGIC   OpQtAtrAtu SMALLINT,
# MAGIC   OpQtVezesAtr SMALLINT,
# MAGIC   OpTxJrsEfeOrig DOUBLE,
# MAGIC   OpTxJrsEfe DOUBLE,
# MAGIC   OpTxDelCre DOUBLE,
# MAGIC   OpTxJrsAno DOUBLE,
# MAGIC   OpTxJrsDia DOUBLE,
# MAGIC   OpQtDiasAno SMALLINT,
# MAGIC   OpQtPrzMesEfe SMALLINT,
# MAGIC   OpQtPrzDeco INT,
# MAGIC   OpNrContPri STRING,
# MAGIC   OpNrCosif STRING,
# MAGIC   OpNrCosif3PriDig STRING,
# MAGIC   OpDsProCont STRING,
# MAGIC   OpCdRatTx STRING,
# MAGIC   OpCdCategoria STRING,
# MAGIC   OpDsCategoria STRING,
# MAGIC   OpDsPecaBem STRING,
# MAGIC   OpTxJrsPerman DOUBLE,
# MAGIC   OpInCobPerman SMALLINT,
# MAGIC   OpCdCondOpe STRING,
# MAGIC   OpDsPlano STRING,
# MAGIC   OpTxJrsCar DOUBLE,
# MAGIC   OpDsIndexCar STRING,
# MAGIC   OpDsIndiceCar STRING,
# MAGIC   OpPcIndiceCar DOUBLE,
# MAGIC   OpQtPrzCarDias SMALLINT,
# MAGIC   OpDtVencCar DATE,
# MAGIC   PpCdView INT,
# MAGIC   PpCdAb INT,
# MAGIC   PpCdAbMatriz INT,
# MAGIC   PpNrCpfCnpj STRING,
# MAGIC   PpNrCpfCnpjBase STRING,
# MAGIC   PpCdTpPes STRING,
# MAGIC   PpNm STRING,
# MAGIC   PpInRev SMALLINT,
# MAGIC   PpInOld SMALLINT,
# MAGIC   PpInKeyAcc SMALLINT,
# MAGIC   PpCdRatKeyAcc STRING,
# MAGIC   PpDtRatKeyAcc DATE,
# MAGIC   PpDsMotKeyAcc STRING,
# MAGIC   PpCdSeg STRING,
# MAGIC   PpDsMotivoSeg STRING,
# MAGIC   GeCdView INT,
# MAGIC   GeNrCpfCnpjBase STRING,
# MAGIC   GeCdTpPes STRING,
# MAGIC   GeNmCtl STRING,
# MAGIC   GeNm STRING,
# MAGIC   BfDtFatur DATE,
# MAGIC   BfNrDuplicata STRING,
# MAGIC   BfNrNf STRING,
# MAGIC   BfNrChassis STRING,
# MAGIC   BfNrSerie STRING,
# MAGIC   BfDsPri STRING,
# MAGIC   BfTpPri STRING,
# MAGIC   BfCdSeg STRING,
# MAGIC   BfNmMarca STRING,
# MAGIC   BfCdAtvUti INT,
# MAGIC   BfDsAtvUti STRING,
# MAGIC   BfCdCnaeUti STRING,
# MAGIC   BfDtEntrega DATE,
# MAGIC   PpCdAtv INT,
# MAGIC   PpDsAtv STRING,
# MAGIC   PpCdCnae STRING,
# MAGIC   PsTpFluxo STRING,
# MAGIC   PsNmCulPriRec STRING,
# MAGIC   ScDt DATE,
# MAGIC   ScNmModCnh STRING,
# MAGIC   ScQtPtCnh SMALLINT,
# MAGIC   ScCdRatCnh STRING,
# MAGIC   ScCdRatIni STRING,
# MAGIC   RvNrCnpj STRING,
# MAGIC   RvNrCnpjBase STRING,
# MAGIC   RvNm STRING,
# MAGIC   RvNmAbrev STRING,
# MAGIC   RvCdSeg STRING,
# MAGIC   RvNmMarca STRING,
# MAGIC   RvInFundo SMALLINT,
# MAGIC   RvInPur SMALLINT,
# MAGIC   RvNrCtrLim STRING,
# MAGIC   RvCdEmpFat STRING,
# MAGIC   OpVlSdoBruto DOUBLE,
# MAGIC   OpQtAtr SMALLINT)
# MAGIC USING delta
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.minReaderVersion' = '1',
# MAGIC   'delta.minWriterVersion' = '2',
# MAGIC   'delta.parquet.compression.codec' = 'zstd')

# COMMAND ----------

# DBTITLE 1,TMP_CONTLIB
# MAGIC %sql
# MAGIC TRUNCATE TABLE wk_fins_cert.fs_latam.TMP_CONTLIB;
# MAGIC
# MAGIC INSERT INTO wk_fins_cert.fs_latam.TMP_CONTLIB BY NAME
# MAGIC SELECT 
# MAGIC     OpBlocoOrigem,
# MAGIC     OpDsBase,
# MAGIC     OpDsCarteira,
# MAGIC     OpCdSisOrig,
# MAGIC     OpDsLegado,
# MAGIC     OpNr,
# MAGIC     OpNrSub,
# MAGIC     LPAD(OpNrCtr, 14, '0') AS OpNrCtr,
# MAGIC     OpNrLib,
# MAGIC     OpNrContLib,
# MAGIC     OpNrContLib_AB,
# MAGIC     OpInLibEst,
# MAGIC     OpDtEmiCtr,
# MAGIC     OpDtCtr,
# MAGIC     OpDtLiqLib,
# MAGIC     OpDtMaisVen,
# MAGIC     OpDtUltVencOrig,
# MAGIC     OpDtUltVenc,
# MAGIC     OpDsSituaca,
# MAGIC     OpDtSituaca,
# MAGIC     OpVlLib,
# MAGIC     OpVlPri,
# MAGIC     OpVlSdoLiq,
# MAGIC     OpVlSdoOnBook,
# MAGIC     OpVlSdoOffBook,
# MAGIC     OpInConv,
# MAGIC     OpCdConv,
# MAGIC     OpDsConv,
# MAGIC     OpInPreju,
# MAGIC     OpDtPreju,
# MAGIC     OpVlEnvPreju,
# MAGIC     OpVlPrejuAtu,
# MAGIC     OpTxJrsEfeOrig,
# MAGIC     OpTxJrsEfe,
# MAGIC     OpTxDelCre,
# MAGIC     OpTxJrsAno,
# MAGIC     OpCdClasCon,
# MAGIC     OpCdIndex,
# MAGIC     OpInBndu,
# MAGIC     OpInFidc,
# MAGIC     OpCdSeg,
# MAGIC     OpCdLin,
# MAGIC     OpDsLin,
# MAGIC     OpCdSegLin,
# MAGIC     OpDsSegLinMotivo,
# MAGIC     OpCdPro,
# MAGIC     OpNmPro,
# MAGIC     OpNmPro_AB,
# MAGIC     OpCdModPro,
# MAGIC     OpInBndes,
# MAGIC     OpDsRecebiveis,
# MAGIC     OpInSubst,
# MAGIC     OpInOrig,
# MAGIC     OpNrContPri,
# MAGIC     OpCdRatTx,
# MAGIC     OpCdCategoria,
# MAGIC     OpDsCategoria,
# MAGIC     OpDsPecaBem,
# MAGIC     OpTxJrsPerman,
# MAGIC     OpInCobPerman,
# MAGIC     OpCdCondOpe,
# MAGIC     OpDsPlano,
# MAGIC     OpTxJrsCar,
# MAGIC     OpDsIndexCar,
# MAGIC     OpDsIndiceCar,
# MAGIC     OpPcIndiceCar,
# MAGIC     OpQtPrzCarDias,
# MAGIC     OpDtVencCar,
# MAGIC     GeCdView,     
# MAGIC     GeNrCpfCnpjBase,	
# MAGIC     GeCdTpPes,
# MAGIC     GeNmCtl,		
# MAGIC     GeNm,
# MAGIC     BfDtFatur,
# MAGIC     BfNrDuplicata,
# MAGIC     BfNrNf,
# MAGIC     BfNrChassis,
# MAGIC     BfNrSerie,
# MAGIC     BfDsPri,
# MAGIC     BfTpPri,
# MAGIC     BfCdSeg,
# MAGIC     BfNmMarca,
# MAGIC     BfCdAtvUti,
# MAGIC     BfDsAtvUti,
# MAGIC     BfCdCnaeUti,
# MAGIC     BfDtEntrega,
# MAGIC     PpCdView,
# MAGIC     PpCdAb,
# MAGIC     PpCdAbMatriz,
# MAGIC     PpNrCpfCnpj,
# MAGIC     PpNrCpfCnpjBase,
# MAGIC     PpCdTpPes,
# MAGIC     PpNm,
# MAGIC     PpCdRatKeyAcc,
# MAGIC     PpDtRatKeyAcc,
# MAGIC     PpDsMotKeyAcc,
# MAGIC     PpCdAtv,
# MAGIC     PpDsAtv,
# MAGIC     PpCdCnae,
# MAGIC     PsTpFluxo,
# MAGIC     PsNmCulPriRec,
# MAGIC     ScDt,
# MAGIC     ScNmModCnh,
# MAGIC     ScQtPtCnh,
# MAGIC     ScCdRatCnh,
# MAGIC     ScCdRatIni,
# MAGIC     RvNrCnpj,
# MAGIC     RvNrCnpjBase,
# MAGIC     RvInFundo,
# MAGIC     RvInPur,
# MAGIC     RvNrCtrLim,
# MAGIC     RvCdEmpFat,
# MAGIC     OpVlSdoBruto,
# MAGIC     OpInMig,
# MAGIC     OpDsStLib,
# MAGIC     1 AS OpInPortfolio,
# MAGIC     NULL AS OpVlSdoVencido,
# MAGIC     NULL AS OpVlSdoVencer,
# MAGIC     NULL AS OpVlVencido,
# MAGIC     NULL AS OpVlVencer,
# MAGIC     NULL AS OpVlSdoVencidoOn,
# MAGIC     NULL AS OpVlSdoVencerOn,
# MAGIC     NULL AS OpVlSdoVencidoOff,
# MAGIC     NULL AS OpVlSdoVencerOff,
# MAGIC     NULL AS OpInRetailWhs,
# MAGIC     OpNrContlink
# MAGIC FROM TMP__VIEW_CONTLIB;

# COMMAND ----------

