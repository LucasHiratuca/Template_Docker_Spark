"""
================================================================================
TEMPLATE — Apache Spark + SQL Server via JDBC + Spark SQL
================================================================================

PRÉ-REQUISITOS:
  1. Java 11+  →  sudo apt install openjdk-11-jdk  (ou brew install openjdk@11)
  2. Driver JDBC do SQL Server:
       https://aka.ms/mssql-jdbc
       Coloque o .jar na raiz do projeto.
  3. pip install pyspark python-dotenv

.env esperado na raiz:
  DB_PASSWORD=SuaSenha123!
  DB_USER=sa                   (opcional, padrão: sa)
  DB_HOST=localhost             (opcional, padrão: localhost)
  DB_PORT=1433                  (opcional, padrão: 1433)
================================================================================
"""

import os
import random
from datetime import date, timedelta
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, IntegerType, StringType,
    DoubleType, BooleanType, LongType,
)
from dotenv import load_dotenv

load_dotenv()

# ============================================
# CONFIGURAÇÃO DE CONEXÃO
# ============================================
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_USER     = os.getenv("DB_USER",  "sa")
DB_HOST     = os.getenv("DB_HOST",  "localhost")
DB_PORT     = os.getenv("DB_PORT",  "1433")

def jdbc_url(database: str) -> str:
    """
    Gera a JDBC URL para um banco específico no mesmo servidor.

    encrypt=false             → desliga TLS (necessário em ambiente local/Docker)
    trustServerCertificate    → aceita certificado auto-assinado
    Em produção: encrypt=true e configure um certificado real.
    """
    return (
        f"jdbc:sqlserver://{DB_HOST}:{DB_PORT};"
        f"databaseName={database};"
        f"encrypt=false;"
        f"trustServerCertificate=true;"
    )

JDBC_PROPS = {
    "user":     DB_USER,
    "password": DB_PASSWORD,
    "driver":   "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    # "batchsize": "10000",  # opcional: controla tamanho do batch na escrita
}

# ============================================
# SPARKSESSION
#
# getOrCreate() → reutiliza sessão se já existir,
# útil para rodar em notebooks ou re-execuções.
#
# shuffle.partitions → reduz o padrão de 200
# para algo adequado ao volume do projeto.
# Regra prática: 2x–4x o número de cores locais.
#
# spark.jars → caminho para o .jar do driver.
# Ajuste o nome do arquivo se usar outra versão.
# ============================================
spark = (
    SparkSession.builder
    .appName("meu_projeto")
    .config("spark.jars", "mssql-jdbc-12.4.2.jre11.jar")
    .config("spark.sql.shuffle.partitions", "8")
    # .config("spark.executor.memory", "2g")   # opcional: memória por executor
    # .config("spark.driver.memory",   "2g")   # opcional: memória do driver
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")  # reduz o log verboso do Spark


# ================================================================================
# HELPERS DE LEITURA E ESCRITA
# ================================================================================

def registrar_view(
    database: str,
    tabela: str,
    view: str,
    coluna_particao: str = None,
    lower: int = None,
    upper: int = None,
    num_particoes: int = 4,
) -> None:
    """
    Lê uma tabela do SQL Server via JDBC e registra como view temporária Spark.

    A view fica acessível por spark.sql() como se fosse uma tabela normal.
    Ela existe apenas durante a sessão Spark — não persiste em disco nem no banco.

    LEITURA SIMPLES (sem partição):
        Use para tabelas pequenas ou sem coluna numérica sequencial.
        Um único worker lê tudo.

    LEITURA PARTICIONADA (com coluna_particao + lower + upper):
        Use para tabelas maiores com PK numérica (INT IDENTITY).
        O Spark divide o intervalo [lower, upper] em `num_particoes` ranges
        e cada worker lê o seu em paralelo via JDBC.

        ATENÇÃO: lower e upper são dicas de intervalo, não filtros.
        IDs fora do range ainda são lidos, mas caem numa única partição.
        Para particionamento preciso, passe o min/max real da tabela.
    """
    url = jdbc_url(database)

    if coluna_particao and lower is not None and upper is not None:
        df = spark.read.jdbc(
            url=url,
            table=tabela,
            column=coluna_particao,
            lowerBound=lower,
            upperBound=upper,
            numPartitions=num_particoes,
            properties=JDBC_PROPS,
        )
    else:
        df = spark.read.jdbc(
            url=url,
            table=tabela,
            properties=JDBC_PROPS,
        )

    df.createOrReplaceTempView(view)


def ler_query(database: str, query: str, view: str) -> None:
    """
    Executa uma query SQL diretamente no SQL Server (pushdown)
    e registra o resultado como view temporária Spark.

    O SQL Server executa a query — o Spark só recebe o resultado.
    Útil para filtrar ou agregar antes de trazer os dados para o Spark.

    Exemplo:
        ler_query("gym_db", "(SELECT * FROM dbo.Aluno WHERE Nome_Plano = 'Gold') t", "alunos_gold")
        spark.sql("SELECT COUNT(*) FROM alunos_gold").show()
    """
    url = jdbc_url(database)
    df  = spark.read.jdbc(url=url, table=query, properties=JDBC_PROPS)
    df.createOrReplaceTempView(view)


def escrever_sql(
    query: str,
    database: str,
    tabela: str,
    mode: str = "append",
) -> None:
    """
    Executa uma query Spark SQL e escreve o resultado no SQL Server via JDBC.

    spark.sql(query) → lazy (só monta o plano)
    .write.jdbc(...)  → ação — dispara a execução e faz o INSERT imediatamente.

    Modos disponíveis:
        "append"    → insere sem apagar dados existentes (use sempre em DW)
        "overwrite" → dropa e recria a tabela (PERDE constraints, índices e FKs)
        "ignore"    → não faz nada se a tabela já tiver dados
        "error"     → lança erro se a tabela já existir (padrão do Spark)
    """
    (
        spark.sql(query)
        .write
        .jdbc(
            url=jdbc_url(database),
            table=tabela,
            mode=mode,
            properties=JDBC_PROPS,
        )
    )


def escrever_df(
    df,
    database: str,
    tabela: str,
    mode: str = "append",
) -> None:
    """
    Escreve um DataFrame diretamente no SQL Server, sem passar por spark.sql().
    Use quando o DataFrame já está pronto e você não quer escrever uma query.

    Exemplo:
        df_limpo = df_raw.filter(F.col("ativo") == True)
        escrever_df(df_limpo, "gym_dw", "dbo.Dim_Aluno")
    """
    (
        df.write
        .jdbc(
            url=jdbc_url(database),
            table=tabela,
            mode=mode,
            properties=JDBC_PROPS,
        )
    )


# ================================================================================
# UDFs — USER DEFINED FUNCTIONS
# ================================================================================
#
# F.udf()              → disponível apenas na API Python (withColumn, select)
# spark.udf.register() → disponível dentro de spark.sql() como função SQL
#
# Custo: UDFs Python serializam dados entre JVM e Python por linha.
# Prefira funções nativas do Spark (F.year, F.upper, F.col, etc.) quando possível.
# Use UDF apenas quando não existir equivalente nativo.
# ================================================================================

# --- Exemplos de funções Python para virar UDF ---

def _exemplo_data_aleatoria() -> date:
    inicio = date(2024, 1, 1)
    delta  = (date.today() - inicio).days
    return inicio + timedelta(days=random.randint(0, delta))

def _exemplo_dia_semana_pt(d: date) -> str:
    nomes = {0: "Segunda-feira", 1: "Terça-feira", 2: "Quarta-feira",
             3: "Quinta-feira",  4: "Sexta-feira", 5: "Sábado", 6: "Domingo"}
    return nomes[d.weekday()]

def _exemplo_capitalizar(s: str) -> str:
    return s.strip().title() if s else None

def _exemplo_cpf_valido(cpf: str) -> bool:
    return bool(cpf and len(cpf.replace(".", "").replace("-", "")) == 11)

# --- Registro das UDFs para uso em spark.sql() ---
#
# Sintaxe: spark.udf.register("nome_no_sql", funcao_python, TipoRetorno)
# Depois de registrado: spark.sql("SELECT nome_no_sql(coluna) FROM tabela")

spark.udf.register("gerar_data",    _exemplo_data_aleatoria,  DateType())
spark.udf.register("dia_semana_pt", _exemplo_dia_semana_pt,   StringType())
spark.udf.register("capitalizar",   _exemplo_capitalizar,     StringType())
spark.udf.register("cpf_valido",    _exemplo_cpf_valido,      BooleanType())

# --- UDFs para API Python (withColumn / select) ---
udf_data_aleatoria = F.udf(_exemplo_data_aleatoria, DateType())
udf_dia_semana_pt  = F.udf(_exemplo_dia_semana_pt,  StringType())
udf_capitalizar    = F.udf(_exemplo_capitalizar,    StringType())


# ================================================================================
# REFERÊNCIA — FUNÇÕES NATIVAS DO SPARK SQL MAIS ÚTEIS
# ================================================================================
#
# Todas funcionam em spark.sql() e na API Python (via F.<funcao>).
# Não têm custo de serialização — rodam na JVM diretamente.
#
# DATA E TEMPO:
#   YEAR(col)            → extrai o ano
#   MONTH(col)           → extrai o mês (1–12)
#   DAY(col) / DAYOFMONTH(col) → extrai o dia
#   DAYOFWEEK(col)       → dia da semana (1=Dom, 7=Sáb)
#   DATE_FORMAT(col, 'yyyy-MM-dd') → formata data como string
#   DATEDIFF(col1, col2) → diferença em dias entre duas datas
#   ADD_MONTHS(col, n)   → adiciona n meses à data
#   CURRENT_DATE()       → data de hoje
#   CURRENT_TIMESTAMP()  → timestamp atual
#   TO_DATE(col, fmt)    → converte string para DATE
#   CAST(col AS DATE)    → cast de TIMESTAMP para DATE
#
# STRING:
#   UPPER(col) / LOWER(col)        → maiúscula / minúscula
#   TRIM(col)                      → remove espaços nas bordas
#   CONCAT(col1, ' ', col2)        → concatena
#   SUBSTRING(col, pos, len)       → substring
#   REGEXP_REPLACE(col, pat, rep)  → substitui com regex
#   LENGTH(col)                    → tamanho da string
#   LIKE / ILIKE                   → busca com padrão (% e _)
#
# NULOS:
#   COALESCE(col1, col2, valor)    → primeiro não nulo da lista
#   IFNULL(col, valor)             → substitui nulo por valor
#   NULLIF(col, valor)             → retorna nulo se col == valor
#   IS NULL / IS NOT NULL          → filtros de nulo
#
# AGREGAÇÃO:
#   COUNT(col) / COUNT(*)          → contagem
#   COUNT(DISTINCT col)            → contagem de únicos
#   SUM(col)                       → soma
#   AVG(col)                       → média
#   MIN(col) / MAX(col)            → mínimo / máximo
#   COLLECT_LIST(col)              → agrega valores em array
#   COLLECT_SET(col)               → agrega valores únicos em array
#
# JANELA (WINDOW FUNCTIONS):
#   ROW_NUMBER() OVER (PARTITION BY x ORDER BY y)
#   RANK()       OVER (PARTITION BY x ORDER BY y)
#   DENSE_RANK() OVER (PARTITION BY x ORDER BY y)
#   LAG(col, n)  OVER (ORDER BY y) → valor n linhas atrás
#   LEAD(col, n) OVER (ORDER BY y) → valor n linhas à frente
#   SUM(col)     OVER (PARTITION BY x) → soma por grupo sem GROUP BY
#
# CONDICIONAL:
#   CASE WHEN cond THEN val ELSE outro END
#   IF(cond, val_true, val_false)
#
# TIPO:
#   CAST(col AS INT / BIGINT / DATE / STRING / DOUBLE / BOOLEAN)
#
# ================================================================================


# ================================================================================
# EXEMPLOS DE PADRÕES COMUNS
# ================================================================================

def exemplo_leitura_e_contagem():
    """Lê uma tabela e exibe a contagem."""
    registrar_view("gym_db", "dbo.Aluno", "aluno")
    total = spark.sql("SELECT COUNT(*) AS n FROM aluno").first().n
    print(f"Total de alunos: {total}")


def exemplo_join_e_agregacao():
    """JOIN entre duas tabelas com agregação."""
    registrar_view("gym_db", "dbo.Aluno",  "aluno")
    registrar_view("gym_db", "dbo.Treino", "treino",
                   coluna_particao="ID_Treino", lower=1, upper=300)

    spark.sql("""
        SELECT
            a.CPF_Aluno,
            a.Nome_Plano,
            COALESCE(COUNT(t.ID_Treino), 0) AS Total_Treinos
        FROM aluno a
        LEFT JOIN treino t ON a.CPF_Aluno = t.CPF_Aluno
        GROUP BY a.CPF_Aluno, a.Nome_Plano
        ORDER BY Total_Treinos DESC
    """).show(10, truncate=False)


def exemplo_window_function():
    """Ranking de alunos por treinos usando Window Function."""
    spark.sql("""
        SELECT
            CPF_Aluno,
            Nome_Plano,
            Total_Treinos,
            RANK() OVER (PARTITION BY Nome_Plano ORDER BY Total_Treinos DESC) AS Rank_no_Plano
        FROM (
            SELECT
                a.CPF_Aluno,
                a.Nome_Plano,
                COUNT(t.ID_Treino) AS Total_Treinos
            FROM aluno a
            LEFT JOIN treino t ON a.CPF_Aluno = t.CPF_Aluno
            GROUP BY a.CPF_Aluno, a.Nome_Plano
        ) sub
    """).show(truncate=False)


def exemplo_filtro_e_deduplicacao():
    """Filtra, remove duplicatas e faz cast."""
    spark.sql("""
        SELECT DISTINCT
            CAST(ID_Produto AS INT)          AS ID_Produto,
            UPPER(TRIM(Nome_Produto))        AS Nome_Produto,
            CAST(Preco_Unitario AS DOUBLE)   AS Preco_Unitario
        FROM produto
        WHERE Preco_Unitario > 0
          AND Nome_Produto IS NOT NULL
    """).show(truncate=False)


def exemplo_udf_em_sql():
    """Usa UDF registrada dentro de spark.sql()."""
    spark.sql("""
        SELECT
            ID_Produto,
            CPF_Aluno,
            Quantidade_Comprada,
            gerar_data()                            AS Data_Compra,
            dia_semana_pt(gerar_data())             AS Dia_Semana,
            capitalizar(CAST(CPF_Aluno AS STRING))  AS CPF_Formatado
        FROM produto_aluno
    """).show(truncate=False)


def exemplo_udf_em_api_python(df):
    """Usa UDF na API Python com withColumn."""
    return (
        df
        .withColumn("Data_Compra", udf_data_aleatoria())
        .withColumn("Dia_Semana",  udf_dia_semana_pt(F.col("Data_Compra")))
        .withColumn("Nome_Upper",  F.upper(F.col("Nome_Produto")))  # nativa, sem UDF
    )


def exemplo_view_intermediaria():
    """
    Cria uma view intermediária em memória e a reutiliza em queries posteriores.
    Útil para staging — evita repetir a mesma subquery várias vezes.
    """
    spark.sql("""
        SELECT
            ID_Produto,
            CPF_Aluno,
            Quantidade_Comprada,
            gerar_data() AS Data_Compra
        FROM produto_aluno
    """).createOrReplaceTempView("staging_vendas")

    # reutiliza "staging_vendas" nas duas queries abaixo sem recalcular
    spark.sql("SELECT COUNT(*) AS total FROM staging_vendas").show()
    spark.sql("SELECT DISTINCT Data_Compra FROM staging_vendas ORDER BY Data_Compra").show()


def exemplo_escrever_e_ler_sk():
    """
    Padrão para quando o banco gera SKs via IDENTITY:
    escreve a dimensão → lê de volta → usa os SKs no JOIN da fato.
    """
    # 1. Escreve — IDENTITY gera os SKs agora
    escrever_sql("""
        SELECT CPF_Aluno, Nome_Plano, CPF_Personal
        FROM aluno
    """, "gym_dw", "dbo.Dim_Aluno")

    # 2. Lê de volta para pegar os SKs gerados
    registrar_view("gym_dw", "dbo.Dim_Aluno", "sk_aluno")

    # 3. Usa os SKs no JOIN
    spark.sql("""
        SELECT
            CAST(a.SK_Aluno AS INT) AS SK_Aluno,
            v.ID_Produto,
            v.Quantidade_Comprada
        FROM staging_vendas v
        LEFT JOIN sk_aluno a ON v.CPF_Aluno = a.CPF_Aluno
        WHERE a.SK_Aluno IS NOT NULL
    """).show(truncate=False)


def exemplo_min_max_para_particao(database: str, tabela: str, coluna: str):
    """
    Consulta o min e max real de uma coluna antes de particionar.
    Garante que o particionamento seja preciso, sem partições vazias.
    """
    url = jdbc_url(database)
    bounds = (
        spark.read.jdbc(url=url, table=tabela, properties=JDBC_PROPS)
        .agg(F.min(coluna).alias("lower"), F.max(coluna).alias("upper"))
        .first()
    )
    print(f"Bounds para {coluna}: lower={bounds.lower}, upper={bounds.upper}")
    return bounds.lower, bounds.upper


# ================================================================================
# EXECUÇÃO
# ================================================================================
if __name__ == "__main__":
    try:
        print("Template carregado. Chame as funções de exemplo ou implemente seu pipeline.")

        # Exemplo de uso:
        # registrar_view("gym_db", "dbo.Aluno", "aluno")
        # spark.sql("SELECT * FROM aluno LIMIT 5").show()

    except Exception as e:
        print(f"\n❌ ERRO: {e}")
        raise
    finally:
        spark.stop()
        print("\n🔒 SparkSession encerrada")