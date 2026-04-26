# Template_Docker_Spark<h1 align="center">⚡ Spark + SQL Server — Template</h1>

<p align="center">
  <img src="https://img.shields.io/badge/Apache%20Spark-3.x-E25A1C?logo=apachespark&logoColor=white" />
  <img src="https://img.shields.io/badge/SQL%20Server-2022-CC2927?logo=microsoft-sql-server&logoColor=white" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" />
  <img src="https://img.shields.io/badge/Python-3.9%2B-3776AB?logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/license-MIT-22c55e" />
</p>

<p align="center">
  Template de referência para conectar Apache Spark a um SQL Server local via JDBC.<br/>
  Inclui configuração Docker, padrões de leitura e escrita, UDFs e funções SQL nativas documentadas.
</p>

---

## 📁 Arquivos

| Arquivo | O que é |
|---|---|
| `spark_sqlserver_template.py` | Template principal — conexão JDBC, helpers, UDFs e exemplos |
| `docker-compose.yml` | SQL Server 2022 containerizado com volume persistente e healthcheck |
| `.env.example` | Modelo do arquivo de variáveis de ambiente |

---

## 🚀 Como usar

**1. Clone o repositório:**

```bash
git clone https://github.com/seu-usuario/seu-repo
cd seu-repo
```

**2. Crie o `.env` a partir do exemplo:**

```bash
cp .env.example .env
```

Edite o `.env` com sua senha:

```env
DB_PASSWORD=SuaSenhaForte123!
```

> ⚠️ A senha precisa ter maiúscula, número e caractere especial — requisito do SQL Server.

**3. Suba o container:**

```bash
docker compose up -d
```

**4. Instale os pré-requisitos Python:**

```bash
pip install pyspark python-dotenv
```

**5. Baixe o driver JDBC do SQL Server e coloque na raiz do projeto:**

```
https://aka.ms/mssql-jdbc
```

O arquivo esperado é `mssql-jdbc-12.4.2.jre11.jar`. Se usar outra versão, ajuste o `.config("spark.jars", ...)` no topo do template.

**6. Verifique se o Java está instalado:**

```bash
java -version
```

Se não estiver:

```bash
# Ubuntu/Debian
sudo apt install openjdk-11-jdk

# macOS
brew install openjdk@11
```

---

## 🔌 Conexão

A função `jdbc_url()` gera a URL de conexão para qualquer banco no mesmo servidor:

```python
jdbc_url("gym_db")
# → jdbc:sqlserver://localhost:1433;databaseName=gym_db;encrypt=false;trustServerCertificate=true;
```

`encrypt=false` e `trustServerCertificate=true` são necessários para conexões locais com Docker. Em produção, configure TLS e um certificado real.

As credenciais ficam em `JDBC_PROPS` e são lidas do `.env` — nunca hardcoded.

---

## 🛠️ Helpers disponíveis

### `registrar_view(database, tabela, view, ...)`

Lê uma tabela do SQL Server e registra como view temporária Spark. Depois disso, qualquer `spark.sql()` pode referenciar a view pelo nome como se fosse uma tabela real.

```python
# Leitura simples — um worker lê tudo
registrar_view("gym_db", "dbo.Aluno", "aluno")

# Leitura particionada — múltiplos workers em paralelo por faixa de ID
registrar_view("gym_db", "dbo.Treino", "treino",
               coluna_particao="ID_Treino", lower=1, upper=300)

spark.sql("SELECT COUNT(*) FROM aluno").show()
spark.sql("SELECT COUNT(*) FROM treino").show()
```

### `ler_query(database, query, view)`

Executa uma query diretamente no SQL Server (pushdown) e registra o resultado como view. O banco faz o trabalho pesado — o Spark só recebe o resultado filtrado.

```python
ler_query(
    "gym_db",
    "(SELECT * FROM dbo.Aluno WHERE Nome_Plano = 'Gold') t",
    "alunos_gold"
)
spark.sql("SELECT * FROM alunos_gold").show()
```

### `escrever_sql(query, database, tabela, mode)`

Executa uma query Spark SQL e escreve o resultado no SQL Server. O `.write.jdbc()` é uma **ação** — dispara a execução e faz o INSERT imediatamente.

```python
escrever_sql("""
    SELECT CPF_Aluno, Nome_Plano, COUNT(ID_Treino) AS Total_Treinos
    FROM aluno a LEFT JOIN treino t ON a.CPF_Aluno = t.CPF_Aluno
    GROUP BY CPF_Aluno, Nome_Plano
""", "gym_dw", "dbo.Dim_Aluno")
```

### `escrever_df(df, database, tabela, mode)`

Escreve um DataFrame diretamente, sem passar por `spark.sql()`.

```python
df_limpo = df_raw.filter(F.col("ativo") == True)
escrever_df(df_limpo, "gym_dw", "dbo.Dim_Aluno")
```

**Modos de escrita disponíveis:**

| Mode | Comportamento |
|---|---|
| `append` | Insere sem apagar dados existentes — use sempre em DW |
| `overwrite` | Dropa e recria a tabela — **perde constraints, índices e FKs** |
| `ignore` | Não faz nada se a tabela já tiver dados |
| `error` | Lança erro se a tabela já existir (padrão do Spark) |

---

## 🐍 UDFs

UDFs Python precisam ser registradas para ficarem disponíveis dentro de `spark.sql()`:

```python
# Registro — disponível em spark.sql()
spark.udf.register("nome_no_sql", funcao_python, TipoRetorno)

# Uso dentro de spark.sql()
spark.sql("SELECT nome_no_sql(coluna) FROM tabela")

# Para usar na API Python (withColumn / select), registre com F.udf()
udf_fn = F.udf(funcao_python, TipoRetorno)
df.withColumn("nova_col", udf_fn(F.col("coluna")))
```

> Prefira sempre funções nativas do Spark (`YEAR()`, `UPPER()`, `COALESCE()`, etc.) — UDFs Python serializam dados entre JVM e Python por linha, o que tem custo. Use UDF apenas quando não existir equivalente nativo.

---

## 📋 Funções SQL nativas — referência rápida

Todas funcionam em `spark.sql()` e na API Python via `F.<funcao>()`.

**Data e tempo**

```sql
YEAR(col)               -- extrai o ano
MONTH(col)              -- extrai o mês (1–12)
DAY(col)                -- extrai o dia
DAYOFWEEK(col)          -- dia da semana (1=Dom, 7=Sáb)
DATEDIFF(col1, col2)    -- diferença em dias
CURRENT_DATE()          -- data de hoje
CAST(col AS DATE)       -- converte TIMESTAMP para DATE
DATE_FORMAT(col, 'yyyy-MM-dd')  -- formata data como string
```

**String**

```sql
UPPER(col) / LOWER(col)           -- maiúscula / minúscula
TRIM(col)                         -- remove espaços nas bordas
CONCAT(col1, ' ', col2)           -- concatena
SUBSTRING(col, pos, len)          -- substring
REGEXP_REPLACE(col, padrao, rep)  -- substitui com regex
LENGTH(col)                       -- tamanho da string
```

**Nulos**

```sql
COALESCE(col1, col2, valor)  -- primeiro não nulo da lista
IFNULL(col, valor)           -- substitui nulo por valor
NULLIF(col, valor)           -- retorna nulo se col == valor
IS NULL / IS NOT NULL        -- filtros de nulo
```

**Agregação**

```sql
COUNT(*) / COUNT(col)     -- contagem
COUNT(DISTINCT col)       -- contagem de únicos
SUM(col) / AVG(col)       -- soma / média
MIN(col) / MAX(col)       -- mínimo / máximo
COLLECT_LIST(col)         -- agrega valores em array
```

**Window functions**

```sql
ROW_NUMBER() OVER (PARTITION BY x ORDER BY y)
RANK()       OVER (PARTITION BY x ORDER BY y)
DENSE_RANK() OVER (PARTITION BY x ORDER BY y)
LAG(col, n)  OVER (ORDER BY y)      -- valor n linhas atrás
LEAD(col, n) OVER (ORDER BY y)      -- valor n linhas à frente
SUM(col)     OVER (PARTITION BY x)  -- soma por grupo sem GROUP BY
```

---

## 💡 Padrões importantes

### Lazy evaluation

Transformações (`SELECT`, `JOIN`, `GROUP BY`) não executam imediatamente — o Spark só monta o plano. A execução acontece quando uma **ação** é chamada:

```python
spark.sql("SELECT ...")              # lazy — nada executa
.createOrReplaceTempView("view")     # lazy — só registra o plano

spark.sql("SELECT COUNT(*) ...").show()   # ação — executa agora
df.write.jdbc(...)                        # ação — executa e escreve no banco
df.collect()                              # ação — traz para o driver
```

### IDENTITY e Surrogate Keys

Quando o SQL Server gera SKs via `IDENTITY`, o Spark não tem acesso a esses valores antes da escrita. O padrão correto é escrever a dimensão e ler de volta:

```python
# 1. Escreve — IDENTITY gera os SKs no banco agora
escrever_sql("SELECT ...", "gym_dw", "dbo.Dim_Aluno")

# 2. Lê de volta — SKs só existem a partir daqui
registrar_view("gym_dw", "dbo.Dim_Aluno", "sk_aluno")

# 3. Usa os SKs no JOIN
spark.sql("""
    SELECT CAST(a.SK_Aluno AS INT), v.ID_Produto
    FROM staging v
    LEFT JOIN sk_aluno a ON v.CPF_Aluno = a.CPF_Aluno
    WHERE a.SK_Aluno IS NOT NULL
""")
```

### CAST antes de JOIN em colunas de data

O JDBC pode trazer colunas `DATE` do SQL Server como `TIMESTAMP`. Comparar tipos diferentes causa falha silenciosa no JOIN — todos os resultados ficam nulos:

```sql
-- sem CAST: pode falhar silenciosamente se os tipos não batem
ON v.Data_Compra = d.Data

-- com CAST: garante que os tipos batem
ON CAST(v.Data_Compra AS DATE) = d.Data
```

### Particionamento com min/max real

```python
# Consulta o intervalo real antes de particionar
lower, upper = exemplo_min_max_para_particao("gym_db", "dbo.Treino", "ID_Treino")

registrar_view("gym_db", "dbo.Treino", "treino",
               coluna_particao="ID_Treino", lower=lower, upper=upper)
```

---

## 🐳 Docker — comandos úteis

```bash
docker compose up -d          # sobe o container em background
docker compose down           # para e remove o container
docker compose down -v        # para, remove e apaga os dados (volume)
docker ps                     # lista containers rodando
docker logs gym_sqlserver     # vê os logs do SQL Server
```

> O SQL Server demora ~30 segundos para iniciar. O healthcheck do `docker-compose.yml` aguarda esse tempo antes de começar a testar a conexão.

---

## ⚙️ Configurações da SparkSession

```python
SparkSession.builder
    .config("spark.jars", "mssql-jdbc-12.4.2.jre11.jar")  # driver JDBC
    .config("spark.sql.shuffle.partitions", "8")           # reduz o padrão de 200
    # .config("spark.executor.memory", "2g")               # memória por executor
    # .config("spark.driver.memory",   "2g")               # memória do driver
```

`shuffle.partitions` controla quantas partições o Spark cria após operações de shuffle (JOIN, GROUP BY). O padrão é 200 — excessivo para volumes pequenos. Use entre 4 e 16 para desenvolvimento local.