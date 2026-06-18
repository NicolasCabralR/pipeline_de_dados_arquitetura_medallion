# Pipeline de Dados — Arquitetura Medallion

![Python](https://img.shields.io/badge/Python-3.9+-3776AB?style=flat&logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-336791?style=flat&logo=postgresql&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.x-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-DDL%20%2B%20DML-orange?style=flat)
![Status](https://img.shields.io/badge/Status-Concluido-green?style=flat)

Pipeline de dados completo construido com Python, SQL e Apache Airflow, seguindo a arquitetura **Medallion** (RAW > SILVER > GOLD). Os dados sao extraidos da API publica JSONPlaceholder, transformados em camadas e agregados para analise.

---

## Arquitetura

```
API REST  --->  RAW (bruto)  --->  SILVER (limpo)  --->  GOLD (agregado)
```

| Camada | Descricao |
|--------|-----------|
| RAW | Dados brutos extraidos da API, sem nenhuma transformacao |
| SILVER | Dados limpos, padronizados e com campos renomeados |
| GOLD | Dados agregados e prontos para consumo analitico |

---

## Stack Utilizada

- **Python 3.9+** - Extracao e transformacao de dados
- **PostgreSQL** - Banco de dados relacional
- **Apache Airflow 2.x** - Orquestracao do pipeline
- **Pandas** - Manipulacao de DataFrames
- **Requests** - Consumo da API REST
- **SQL** - DDL + DML com CTEs e Window Functions

---

## Estrutura do Projeto

```
teste-tecnico-dados/
├── README.md
├── requirements.txt
├── .gitignore
├── dags/
│   ├── dag_raw_extract.py
│   ├── dag_silver_transform.py
│   └── dag_gold_aggregate.py
├── src/
│   ├── __init__.py
│   └── extract_api.py
└── scripts/
    ├── 01_create_raw_tables.sql
    ├── 02_create_silver_tables.sql
    ├── 03_create_gold_tables.sql
    ├── transformations/
    │   ├── raw_to_silver_usuarios.sql
    │   ├── raw_to_silver_posts.sql
    │   └── silver_to_gold_metricas.sql
    └── data_quality/
        ├── check_usuarios_email.sql
        ├── check_posts_duplicados.sql
        └── check_contagem_registros.sql
```

---

## Como Executar

### 1. Instalar dependencias

```bash
pip install -r requirements.txt
```

### 2. Criar o banco de dados (PostgreSQL)

Execute os scripts na ordem no pgAdmin ou psql:

```bash
scripts/01_create_raw_tables.sql
scripts/02_create_silver_tables.sql
scripts/03_create_gold_tables.sql
```

### 3. Testar a extracao da API

```bash
python -c "from src.extract_api import extract_usuarios, extract_posts; print(extract_usuarios())"
```

### 4. Iniciar o Airflow

```bash
airflow db init
airflow scheduler &
airflow webserver
```

Acesse http://localhost:8080 e ative as DAGs na ordem:
1. `etl_raw_extract` - executa as 6h00
2. `etl_silver_transform` - executa as 6h30
3. `etl_gold_aggregate` - executa as 7h00

---

## DAGs do Pipeline

```
etl_raw_extract (6h00)
  start --> [extract_usuarios, extract_posts] --> end

etl_silver_transform (6h30)
  start --> [transform_usuarios, transform_posts] --> end

etl_gold_aggregate (7h00)
  start --> create_metricas_usuario --> end
```

---

## Destaques Tecnicos

### Query Gold — CTE + Window Function + JOIN

```sql
WITH posts_numerados AS (
    SELECT post_id, user_id, titulo, qtd_palavras_titulo,
        ROW_NUMBER() OVER (
            PARTITION BY user_id ORDER BY post_id ASC
        ) AS rn
    FROM silver_posts
),
metricas AS (
    SELECT user_id,
        COUNT(*)                                AS total_posts,
        AVG(qtd_palavras_titulo)                AS media_palavras_titulo,
        MAX(CASE WHEN rn = 1 THEN titulo END)   AS primeiro_post_titulo
    FROM posts_numerados
    GROUP BY user_id
)
INSERT INTO gold_metricas_usuario
SELECT u.user_id, u.nome_completo AS nome_usuario, u.cidade, u.empresa,
       m.total_posts, m.media_palavras_titulo, m.primeiro_post_titulo,
       CURRENT_DATE AS dt_processamento
FROM silver_usuarios u
JOIN metricas m ON u.user_id = m.user_id;
```

### Python — Flatten de estrutura aninhada

```python
def flatten_usuario(usuario: dict) -> dict:
    return {
        'id':              usuario['id'],
        'name':            usuario['name'],
        'address_city':    usuario['address']['city'],
        'company_name':    usuario['company']['name'],
        # ...
    }
```

---

## Data Quality

| Check | O que valida |
|-------|-------------|
| check_usuarios_email.sql | Emails sem @ |
| check_posts_duplicados.sql | IDs duplicados na camada SILVER |
| check_contagem_registros.sql | Consistencia de registros entre camadas |

---

## Fonte de Dados

API publica JSONPlaceholder (https://jsonplaceholder.typicode.com) sem autenticacao:
- GET /users - 10 usuarios com dados aninhados
- GET /posts - 100 posts associados aos usuarios

---

## Autor

**Nicolas Cabral**
- GitHub: https://github.com/NicolasCabralR
- LinkedIn: https://linkedin.com/in/nicolas-cabral-844438235
- Email: nicolas.cabralr@outlook.com

> Projeto desenvolvido como parte do portfolio de dados — demonstra modelagem em camadas, SQL avancado, extracao via API e orquestracao com Airflow.
