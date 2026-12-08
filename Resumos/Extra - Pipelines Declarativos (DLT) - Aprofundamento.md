# Aprofundamento: Pipelines Declarativos (ex-Delta Live Tables / DLT)

> Material extra que aprofunda a pasta de aulas `08 - Pipelines Declarativos - DLT`. O assunto cai principalmente nos domínios **D2 (Ingestão, 21%)** e **D3 (Transformação e Modelagem, 22%)**, e aparece em **D4 (Jobs)** e **D6 (Monitoramento)**.
> Nomenclatura conferida na documentação oficial da Databricks em 08/12/2026. Questões de prática: [`Questoes/Extra - Questoes Pipelines Declarativos (DLT)`](../Questoes/Extra%20-%20Questoes%20Pipelines%20Declarativos%20(DLT).md).

---

## 0. Nomes: o mesmo produto, quatro nomes

| Época | Nome | Onde você ainda vê |
|---|---|---|
| até 2025 | **Delta Live Tables (DLT)** | Questões antigas, cursos, `import dlt` |
| meados de 2025 | **Lakeflow Declarative Pipelines (LDP)** | URLs da doc (`/ldp/`), blogs |
| fim de 2025 | **Lakeflow Spark Declarative Pipelines (SDP)** | Guia do exame, material oficial de treinamento |
| doc atual (dez/2026) | **Lakeflow pipelines** (extensão do **Apache Spark Declarative Pipelines**, open source) | Páginas da documentação |

**Para a prova:** trate todos como sinônimos. Se a questão falar em "DLT", "pipeline declarativo" ou "Lakeflow pipeline", é o mesmo recurso.

Mudanças de sintaxe que acompanharam os nomes:

| Antigo (ainda funciona) | Atual (recomendado) |
|---|---|
| `import dlt` | `from pyspark import pipelines as dp` |
| `@dlt.table` (lendo com `spark.readStream`) | `@dp.table` → streaming table |
| `@dlt.table` (lendo com `spark.read`) | `@dp.materialized_view` |
| `@dlt.view` | `@dp.temporary_view` |
| `dlt.apply_changes(...)` | `dp.create_auto_cdc_flow(...)` |
| `APPLY CHANGES INTO` | `AUTO CDC INTO` (mesma sintaxe) |
| `CREATE OR REFRESH LIVE TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` |
| `CREATE OR REFRESH STREAMING LIVE TABLE` | `CREATE OR REFRESH STREAMING TABLE` |
| `cloud_files('path', 'json')` | `read_files('path', format => 'json')` |
| `LIVE.minha_tabela` | `minha_tabela` (ou nome totalmente qualificado) |

> ⚠️ O notebook `08/5 - Pipeline DLT` do curso usa a sintaxe antiga (`STREAMING LIVE TABLE`, `cloud_files`, `LIVE.`). Ela ainda roda, e a prova pode mostrá-la. Saiba ler as duas.

---

## 1. Ideia central: declarativo x imperativo

- **Imperativo** (Spark puro, Structured Streaming): você escreve *como* fazer. Ordem de execução, checkpoints, retries, `MERGE`, criação de tabela, cluster.
- **Declarativo** (pipeline): você escreve *o que* cada tabela deve conter (uma query). O motor:
  - monta o **DAG** de dependências sozinho, lendo as referências entre as queries;
  - cria e atualiza as tabelas no **Unity Catalog**;
  - gerencia **checkpoints**, **retries**, compute (serverless ou cluster) e **paralelismo**;
  - aplica **qualidade de dados** (expectations) e registra tudo no **event log**.

A **ordem das células/arquivos não importa**: o motor resolve a ordem pelo DAG.

Componentes de um pipeline:

| Conceito | O que é |
|---|---|
| **Pipeline** | Unidade de desenvolvimento e execução. Agrupa os arquivos de código-fonte (SQL e/ou Python) |
| **Flow** | Etapa que lê uma fonte, aplica lógica e grava num destino (append flow, update flow, AUTO CDC flow, flow de MV) |
| **Streaming table** | Tabela gerenciada do UC, destino de streaming |
| **Materialized view** | Tabela gerenciada do UC, destino batch, resultado sempre recalculado/atualizado |
| **View temporária** | Lógica intermediária, não é publicada no catálogo |
| **Sink** | Destino externo de streaming: Kafka, Event Hubs, tabela Delta externa, fonte Python customizada |
| **Expectation** | Regra de qualidade (expressão booleana SQL) sobre um dataset |
| **Update** | Uma execução do pipeline |

---

## 2. Streaming table x Materialized view x View

| | **Streaming table** | **Materialized view** | **View temporária** |
|---|---|---|---|
| Processa | Só o que é **novo** (incremental, cada linha **uma vez**) | O **resultado completo** da query, sempre correto | Nada, é calculada quando lida |
| Fonte ideal | **Append-only**: arquivos (Auto Loader), Kafka, tabela que só recebe insert | Qualquer tabela, inclusive com update/delete | Qualquer |
| Uso típico | **Bronze**, ingestão, Silver simples, destino de **AUTO CDC** | **Gold**: agregações, joins, dimensões | Passo intermediário que não precisa existir no catálogo |
| SQL | `CREATE OR REFRESH STREAMING TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` | `CREATE TEMPORARY VIEW` |
| Python | `@dp.table` + `spark.readStream` | `@dp.materialized_view` + `spark.read` | `@dp.temporary_view` |
| Leitura da fonte | `STREAM(tabela)` / `STREAM read_files(...)` | sem `STREAM` | — |
| Publicada no UC? | Sim | Sim | Não |

Pontos que a prova explora:
- Uma **streaming table** não "vê" mudanças antigas na fonte. Se você corrige uma linha já processada na origem, ela **não** é reprocessada (só com **full refresh**).
- Se a fonte de uma streaming table recebe **UPDATE/DELETE**, o stream falha. Soluções: ler com a opção `skipChangeCommits`, ou usar **materialized view**.
- **Agregações sobre todo o histórico** e **joins com dimensões que mudam** → materialized view, para que o resultado fique correto.
- A MV tenta atualizar **incrementalmente** (em serverless). Quando não dá, recalcula tudo. O resultado é o mesmo; muda o custo.
- Você **não** faz `INSERT`/`UPDATE` manual numa MV: o conteúdo é definido pela query.

---

## 3. Sintaxe SQL

```sql
-- BRONZE: streaming table com Auto Loader (read_files em modo STREAM = Auto Loader)
CREATE OR REFRESH STREAMING TABLE vendas.bronze.pedidos_raw
COMMENT 'Pedidos brutos do volume de landing'
AS SELECT
     *,
     current_timestamp()    AS ingestao_ts,
     _metadata.file_path    AS arquivo_origem
   FROM STREAM read_files(
     '/Volumes/vendas/bronze/landing/pedidos/',
     format => 'json'
   );

-- SILVER: streaming table lendo outra tabela do pipeline, com expectations
CREATE OR REFRESH STREAMING TABLE vendas.silver.pedidos (
  CONSTRAINT id_valido    EXPECT (pedido_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valor_valido EXPECT (valor > 0)              ON VIOLATION DROP ROW,
  CONSTRAINT data_ok      EXPECT (data_pedido >= '2020-01-01')          -- só avisa
)
AS SELECT pedido_id, cliente_id, CAST(valor AS DECIMAL(10,2)) AS valor, data_pedido
   FROM STREAM(vendas.bronze.pedidos_raw);

-- GOLD: materialized view (sem STREAM)
CREATE OR REFRESH MATERIALIZED VIEW vendas.gold.receita_diaria
AS SELECT data_pedido, SUM(valor) AS receita, COUNT(DISTINCT pedido_id) AS pedidos
   FROM vendas.silver.pedidos
   GROUP BY data_pedido;

-- View temporária (não vai para o catálogo)
CREATE TEMPORARY VIEW pedidos_validos AS
SELECT * FROM vendas.silver.pedidos WHERE valor < 100000;
```

Regras rápidas:
- `STREAM(...)` (ou `STREAM read_files`) = leitura **incremental**. Sem `STREAM` numa streaming table → **erro**, pois a query precisa ser de streaming.
- `read_files` dentro de `STREAM` usa o **Auto Loader** por baixo: detecção de arquivos novos, inferência e evolução de schema, coluna `_rescued_data`.
- `CREATE OR REFRESH`: cria na primeira vez e atualiza nas seguintes. É a forma usada dentro do pipeline (não `CREATE OR REPLACE`).
- No **modo de publicação padrão** (default publishing mode, pipelines criados a partir de fev/2025), um pipeline pode gravar em **vários catálogos e schemas** usando nomes totalmente qualificados. Nomes sem qualificação usam o catálogo/schema padrão **do pipeline**, não o do workspace.
- O prefixo `LIVE.` é **legado**. No modo padrão ele é ignorado silenciosamente.

### Append flow (várias fontes → uma streaming table)

```sql
CREATE OR REFRESH STREAMING TABLE vendas.bronze.pedidos_todos;

CREATE FLOW pedidos_loja_a AS INSERT INTO vendas.bronze.pedidos_todos BY NAME
SELECT * FROM STREAM(vendas.bronze.pedidos_loja_a);

CREATE FLOW pedidos_loja_b AS INSERT INTO vendas.bronze.pedidos_todos BY NAME
SELECT * FROM STREAM(vendas.bronze.pedidos_loja_b);
```
Usado para juntar várias fontes num destino **sem union** e sem **full refresh** quando surge uma fonte nova, e para **backfill** (`INSERT INTO ONCE`).

---

## 4. Sintaxe Python

```python
from pyspark import pipelines as dp            # antigo: import dlt
from pyspark.sql import functions as F

# BRONZE: streaming table com Auto Loader
@dp.table(name="vendas.bronze.pedidos_raw", comment="Pedidos brutos")
def pedidos_raw():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .load("/Volumes/vendas/bronze/landing/pedidos/")
            .withColumn("ingestao_ts", F.current_timestamp()))

# SILVER: expectations como decorators
@dp.table(name="vendas.silver.pedidos")
@dp.expect_or_fail("id_valido", "pedido_id IS NOT NULL")
@dp.expect_or_drop("valor_valido", "valor > 0")
@dp.expect("data_ok", "data_pedido >= '2020-01-01'")
def pedidos():
    return spark.readStream.table("vendas.bronze.pedidos_raw")

# GOLD: materialized view
@dp.materialized_view(name="vendas.gold.receita_diaria")
def receita_diaria():
    return (spark.read.table("vendas.silver.pedidos")
            .groupBy("data_pedido").agg(F.sum("valor").alias("receita")))

# View temporária
@dp.temporary_view
def pedidos_validos():
    return spark.read.table("vendas.silver.pedidos").where("valor < 100000")
```

Regras rápidas:
- A função **retorna um DataFrame**. Não chame `.write`, `.writeStream`, `.save`, `.saveAsTable`, `collect()` ou `display()` dentro dela: o pipeline cuida da escrita.
- O **nome do dataset** é o nome da função, a menos que você passe `name=`.
- `spark.readStream` → streaming table. `spark.read` → materialized view.
- Expectations em grupo existem **só em Python**: `@dp.expect_all({...})`, `@dp.expect_all_or_drop({...})`, `@dp.expect_all_or_fail({...})`.
- Um mesmo pipeline pode misturar arquivos **SQL e Python**, mas **cada arquivo** é de uma linguagem só.

---

## 5. Expectations (qualidade de dados)

| Ação | SQL | Python | Linha inválida | Pipeline |
|---|---|---|---|---|
| **warn** (padrão) | `EXPECT (cond)` | `@dp.expect` | **Gravada** no destino | Continua, registra métrica |
| **drop** | `EXPECT (cond) ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | **Descartada** | Continua, registra quantas caíram |
| **fail** | `EXPECT (cond) ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | — | O flow **falha**, a transação é **revertida** (atômica) |

Detalhes cobrados:
- Sem `ON VIOLATION`, o comportamento é **warn** (mantém a linha).
- No **fail**, nenhuma métrica é gravada (a atualização falhou) e é preciso intervir antes de reprocessar.
- Pipeline **triggered**: a falha de um flow **não** derruba flows paralelos independentes. Pipeline **continuous**: para o flow e os dependentes.
- Métricas de warn e drop ficam na aba **Data quality** do dataset na UI e no **event log** (`flow_progress`).
- Expectations funcionam em streaming tables, materialized views e views temporárias. **Não** funcionam com `AUTO CDC ... FROM SNAPSHOT`.
- **Quarentena** não é uma ação: é um padrão. Você cria uma tabela com a regra invertida (`NOT (cond)`) para guardar as linhas ruins, ou adiciona uma coluna `is_quarantined`.
- Diferença para **constraints Delta** (`CHECK`, `NOT NULL` em tabela comum): a constraint Delta **rejeita a transação inteira**. Expectation permite escolher warn/drop/fail.

---

## 6. Modos de execução

São **dois eixos independentes**.

### Eixo 1: Triggered x Continuous (quando processa)

| | **Triggered** (padrão) | **Continuous** |
|---|---|---|
| Comportamento | Processa o que existe quando começa e **para** (como `availableNow`) | Fica **rodando** e processa os dados conforme chegam |
| Latência | Minutos a horas (agendado por um Job) | Segundos a poucos minutos |
| Custo | Menor (compute desliga) | Maior (compute sempre ligado) |
| Config | `"continuous": false` | `"continuous": true` |
| Intervalo | — | `pipelines.trigger.interval` (por tabela ou pipeline) |

### Eixo 2: Development x Production (como se comporta ao falhar)

| | **Development** | **Production** |
|---|---|---|
| Compute | **Reutiliza** o cluster (fica ligado ~2 h) para iterar rápido | Desliga o cluster logo após o update |
| Retries | **Desligados**: o erro aparece na hora para você depurar | **Liga retries** e reinicia o cluster em erros recuperáveis |
| Config | `"development": true` | `"development": false` (padrão) |

> A documentação mais nova descreve isso como "**fast-start, debugging-focused**" (execuções manuais pela UI) x "**automatic retry and restart**" (execuções por Job, API e pipelines contínuos). A prova ainda usa os nomes development/production.

### Outros comandos de update

| Ação | Efeito |
|---|---|
| **Start / Run** (refresh normal) | Processa só o que é novo nas streaming tables e atualiza as MVs |
| **Full refresh** | **Apaga** dados e checkpoints das streaming tables e reprocessa **tudo** da fonte. Se a fonte não guarda mais os dados (retenção do Kafka, arquivos apagados), eles se **perdem** |
| **Refresh selection** | Atualiza só tabelas escolhidas (ou só as que falharam e seus dependentes) |
| **Validate** (dry run) | Checa sintaxe, nomes de tabelas e colunas e o DAG, **sem** processar dados |
| `pipelines.reset.allowed = false` | Propriedade de tabela que **bloqueia** full refresh nela (protege bronze com histórico) |

### Edições (compute clássico)

| Edição | Permite |
|---|---|
| **Core** | Streaming tables e MVs (ingestão e transformação) |
| **Pro** | Core + **CDC** (`AUTO CDC`) |
| **Advanced** (padrão) | Pro + **expectations** |

Em **serverless** (recomendado) todos os recursos estão disponíveis, com autoscaling gerenciado. No compute clássico, use **enhanced autoscaling**.

---

## 7. CDC com AUTO CDC (ex-APPLY CHANGES) e SCD 1/2

Problema: o feed de CDC traz inserts, updates e deletes, às vezes **fora de ordem** e duplicados. Fazer isso com `MERGE` à mão é difícil. O `AUTO CDC` resolve.

```sql
-- 1. O destino é uma streaming table criada antes (sem query)
CREATE OR REFRESH STREAMING TABLE vendas.silver.clientes;

-- 2. O flow de CDC
CREATE FLOW clientes_cdc AS AUTO CDC INTO vendas.silver.clientes
FROM STREAM(vendas.bronze.clientes_cdc)
KEYS (cliente_id)
APPLY AS DELETE WHEN operacao = 'DELETE'
APPLY AS TRUNCATE WHEN operacao = 'TRUNCATE'     -- só SCD 1
SEQUENCE BY seq_evento
COLUMNS * EXCEPT (operacao, seq_evento)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (ultimo_login);      -- opcional, só SCD 2
```

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

dp.create_streaming_table("vendas.silver.clientes")

dp.create_auto_cdc_flow(
    target="vendas.silver.clientes",
    source="vendas.bronze.clientes_cdc",
    keys=["cliente_id"],
    sequence_by=col("seq_evento"),
    apply_as_deletes=expr("operacao = 'DELETE'"),
    except_column_list=["operacao", "seq_evento"],
    stored_as_scd_type=2,
)
```

| Cláusula | Para que serve |
|---|---|
| `KEYS` | Chave de negócio que identifica o registro |
| `SEQUENCE BY` | Ordem lógica dos eventos. Evento atrasado com sequência **menor** não sobrescreve um mais novo. Empate → `SEQUENCE BY STRUCT(col1, col2)`. Não aceita nulo |
| `APPLY AS DELETE WHEN` | Quais linhas são deletes |
| `APPLY AS TRUNCATE WHEN` | Limpa a tabela (só SCD 1) |
| `COLUMNS * EXCEPT (...)` | Tira colunas de controle do destino |
| `STORED AS SCD TYPE 1 / 2` | Sobrescrever x manter histórico |
| `TRACK HISTORY ON` | Em SCD 2, quais colunas geram nova versão quando mudam |

| | **SCD Tipo 1** | **SCD Tipo 2** |
|---|---|---|
| Update | **Sobrescreve** a linha | **Fecha** a versão atual e **abre** uma nova |
| Histórico | Não guarda | Guarda todas as versões |
| Colunas extras | Nenhuma | `__START_AT` e `__END_AT` |
| Registro atual | A própria linha | `WHERE __END_AT IS NULL` |
| Delete | Remove a linha | Fecha a versão (preenche `__END_AT`) |

Pegadinhas de CDC:
- A **fonte** precisa ser **streaming** (`STREAM(...)`) e o **destino** é uma **streaming table** criada antes, sem `AS SELECT`.
- Não faça `INSERT`/`MERGE` manual no destino de AUTO CDC.
- Para fontes que são **snapshots completos** (por exemplo, um dump diário inteiro), use `AUTO CDC ... FROM SNAPSHOT` (Python: `dp.create_auto_cdc_from_snapshot_flow`). O motor compara os snapshots e descobre o que mudou.
- Requer edição **Pro** ou **Advanced** (ou serverless).

---

## 8. Auto Loader dentro do pipeline

- SQL: `FROM STREAM read_files('<caminho>', format => 'json')`. Legado: `cloud_files('<caminho>', 'json')`.
- Python: `spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").load(path)`.
- O pipeline gerencia **checkpoint** e **schemaLocation** sozinho. Você **não** configura `checkpointLocation` (diferente do Structured Streaming puro da aula `07/3`).
- Evolução de schema: o padrão é `addNewColumns` (o stream para quando surge coluna nova e o update seguinte já inclui a coluna). Dados fora do schema vão para `_rescued_data`.
- `_metadata.file_path`, `_metadata.file_modification_time`: colunas de metadados para rastrear o arquivo de origem.

---

## 9. Event log, lineage e monitoramento

O **event log** é uma tabela Delta com tudo o que aconteceu no pipeline.

```sql
-- Pelo ID do pipeline
SELECT * FROM event_log('<pipeline-id>');

-- Ou por uma tabela do pipeline
SELECT * FROM event_log(TABLE(vendas.silver.pedidos));

-- Métricas de qualidade
SELECT timestamp,
       details:flow_progress:data_quality:expectations
FROM event_log('<pipeline-id>')
WHERE event_type = 'flow_progress';
```

| `event_type` | O que mostra |
|---|---|
| `flow_progress` | Linhas processadas e **métricas de expectations** |
| `update_progress` | Estado do update (`RUNNING`, `COMPLETED`, `FAILED`) |
| `user_action` | Quem iniciou, parou ou editou o pipeline (**auditoria**) |
| `flow_definition` | Schema e plano de cada flow (lineage) |
| `cluster_resources` | Autoscaling e uso de recursos |

- No modo de publicação padrão, o event log pode ser publicado no catálogo/schema do pipeline.
- A UI mostra o **grafo (DAG)**, o status de cada dataset e a aba **Data quality**.
- O **lineage** das tabelas também aparece no **Unity Catalog** (Catalog Explorer).

---

## 10. Pipeline na orquestração

- Agende o pipeline com um **Lakeflow Job** (task do tipo **Pipeline**), junto com outras tasks (notebook, SQL). O pipeline também tem agendamento próprio.
- Pipelines são implantados com **Declarative Automation Bundles** (ex-DABs) como recurso `pipelines` no YAML.
- O código **não** roda como notebook comum célula a célula: ele roda num **update do pipeline**. Rodar a célula num cluster comum não cria as tabelas. Use o **editor de pipelines** (Lakeflow Pipelines Editor) para executar e depurar.
- Permissões: o pipeline roda com a identidade do **dono** ou de um **service principal** ("run as"), que precisa de `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` / `CREATE MATERIALIZED VIEW` no destino e `READ VOLUME`/`SELECT` nas fontes.

---

## 🎯 Pegadinhas da prova

1. **"Processar só os dados novos de arquivos que chegam"** → streaming table + `STREAM read_files` / Auto Loader. Não é MV.
2. **"Agregação Gold sempre correta mesmo se a Silver for corrigida"** → materialized view.
3. **Sem `ON VIOLATION`** = warn, a linha **fica** na tabela.
4. **`FAIL UPDATE`** reverte a transação do flow. Não grava parcialmente.
5. **`expect_all*`** só existe em Python.
6. **Development** = reaproveita cluster e **sem retries**. **Production** = retries e desliga cluster.
7. **Triggered** = roda e para. **Continuous** = fica ligado. Não confunda com dev/prod.
8. **Full refresh** em bronze com fonte de retenção curta **perde dados** → `pipelines.reset.allowed = false`.
9. **AUTO CDC** = `APPLY CHANGES`. Precisa de `KEYS` e `SEQUENCE BY`. SCD 2 cria `__START_AT`/`__END_AT`.
10. **Fonte com UPDATE/DELETE** quebra uma streaming table → `skipChangeCommits` ou MV.
11. **Ordem dos arquivos/células não importa**: o DAG define a ordem.
12. **`LIVE.` e `cloud_files`** são legados, mas válidos. `STREAMING LIVE TABLE` = streaming table. `LIVE TABLE` = materialized view.
13. A função Python **retorna DataFrame**, sem `.write`.
14. **Métricas de qualidade** → aba Data quality ou **event log** (`flow_progress`).
15. **Edição Core** não tem CDC nem expectations. **Pro** tem CDC. **Advanced** tem tudo.

---

## ✅ Checklist
- [ ] Sei os nomes antigos e novos (DLT, LDP, SDP, Lakeflow pipelines; `dlt` → `dp`; APPLY CHANGES → AUTO CDC)
- [ ] Sei escolher entre streaming table, materialized view e view temporária
- [ ] Sei escrever streaming table e MV em SQL e em Python
- [ ] Sei as 3 ações de expectations e onde ver as métricas
- [ ] Sei os dois eixos: triggered/continuous e development/production
- [ ] Sei o que é full refresh, refresh selection e validate
- [ ] Sei montar AUTO CDC com KEYS, SEQUENCE BY, DELETE WHEN e SCD 1/2
- [ ] Sei consultar o event log e quais `event_type` existem
- [ ] Sei as edições Core/Pro/Advanced

## 📚 Fontes oficiais (conferidas em 08/12/2026)
- [Conceitos de Lakeflow pipelines](https://docs.databricks.com/gcp/en/ldp/concepts)
- [Referência Python (`pyspark.pipelines`)](https://docs.databricks.com/aws/en/ldp/developer/python-ref)
- [Expectations](https://learn.microsoft.com/azure/databricks/ldp/expectations)
- [AUTO CDC](https://docs.databricks.com/aws/en/ldp/cdc)
- [Triggered x continuous](https://docs.databricks.com/aws/en/ldp/pipeline-mode)
- [Executar um update (full refresh, validate, retries)](https://docs.databricks.com/aws/dlt/updates)
- [Propriedades do pipeline (development, edition, reset.allowed)](https://docs.databricks.com/aws/en/ldp/properties)
- [LIVE schema (legado)](https://docs.databricks.com/gcp/en/ldp/live-schema)
- [Boas práticas](https://docs.databricks.com/aws/en/ldp/best-practices)
