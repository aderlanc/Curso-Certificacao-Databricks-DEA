# Questões — Extra: Pipelines Declarativos (ex-DLT)

> Questões **inéditas** escritas no estilo da prova, a partir dos objetivos do guia oficial (ago/2026) e da documentação atual. Não são questões vazadas.
> Resumo de apoio: [`Resumos/Extra - Pipelines Declarativos (DLT) - Aprofundamento`](../Resumos/Extra%20-%20Pipelines%20Declarativos%20(DLT)%20-%20Aprofundamento.md).
> Na prova, o recurso pode aparecer como **Delta Live Tables**, **Lakeflow Declarative Pipelines** ou **Lakeflow Spark Declarative Pipelines**. É tudo o mesmo.

---

### 1. Arquivos JSON chegam a cada hora num volume do Unity Catalog. O time quer uma tabela Bronze que processe **apenas os arquivos novos** em cada execução do pipeline. Qual definição atende?

A) `CREATE OR REFRESH MATERIALIZED VIEW bronze AS SELECT * FROM read_files('/Volumes/raw/landing/', format => 'json')`
B) `CREATE OR REFRESH STREAMING TABLE bronze AS SELECT * FROM STREAM read_files('/Volumes/raw/landing/', format => 'json')`
C) `CREATE OR REFRESH STREAMING TABLE bronze AS SELECT * FROM read_files('/Volumes/raw/landing/', format => 'json')`
D) `CREATE TEMPORARY VIEW bronze AS SELECT * FROM STREAM read_files('/Volumes/raw/landing/', format => 'json')`

<details><summary>Resposta</summary>

**B.** Streaming table + `STREAM read_files` usa o Auto Loader e processa cada arquivo uma vez. A recalcula tudo a cada update. C falha, porque streaming table exige uma query de streaming (falta `STREAM`). D não persiste nada no catálogo.
</details>

---

### 2. Uma tabela Gold soma a receita por região a partir da Silver. Às vezes, valores antigos da Silver são corrigidos. O resultado da Gold precisa sempre refletir esses valores corrigidos. Qual tipo de dataset usar?

A) Materialized view
B) Streaming table lendo `STREAM(silver)`
C) View temporária
D) Streaming table com `pipelines.reset.allowed = false`

<details><summary>Resposta</summary>

**A.** A materialized view sempre reflete o estado atual da fonte (atualiza incrementalmente quando dá, senão recalcula). Uma streaming table só processa linhas novas e não reprocessaria as correções. B view temporária não é publicada para consumo.
</details>

---

### 3. Observe a definição:

```sql
CREATE OR REFRESH STREAMING TABLE silver_pedidos (
  CONSTRAINT valor_positivo EXPECT (valor > 0)
)
AS SELECT * FROM STREAM(bronze_pedidos);
```

O que acontece com um registro com `valor = -10`?

A) O registro é descartado e contabilizado nas métricas
B) O update falha e a transação é revertida
C) O registro é movido automaticamente para uma tabela de quarentena
D) O registro é gravado na tabela e a violação é registrada nas métricas

<details><summary>Resposta</summary>

**D.** Sem `ON VIOLATION`, a ação padrão é **warn**: a linha é mantida e a violação vira métrica. Quarentena não é automática; é um padrão que você mesmo implementa.
</details>

---

### 4. Um engenheiro precisa que **nenhum** registro com `cliente_id` nulo chegue à Silver e que o pipeline **pare** para investigação quando isso acontecer. Qual cláusula usar?

A) `CONSTRAINT c EXPECT (cliente_id IS NOT NULL)`
B) `CONSTRAINT c EXPECT (cliente_id IS NOT NULL) ON VIOLATION FAIL UPDATE`
C) `CONSTRAINT c EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW`
D) `CONSTRAINT c CHECK (cliente_id IS NOT NULL) ON VIOLATION STOP`

<details><summary>Resposta</summary>

**B.** `FAIL UPDATE` falha o flow e reverte a transação de forma atômica. C descarta, mas o pipeline continua. D não é sintaxe válida.
</details>

---

### 5. Em Python, qual código aplica **várias regras de uma vez**, descartando as linhas que violarem qualquer uma delas?

A) `@dp.expect_or_drop({"r1": "a > 0", "r2": "b IS NOT NULL"})`
B) `@dp.expect_all({"r1": "a > 0", "r2": "b IS NOT NULL"}, action="drop")`
C) `@dp.expect_all_or_drop({"r1": "a > 0", "r2": "b IS NOT NULL"})`
D) `@dp.drop_invalid(["a > 0", "b IS NOT NULL"])`

<details><summary>Resposta</summary>

**C.** As variantes `expect_all`, `expect_all_or_drop` e `expect_all_or_fail` recebem um dicionário `{nome: regra}`. Esse agrupamento existe só em Python; em SQL você escreve várias `CONSTRAINT`.
</details>

---

### 6. Um pipeline está em desenvolvimento e o engenheiro faz muitas execuções seguidas para corrigir erros. Ele quer que o cluster **não seja recriado** a cada execução e que os erros apareçam **imediatamente**, sem novas tentativas. Qual configuração usar?

A) Modo continuous
B) Modo triggered com retries desligados no Job
C) Modo production
D) Modo development

<details><summary>Resposta</summary>

**D.** O modo development reutiliza o cluster (fica ligado por cerca de 2 horas) e desliga os retries. O production faz retries e desliga o cluster. Continuous/triggered é outro eixo: define quando os dados são processados.
</details>

---

### 7. Um pipeline em produção roda a cada hora, agendado por um Job. Os dados chegam em lote uma vez por hora e o time quer **minimizar custo**. Qual combinação é a mais indicada?

A) Triggered + production
B) Continuous + production
C) Continuous + development
D) Triggered + development

<details><summary>Resposta</summary>

**A.** Triggered processa o que existe e desliga o compute (bom para latência de minutos/horas). Production dá retries automáticos e desliga o cluster ao fim. Continuous manteria o compute ligado o tempo todo.
</details>

---

### 8. Um time precisa de latência de **poucos segundos** entre a chegada de eventos no Kafka e a disponibilidade na tabela Silver. O custo é secundário. Como configurar o pipeline?

A) Triggered, agendado a cada 1 minuto
B) Development
C) Continuous
D) Materialized views com refresh agendado

<details><summary>Resposta</summary>

**C.** O modo continuous mantém o pipeline rodando e processa os dados conforme chegam. O intervalo pode ser ajustado com `pipelines.trigger.interval`.
</details>

---

### 9. A tabela Bronze lê de um tópico Kafka com retenção de 7 dias e guarda 2 anos de histórico. O time quer impedir que alguém apague esse histórico com um full refresh acidental. O que fazer?

A) Converter a Bronze em materialized view
B) Ativar `delta.enableChangeDataFeed` na Bronze
C) Usar o modo development
D) Definir a propriedade `pipelines.reset.allowed = false` na tabela Bronze

<details><summary>Resposta</summary>

**D.** O full refresh apaga dados e checkpoints da streaming table e relê tudo da fonte. Como o Kafka só tem 7 dias, o resto se perderia. `pipelines.reset.allowed = false` bloqueia o full refresh nessa tabela.
</details>

---

### 10. Qual afirmação sobre um **full refresh** de uma streaming table está correta?

A) Limpa os dados e os checkpoints da tabela e reprocessa todos os dados disponíveis na fonte
B) Processa apenas os registros novos desde o último update
C) Só valida a sintaxe sem processar dados
D) Recalcula apenas as materialized views

<details><summary>Resposta</summary>

**A.** B é o refresh normal. C é o **validate** (dry run). O full refresh afeta streaming tables e MVs.
</details>

---

### 11. Um engenheiro quer checar se todas as tabelas e colunas referenciadas no pipeline existem e se o grafo é válido, **sem processar dados**. Qual opção usar?

A) Full refresh
B) Validate
C) Refresh selection
D) Development mode

<details><summary>Resposta</summary>

**B.** O validate resolve as definições, monta o DAG e aponta erros (tabela ou coluna inexistente) sem materializar nada.
</details>

---

### 12. Um feed de CDC traz eventos de clientes com as colunas `id`, `nome`, `email`, `op` (`INSERT`, `UPDATE`, `DELETE`) e `ts`. Eventos podem chegar fora de ordem. O time quer uma tabela com **apenas o estado atual** de cada cliente. Qual código está correto?

A)
```sql
CREATE OR REFRESH STREAMING TABLE clientes;
CREATE FLOW f AS AUTO CDC INTO clientes
FROM STREAM(clientes_cdc)
KEYS (id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY ts
COLUMNS * EXCEPT (op, ts)
STORED AS SCD TYPE 1;
```
B)
```sql
CREATE OR REFRESH MATERIALIZED VIEW clientes AS
SELECT * FROM clientes_cdc WHERE op <> 'DELETE';
```
C)
```sql
CREATE OR REFRESH STREAMING TABLE clientes;
CREATE FLOW f AS AUTO CDC INTO clientes
FROM STREAM(clientes_cdc)
KEYS (id)
STORED AS SCD TYPE 2;
```
D)
```sql
MERGE INTO clientes USING clientes_cdc ON clientes.id = clientes_cdc.id
WHEN MATCHED THEN UPDATE SET *;
```

<details><summary>Resposta</summary>

**A.** Estado atual = **SCD tipo 1**. `SEQUENCE BY ts` garante que um evento atrasado não sobrescreva um mais novo, e `APPLY AS DELETE WHEN` trata os deletes. C não tem `SEQUENCE BY` nem trata deletes, e guarda histórico. B mantém várias linhas por cliente. D não trata ordem, delete nem insert.
</details>

---

### 13. Numa tabela gerada por `AUTO CDC ... STORED AS SCD TYPE 2`, como obter a **versão atual** de cada registro?

A) `WHERE __START_AT IS NULL`
B) `WHERE _is_current = true`
C) `WHERE __END_AT IS NULL`
D) `WHERE __DELETED = false`

<details><summary>Resposta</summary>

**C.** O SCD 2 cria `__START_AT` e `__END_AT`. A versão vigente tem `__END_AT` nulo. Quando chega um update, a versão anterior recebe `__END_AT` e uma nova linha é aberta.
</details>

---

### 14. Em um destino SCD tipo 2, o time **não** quer que mudanças na coluna `ultimo_login` gerem uma nova versão do registro. O que usar?

A) `COLUMNS * EXCEPT (ultimo_login)`
B) `KEYS (id, ultimo_login)`
C) `SEQUENCE BY ultimo_login`
D) `TRACK HISTORY ON * EXCEPT (ultimo_login)`

<details><summary>Resposta</summary>

**D.** `TRACK HISTORY ON` define quais colunas geram histórico. A removeria a coluna do destino. C e B mudariam a ordem e a chave.
</details>

---

### 15. O sistema de origem entrega todo dia um **arquivo com a tabela completa** de produtos (snapshot), sem indicar o que mudou. O time quer um SCD tipo 2. Qual recurso é o mais indicado?

A) `AUTO CDC INTO ... FROM STREAM(...)`
B) `AUTO CDC INTO ... FROM SNAPSHOT`
C) Uma materialized view com `DISTINCT`
D) Um append flow

<details><summary>Resposta</summary>

**B.** `AUTO CDC ... FROM SNAPSHOT` (Python: `dp.create_auto_cdc_from_snapshot_flow`) compara snapshots sucessivos e descobre inserts, updates e deletes. O `AUTO CDC` comum espera um feed de eventos de mudança.
</details>

---

### 16. Um pipeline em compute clássico usa `AUTO CDC`, mas **não** usa expectations. Qual é a **menor** edição que atende?

A) Core
B) Advanced
C) Pro
D) Premium

<details><summary>Resposta</summary>

**C.** Core: streaming tables e MVs. Pro: + CDC. Advanced: + expectations. Premium não é edição de pipeline. Em serverless, todos os recursos estão disponíveis.
</details>

---

### 17. Onde o engenheiro encontra o número de registros **descartados** por uma expectation `ON VIOLATION DROP ROW`?

A) No Spark UI, aba Storage
B) No `DESCRIBE HISTORY` da tabela, coluna `operationMetrics.numDroppedRows`
C) Na tabela `system.access.audit`
D) Na aba Data quality do dataset na UI do pipeline ou no event log, em eventos `flow_progress`

<details><summary>Resposta</summary>

**D.** As métricas de warn e drop ficam na aba **Data quality** e no **event log**, em `details:flow_progress:data_quality`.
</details>

---

### 18. Um auditor quer saber **quem iniciou** um update específico do pipeline e quando. Qual consulta ajuda?

A) `SELECT * FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress'`
B) `SELECT * FROM event_log('<pipeline-id>') WHERE event_type = 'user_action'`
C) `DESCRIBE DETAIL <tabela>`
D) `SHOW GRANTS ON PIPELINE <id>`

<details><summary>Resposta</summary>

**B.** `user_action` registra ações de usuários (iniciar, parar, editar). `flow_progress` mostra métricas de dados.
</details>

---

### 19. Qual função Python está correta para definir uma streaming table num pipeline?

A)
```python
@dp.table
def bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json").load("/Volumes/raw/x/"))
```
B)
```python
@dp.table
def bronze():
    spark.readStream.format("cloudFiles").option("cloudFiles.format", "json") \
        .load("/Volumes/raw/x/").writeStream.toTable("bronze")
```
C)
```python
@dp.materialized_view
def bronze():
    return spark.readStream.table("raw_x")
```
D)
```python
def bronze():
    return spark.read.json("/Volumes/raw/x/")
```

<details><summary>Resposta</summary>

**A.** A função deve **retornar um DataFrame** e o pipeline cuida da escrita. B tenta escrever por conta própria. C usa leitura de streaming numa MV. D não tem decorator, então não vira dataset.
</details>

---

### 20. Um código antigo usa `import dlt` e `@dlt.view`. Qual é o equivalente na API atual?

A) `import lakeflow` e `@lakeflow.view`
B) `from pyspark import pipelines as dp` e `@dp.temporary_view`
C) `from databricks import dlt2` e `@dlt2.view`
D) `from pyspark import pipelines as dp` e `@dp.materialized_view`

<details><summary>Resposta</summary>

**B.** O módulo `dlt` foi substituído por `pyspark.pipelines` (ainda funciona, mas não é o recomendado). `@dlt.view` virou `@dp.temporary_view`. `@dlt.table` virou `@dp.table` (streaming) ou `@dp.materialized_view` (batch).
</details>

---

### 21. Um notebook antigo tem o código abaixo. Qual é o equivalente atual?

```sql
CREATE OR REFRESH STREAMING LIVE TABLE silver
AS SELECT * FROM STREAM(LIVE.bronze);
```

A) `CREATE OR REFRESH MATERIALIZED VIEW silver AS SELECT * FROM bronze`
B) `CREATE OR REPLACE TABLE silver AS SELECT * FROM bronze`
C) `CREATE OR REFRESH STREAMING TABLE silver AS SELECT * FROM STREAM(bronze)`
D) `CREATE LIVE VIEW silver AS SELECT * FROM STREAM(bronze)`

<details><summary>Resposta</summary>

**C.** `STREAMING LIVE TABLE` é o nome antigo da streaming table, e o prefixo `LIVE.` é legado (ignorado no modo de publicação padrão). Já `CREATE LIVE TABLE` (sem STREAMING) equivale a materialized view.
</details>

---

### 22. Um engenheiro executa a célula com `@dp.table` num notebook ligado a um cluster all-purpose. A célula roda sem erro de sintaxe, mas nenhuma tabela é criada. Por quê?

A) Falta chamar `dp.run()` no final da célula
B) A tabela é criada no Hive metastore, não no Unity Catalog
C) O cluster precisa ter Photon ativado
D) O código de pipelines declarativos só cria e atualiza tabelas quando executado por um update do pipeline

<details><summary>Resposta</summary>

**D.** As definições são lidas pelo motor do pipeline, que monta o DAG e executa. Rodar fora do pipeline não materializa nada. Use o editor de pipelines ou dispare um update.
</details>

---

### 23. O arquivo `gold.sql` aparece **antes** de `bronze.sql` na lista de arquivos do pipeline. O que acontece?

A) O pipeline falha, pois a Gold depende da Bronze
B) O pipeline resolve a ordem pelo DAG de dependências e executa a Bronze primeiro
C) O engenheiro precisa renomear os arquivos em ordem alfabética
D) A Gold é criada vazia no primeiro update

<details><summary>Resposta</summary>

**B.** Num pipeline declarativo, a ordem de execução vem das dependências entre os datasets, não da ordem dos arquivos ou células.
</details>

---

### 24. Duas filiais gravam pedidos em pastas diferentes. O time quer **uma única streaming table** com os pedidos das duas, e prevê novas filiais no futuro **sem full refresh**. Qual recurso usar?

A) Uma materialized view com `UNION ALL`
B) `AUTO CDC` com `KEYS (filial)`
C) Uma streaming table de destino e um **append flow** por fonte
D) Duas streaming tables e uma view temporária com `UNION`

<details><summary>Resposta</summary>

**C.** Vários append flows (`CREATE FLOW ... AS INSERT INTO destino BY NAME SELECT ... FROM STREAM(...)`, ou `@dp.append_flow`) podem gravar no mesmo destino. Adicionar um flow novo não exige reprocessar os outros.
</details>

---

### 25. A tabela de origem de uma streaming table passou a receber **UPDATE** e **DELETE** (por exemplo, por GDPR). O update do pipeline começa a falhar. Quais são as soluções adequadas? (escolha a melhor)

A) Ativar o modo continuous
B) Aumentar o `pipelines.trigger.interval`
C) Mudar o pipeline para o modo development
D) Trocar o destino por uma materialized view, ou ler a fonte com a opção `skipChangeCommits`

<details><summary>Resposta</summary>

**D.** Streaming tables esperam fontes **append-only**. Com `skipChangeCommits`, o stream ignora commits que alteram ou apagam dados. A MV recalcula o resultado e lida com mudanças na fonte. As outras opções não mudam o problema.
</details>

---

### 26. Qual é a diferença entre uma **expectation** num pipeline e uma **constraint CHECK** numa tabela Delta comum?

A) Não há diferença; são o mesmo recurso
B) A expectation só funciona em tabelas externas
C) A constraint CHECK rejeita a transação inteira quando uma linha viola a regra; a expectation permite escolher entre manter, descartar ou falhar
D) A constraint CHECK descarta automaticamente as linhas inválidas

<details><summary>Resposta</summary>

**C.** Constraints Delta (`CHECK`, `NOT NULL`) fazem a escrita toda falhar. Expectations têm três ações: warn, drop e fail.
</details>

---

### 27. Um pipeline **continuous** tem uma expectation `ON VIOLATION FAIL UPDATE` na tabela `silver_a`. Um registro viola a regra. O que acontece?

A) O flow de `silver_a` e os flows que dependem dela param, e o pipeline emite uma mensagem explicando o motivo
B) Só o registro é descartado
C) O pipeline muda automaticamente para o modo triggered
D) A violação é só registrada como warning

<details><summary>Resposta</summary>

**A.** Em pipeline continuous, a falha para o flow e os dependentes. Em triggered, flows paralelos **independentes** continuam e só o flow com falha (e os dependentes dele) não completam.
</details>

---

### 28. Num pipeline com Auto Loader, um engenheiro tenta configurar `checkpointLocation` e `cloudFiles.schemaLocation` à mão, como fazia no Structured Streaming. O que é correto?

A) Os dois são obrigatórios em pipelines declarativos
B) Auto Loader não é suportado em pipelines declarativos
C) Só `checkpointLocation` é obrigatório
D) O pipeline gerencia checkpoints e o local do schema automaticamente

<details><summary>Resposta</summary>

**D.** O pipeline gerencia o estado do streaming. Esse é um dos ganhos de usar a abordagem declarativa em vez do Structured Streaming manual.
</details>

---

## 📊 Gabarito rápido

| Q | R | Q | R | Q | R | Q | R |
|---|---|---|---|---|---|---|---|
| 1 | B | 8 | C | 15 | B | 22 | D |
| 2 | A | 9 | D | 16 | C | 23 | B |
| 3 | D | 10 | A | 17 | D | 24 | C |
| 4 | B | 11 | B | 18 | B | 25 | D |
| 5 | C | 12 | A | 19 | A | 26 | C |
| 6 | D | 13 | C | 20 | B | 27 | A |
| 7 | A | 14 | D | 21 | C | 28 | D |

> Meta: **24 de 28** (≈ 85%) antes de seguir para o simulado. Errou? Volte à seção correspondente do resumo e registre no [`05 - Diario de Estudo`](../00%20-%20Guia%20de%20Estudo/05%20-%20Diario%20de%20Estudo.md).
