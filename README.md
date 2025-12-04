
## 1. Proposta de Armazenamento em Banco de Dados / Lakehouse

Para atender à necessidade de centralização, análise histórica e consumo por múltiplas aplicações, a solução adota a arquitetura **Lakehouse** utilizando o **Microsoft Fabric** (ou Azure Databricks + Azure Data Lake Storage Gen2). Esta abordagem combina a flexibilidade de um Data Lake (para arquivos não estruturados/semi-estruturados) com a gestão e performance de um Data Warehouse.

### 1.1. Modelo de Dados e Arquitetura (Medallion Architecture)

Os dados serão processados em três camadas lógicas para garantir qualidade e governança:

*   **Camada Bronze (Raw):**
    *   **Objetivo:** Armazenar o histórico fiel dos dados brutos.
    *   **Formato:** Delta Lake (tabela `bronze_noticias_raw`).
    *   **Estratégia:** *Append-only* (apenas inserção).
    *   **Campos:** Mantém a estrutura original do JSON, adicionando colunas de metadados técnicos (`dt_ingestao`, `nm_arquivo_origem`).

*   **Camada Prata (Trusted/Cleansed):**
    *   **Objetivo:** Dados limpos, deduplicados, tipados e enriquecidos.
    *   **Formato:** Delta Lake (tabela `prata_noticias`).
    *   **Estratégia:** *Upsert* (Merge) baseada na chave de negócio (Link) e hash de conteúdo.
    *   **Enriquecimento:** Adição de flag de similaridade semântica (`flag_conteudo_similar` e `lsh_hash`).

*   **Camada Ouro (Curated):**
    *   **Objetivo:** Modelagem dimensional (Star Schema) para alta performance em BI e tabelas vetorizadas para IA.
    *   **Formato:** Delta Lake.
    *   **Tabelas:**
        *   `Fato_Noticias`: Tabela central com métricas e chaves estrangeiras.
        *   `Dim_Agencia`: Dimensão para filtrar por fonte da notícia.
        *   `Dim_Tempo`: Dimensão calendário.
        *   `Gold_Noticias_AI`: Tabela otimizada com *embeddings* vetoriais para busca semântica.

### 1.2. Tabelas e Campos Sugeridos (Bronze, Prata, Ouro)

**Bronze – `bronze_noticias_raw` (append-only)**

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `payload_original` | JSON | Conteúdo integral do arquivo recebido, sem transformação. |
| `dt_ingestao` | Timestamp | Momento em que o arquivo foi ingerido. |
| `nm_arquivo_origem` | String | Nome do arquivo/pasta de origem para rastreabilidade. |
| `link_origem` | String | URL original (facilita auditoria inicial). |

**Prata – `prata_noticias` (merge/upsert)**

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `id_noticia` | String/Hash | Identificador único gerado pelo sistema. |
| `titulo` | String | Título da notícia. |
| `conteudo` | String (Text) | Texto integral da notícia. |
| `data_publicacao` | Timestamp | Data original convertida (ex: `dd/MM/yyyy HH:mm`). |
| `link_origem` | String | URL original da notícia (chave de negócio). |
| `nome_agencia` | String | Fonte da notícia (ex: "DiarioDoRio"). |
| `hash_sha256` | String | Hash fornecido na origem para deduplicação exata. |
| `lsh_hash` | Array | Assinatura vetorial para detecção de similaridade. |
| `flag_similar` | Boolean | Indica se é uma provável republicação. |
| `id_cluster_similaridade` | String/Hash | Identificador do grupo de notícias similares. |
| `dt_ingestao` | Timestamp | Data de processamento no Lakehouse. |

**Ouro – Tabelas Dimensionais e de Vetores**

`Dim_Agencia`

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `id_agencia` | String/Hash | Identificador único da agência. |
| `agencia` | String | Nome da agência/fonte. |
| `uf` | String | Unidade federativa, quando aplicável. |
| `site_oficial` | String | URL base da fonte. |

`Dim_Tempo`

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `id_tempo` | Integer | Chave surrogate (YYYYMMDD). |
| `data` | Date | Data de referência. |
| `ano` | Integer | Ano (YYYY). |
| `mes` | Integer | Mês numérico (1-12). |
| `nome_mes` | String | Nome do mês. |
| `dia` | Integer | Dia do mês (1-31). |
| `dia_semana` | String | Nome do dia da semana. |

`Fato_Noticias`

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `id_noticia` | String/Hash | Identificador vindo da camada Prata. |
| `id_agencia` | String/Hash | FK para `Dim_Agencia`. |
| `id_tempo` | Integer | FK para `Dim_Tempo`. |
| `hash_sha256` | String | Hash do conteúdo mais recente. |
| `flag_similar` | Boolean | Indica se pertence a um cluster de similaridade. |
| `id_cluster_similaridade` | String/Hash | Cluster para relacionar versões similares. |
| `qt_palavras` | Integer | Métrica de tamanho do texto. |
| `dt_ingestao` | Timestamp | Data de carga no nível Ouro. |

`Gold_Noticias_AI`

| Nome do Campo | Tipo de Dado | Descrição |
| :--- | :--- | :--- |
| `id_noticia` | String/Hash | Identificador de negócio (mesmo da Fato/Prata). |
| `embedding` | Array[Float] | Vetor numérico para busca semântica. |
| `titulo` | String | Título da notícia. |
| `conteudo_limpo` | String (Text) | Texto tokenizado/normalizado para IA. |
| `link_origem` | String | URL original. |
| `data_publicacao` | Timestamp | Data/hora da publicação. |
| `nome_agencia` | String | Fonte da notícia. |

### 1.3. Padrões de Versionamento e Histórico
Utilizaremos o recurso de **Time Travel** nativo do Delta Lake. Isso permite:
*   Consultar como os dados estavam em qualquer ponto do passado.
*   Auditar alterações (quem mudou, quando mudou).
*   Rollback instantâneo em caso de falha de processamento.
*   Para mudanças de conteúdo na mesma URL (reedições), a tabela Prata manterá a versão mais recente ativa, mas o histórico de versões anteriores persistirá no log do Delta.

### 1.4. Política de Ingestão e Atualização
*   **Frequência:** Diária (D-1).
*   **Método:** Incremental. O pipeline lê apenas os arquivos novos depositados na pasta do dia/mês.
*   **Particionamento:** Os dados serão particionados fisicamente por `Ano` e `Mes` (`YYYYMM`) derivado da `data_publicacao`. Isso otimiza drasticamente as consultas temporais, que são o padrão de acesso mais comum em portais de notícias.

---

## 2. Proposta para o Processo de Detecção de Duplicidade

O problema de duplicidade será atacado em duas frentes para garantir a integridade do Lakehouse sem perder nuances de reedições.

### 2.1. Técnicas de Deduplicação
1.  **Deduplicação Exata (Hard Dedup):** Utilização do campo `hashSha256` já presente no JSON de origem. Se o hash for idêntico, o registro é descartado na ingestão para evitar redundância física.
2.  **Deduplicação Semântica (Soft Dedup):** Utilização do algoritmo **MinHash LSH** (Locality Sensitive Hashing) sobre o campo `conteudo`.
    *   Este algoritmo cria uma "assinatura" leve do texto.
    *   Calcula-se a Distância de Jaccard entre novos textos e textos existentes.
    *   Se a similaridade for superior a 80% (mas o Hash SHA256 for diferente), o sistema classifica como "Conteúdo Similar".

### 2.2. Integração no Pipeline e Gestão de Reedições
*   A verificação ocorre na transição **Bronze -> Prata**.
*   **Reedições ("Novas Versões"):** Se o `link` é igual, mas o `hashSha256` mudou, trata-se de uma atualização da notícia (errata ou complemento). O sistema realiza um `MERGE` (Upsert), atualizando o conteúdo e marcando a coluna `alterado` [1].
*   **Referência Cruzada:** Notícias similares (detectadas via MinHash) recebem um ID de grupo (`id_cluster_similaridade`). Isso permite que, no Dashboard, o usuário veja "Notícias Relacionadas" automaticamente.

### 2.3. Redução de Erros
Para evitar falsos positivos (apagar notícias que parecem iguais mas não são), a estratégia padrão não será deletar ("hard delete"), mas sim marcar com *flags* (`is_duplicate` ou `is_similar`). Isso permite auditoria humana posterior se necessário.

---

## 3. Arquitetura de Dados e Disponibilização – Versão Simplificada

### 3.1. ETL Essencial (Mínimo Viável)
O fluxo de dados será orquestrado via **Microsoft Fabric Data Factory** (Pipelines) executando **Notebooks Spark**.

1.  **Ingestão (Bronze):** Notebook PySpark lê JSONs da pasta `Files/landing`, adiciona metadados e salva como Delta Table (Append).
2.  **Transformação (Prata):** Notebook PySpark lê Bronze, converte datas, aplica deduplicação por Hash e LSH, e salva como Delta Table particionada (Merge/Upsert).
3.  **Modelagem (Ouro):** Notebook PySpark cria tabelas Fato e Dimensão otimizadas e gera a tabela de Vetores para IA.

**Ferramentas:**
*   **Armazenamento:** OneLake (Fabric).
*   **Processamento:** Spark Pools (Fabric).
*   **Orquestração:** Data Factory Pipelines.

### 3.2. Disponibilização Básica para Consumo

**A. Dashboards e Consultas Internas (Power BI):**
*   **Conector:** Direct Lake (Exclusivo do Fabric).
*   **Vantagem:** O Power BI lê os arquivos Delta (Parquet) diretamente do OneLake, sem precisar importar os dados para a memória do Power BI, garantindo performance em tempo real sobre grandes volumes de dados sem latência de atualização.

**B. Aplicação Web / API de Notícias:**
*   **Arquitetura:** Uma API leve (Python FastAPI ou Azure Functions) hospedada no Azure.
*   **Fluxo:**
    1.  Aplicação Web faz requisição GET para a API (ex: `/noticias/ultimas`).
    2.  API consulta a tabela Ouro via **SQL Endpoint** do Lakehouse (T-SQL).
    3.  API retorna o JSON estruturado para o Frontend.
*   **Para Busca Inteligente (IA):** A aplicação pode enviar uma pergunta em linguagem natural para a API, que converte em vetor (embedding), compara com a tabela `Gold_Noticias_AI` e retorna as notícias semanticamente relevantes, permitindo perguntas como "O que foi falado sobre a economia do Rio?".
