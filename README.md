<p align="center">
  <img src="docs/assets/banner.svg" alt="Mini Lakehouse" width="100%">
</p>

<p align="center">
  <a href="https://github.com/silvano-moraes-de-souza/mini-lakehouse/actions/workflows/ci.yml"><img src="https://github.com/silvano-moraes-de-souza/mini-lakehouse/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/python-3.11%2B-2a78d6" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/DuckDB-1.5-fff000?logo=duckdb&logoColor=black" alt="DuckDB">
  <img src="https://img.shields.io/badge/Parquet-zstd-50abf1?logo=apacheparquet&logoColor=white" alt="Parquet">
  <img src="https://img.shields.io/badge/license-MIT-52514e" alt="MIT">
  <a href="https://github.com/silvano-moraes-de-souza/30-days-data-eng"><img src="https://img.shields.io/badge/30%20dias-dia%2004-0b0b0b" alt="30 Dias de Dados e Engenharia de Software"></a>
</p>

> Um lakehouse sobre arquivos Parquet simples e DuckDB: as cargas diárias chegam intactas ao bronze, a silver guarda a versão atual de cada pedido particionada por mês, e a gold mantém as tabelas que as pessoas consultam. Eventos chegam atrasados, pedidos mudam de status depois de escritos, e o resultado ainda reconcilia ao centavo com a origem.

<table>
<tr>
<td align="center"><b>0 pedidos divergentes</b><br/>1M pedidos, 2 anos de cargas diárias,<br/>faturamento igual ao centavo</td>
<td align="center"><b>77x</b><br/>merge diário de 0,15 s contra<br/>rebuild completo da silver de 11,8 s</td>
<td align="center"><b>6,7x</b><br/>um mês lido das partições mensais<br/>contra um arquivo único sem ordenação</td>
<td align="center"><b>7,7x</b><br/>scan completo depois de compactar<br/>2.878 arquivos pequenos em 25</td>
</tr>
</table>

<sub>Todos os números vêm de <a href="bench/run.py">bench/run.py</a> e de <a href="results/">results/</a>.</sub>

**Conteúdo:** [Problema](#problema) · [Arquitetura](#arquitetura) · [Quickstart](#quickstart) · [Resultados](#resultados) · [Como funciona](#como-funciona) · [Decisões de engenharia](#decisoes-de-engenharia) · [Testes](#testes) · [Limitações](#limitacoes)

## Problema

A maioria das demos de lakehouse carrega um arquivo limpo e desenha três caixas. As partes difíceis só aparecem quando os dados continuam chegando: um pedido é criado na segunda, enviado na terça, entregue na semana seguinte, e o evento de entrega chega ao lago dois dias atrasado porque o celular do motorista ficou sem sinal. A cópia analítica precisa terminar com o estado final certo, reconstruir só o que mudou e continuar rápida de consultar conforme os arquivos se acumulam.

Este projeto passa dois anos de pedidos do [ShopFlow](https://github.com/silvano-moraes-de-souza/shopflow-datagen) por isso, um dia por vez, e verifica o resultado final contra a origem.

## Arquitetura

```mermaid
flowchart LR
    SRC[(ShopFlow<br/>final state)] --> L[landing<br/>events per day,<br/>2% arrive late]
    L -->|daily, idempotent| B[(bronze<br/>ingest_day=...<br/>raw + lineage)]
    B -->|merge touched months| S[(silver<br/>order_month=...<br/>latest version)]
    S -->|SQL| G[(gold<br/>daily_sales<br/>category_monthly)]
    G --> R{reconcile<br/>vs source}
    B -.-> C[compaction<br/>daily files to monthly]
```

## Quickstart

```bash
git clone https://github.com/silvano-moraes-de-souza/mini-lakehouse
cd mini-lakehouse
docker compose up --build    # dataset pequeno, execução completa, imprime as categorias principais
```

Sem Docker:

```bash
uv sync
uv run pytest                                   # 16 testes
uv run lakehouse generate --scale 0.1 --out data/sf0.1
uv run lakehouse run --source data/sf0.1 --lake lake
uv run lakehouse sql --lake lake "SELECT * FROM gold.daily_sales ORDER BY day DESC LIMIT 5"
uv run python -m bench.run                      # reconstrói results/ e os gráficos
```

## Resultados

Medido em um laptop (Intel Tiger Lake de 11ª geração, 6 núcleos, 24 GB de RAM, Windows 11, SSD local) com DuckDB 1.5.6. Cada JSON em [`results/`](results/) registra a máquina e o commit em que rodou.

### De ponta a ponta: dois anos, um dia por vez

| Escala ShopFlow | Pedidos | Dias de chegada | Linhas no bronze | Partições reescritas | Tempo total | Pedidos diferentes da origem | Diferença de faturamento |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100.000 | 1.478 | 490.166 | 3.303 | 182 s | 0 | 0 centavos |
| 10 | 1.000.000 | 1.479 | 4.874.648 | 3.355 | 480 s | 0 | 0 centavos |

Na escala 10 o faturamento gold é R$ 308.657.200,74, o mesmo de somar a origem diretamente. Os dias de chegada começam em 2022 porque os clientes se cadastraram antes do primeiro pedido. A execução de um dia (bronze + silver) tem mediana de 0,19 s e p95 de 0,61 s na escala 10.

A reconciliação já valeu seu lugar uma vez. A primeira execução completa não bateu: quase metade dos pedidos estava divergente na escala 10. O DuckDB escreve uma partição grande como vários arquivos (`data_0`, `data_1`, ...) e o bronze nomeava cada cópia só pelo lote, então arquivos do mesmo dia se sobrescreviam. Os datasets pequenos de teste nunca produziam um segundo arquivo. A correção coloca o nome do arquivo de origem no nome de destino, um teste agora força dois arquivos numa mesma partição, e o benchmark se recusa a salvar tempos de uma execução que não reconcilia.

### Merge incremental contra rebuild completo

Silver depois de mais um dia, fazendo merge só das partições de mês tocadas, contra recomputar a silver a partir de todo o bronze.

| Escala | Merge diário (mediana de todos os dias) | Rebuild completo (mediana de 3) | Speedup |
|---|---:|---:|---:|
| 1 | 51 ms | 2,18 s | 42x |
| 10 | 154 ms | 11,8 s | 77x |

![Merge vs rebuild](docs/assets/incremental_vs_rebuild_median_s.png)

O rebuild cresce com tudo que já foi ingerido; o merge cresce com um dia mais os meses que os eventos atrasados tocam. A diferença aumenta com o tamanho.

### Poda de partições

Faturamento de junho de 2025 a partir de 1M de pedidos silver, as mesmas linhas armazenadas de três formas, mediana de 7 execuções. Todas retornam o mesmo total.

| Layout | Tempo |
|---|---:|
| Particionado por mês (`order_month=2025-06`) | 4,8 ms |
| Um arquivo, ordenado por `ordered_at`, grupos de 100 mil linhas | 11,3 ms |
| Um arquivo, ordenado por `order_id` | 31,9 ms |

![Poda de partições](docs/assets/partition_pruning_median_s.png)

Com partições o DuckDB abre uma pasta. Com um arquivo único ordenado ele ainda abre o arquivo mas pula grupos de linhas cujos mínimo e máximo de `ordered_at` caem fora de junho. Sem ordenação, cada grupo de linhas tem pedidos de todos os meses, então nada é pulado. Ordenar dá a maior parte do benefício mesmo sem partições.

### Arquivos pequenos e compactação

Um scan completo dos pedidos bronze (todas as versões que já chegaram, escala 10), mediana de 7 execuções.

| Layout | Arquivos | Tempo |
|---|---:|---:|
| Um arquivo por dia de chegada | 2.878 | 267 ms |
| Compactado por mês | 25 | 35 ms |

![Arquivos pequenos](docs/assets/small_files_median_s.png)

Mesmas linhas, mesmas somas (verificado por um teste). A diferença é o custo fixo de abrir e ler o rodapé de cada arquivo.

## Como funciona

### Landing: a origem como um stream de versões

O ShopFlow guarda o estado final de cada pedido. [`landing.py`](src/mini_lakehouse/landing.py) o reproduz como eventos: criado (pending), enviado um dia depois, cancelado depois de seis horas, entregue em `delivered_at`, devolvido três dias após a entrega. Cada evento vai para a carga do dia em que aconteceu, exceto 2% com seed que chegam de um a cinco dias atrasados. Os itens do pedido chegam com o pedido, os clientes no dia do cadastro, os produtos uma vez.

### Bronze: guardar tudo, com linhagem

[`bronze.py`](src/mini_lakehouse/bronze.py) copia cada arquivo recebido como está, adicionando `_source_file`, `_batch_id` e `_ingested_at`. Um manifesto de arquivos ingeridos torna a carga idempotente: rodar o mesmo dia duas vezes não escreve nada. O bronze é o log de replay; a silver sempre pode ser reconstruída a partir dele.

### Silver: estado atual, reescrito um mês por vez

[`silver.py`](src/mini_lakehouse/silver.py) mantém uma linha por pedido, a versão com o `updated_at` mais recente. Só as partições de mês que o lote do dia toca são reescritas: uma entrega atrasada de março que chega em junho reescreve março e nada mais. Cada partição é escrita num arquivo temporário e trocada com um rename atômico, então uma falha no meio nunca deixa uma partição quebrada.

### Gold e reconciliação

[`gold.py`](src/mini_lakehouse/gold.py) constrói `daily_sales` e `category_monthly` com SQL sobre a silver. `reconcile` então compara cada pedido silver (status, total, hora de entrega) com a origem ShopFlow, e o faturamento gold com o faturamento computado direto da origem.

### Compactação

Um arquivo por tabela por dia soma centenas de arquivos pequenos. [`compact.py`](src/mini_lakehouse/compact.py) os reescreve por mês sem perder uma linha; o benchmark mede o que isso compra.

## Decisões de engenharia

| Decisão | Alternativa | Motivo |
|---|---|---|
| Pastas Parquet simples e DuckDB | Delta Lake, Iceberg | A ideia é ver o que um formato de tabela resolve. Trocas atômicas de partição, um manifesto e uma coluna de versão são as versões feitas à mão do que Delta e Iceberg dão de graça, com seus limites visíveis. |
| Silver particionada por mês de negócio (`ordered_at` em UTC-3) | Por data de ingestão | As consultas perguntam sobre meses de vendas, não sobre quando um arquivo chegou. Eventos atrasados então reescrevem um mês antigo, o que o merge trata. |
| Última versão por `updated_at`, empates por `_ingested_at` | O último ingerido vence | Um evento atrasado pode ser mais antigo do que o que a silver já tem. Ordenar por hora do evento torna a ordem de chegada irrelevante; um teste envia uma versão mais antiga depois de uma mais nova. |
| Reescrever partições mensais inteiras | Updates por linha | Arquivos Parquet são imutáveis. Um mês tem 40 mil pedidos na escala 10, pequeno o bastante para reescrever em milissegundos. |
| Escrever num arquivo temporário, depois `os.replace` | Escrever no lugar | Uma queda deixa a partição antiga, nunca metade de um arquivo. |
| Bronze guarda tudo, com colunas de linhagem | Limpar na ingestão | A silver pode ser reconstruída depois de um bug; o rebuild também é a linha de base do benchmark e um oráculo de teste. |
| Reconciliar contra a origem em toda execução | Contagens de linhas | Contagens teriam perdido o bug de sobrescrita acima, que derrubou arquivos inteiros mas deixou totais plausíveis. |


## Testes

16 testes em Python 3.11, 3.12 e 3.13 no CI, mais um job Docker que roda o pipeline inteiro.

| O quê | Como é verificado |
|---|---|
| Resultado final | a silver bate com a origem pedido a pedido, o faturamento gold bate ao centavo |
| Landing | toda mudança de status vira exatamente um evento; alguns eventos chegam atrasados; duas construções são idênticas |
| Bronze | ingerir o mesmo dia duas vezes não adiciona nada |
| Silver | o resultado incremental é igual a um rebuild completo a partir do bronze; uma versão mais antiga chegando depois não sobrescreve uma mais nova, e só seu mês é reescrito |
| Compactação | mesma contagem de linhas e mesma soma depois de reescrever |
| CLI | `sql` lê as views de silver e gold |

## Limitações

- Sem escritores concorrentes. Dois jobs fazendo merge do mesmo mês correriam risco de corrida; seria preciso um formato de tabela ou um lock.
- Sem time travel. Uma partição reescrita substitui a antiga; o bronze consegue reconstruir qualquer estado passado, mas não com uma única consulta.
- Mudanças de esquema não são tratadas. Uma coluna nova nos arquivos de landing chegaria ao bronze e seria descartada pela silver.
- Eventos atrasados com mais de um mês ainda reescrevem uma partição antiga a cada vez. Aceitável nesta taxa (2%), caro se uma origem reexecutar um ano.
- A compactação roda sob demanda e escreve numa pasta separada; ela não está ligada ao job diário.
- O benchmark roda num SSD local. Armazenamento de objetos (S3, GCS) tem um custo por arquivo muito maior, então a diferença dos arquivos pequenos seria maior lá, mas isso não foi medido.


## Estrutura do projeto

```
src/mini_lakehouse/
  landing.py     estado final do ShopFlow para cargas diárias de eventos, com atrasos
  bronze.py      ingestão raw idempotente com colunas de linhagem e um manifesto
  silver.py      última versão por chave, partições mensais, trocas atômicas
  gold.py        tabelas de análise e reconciliação com a origem
  compact.py     pequenos arquivos diários para um arquivo por mês
  pipeline.py    o loop diário
  cli.py         lakehouse generate | run | sql
bench/           benchmarks e gráficos
results/         saída do benchmark (JSON, com máquina e commit)
tests/
```

## Parte da série

Dia 04 de [30 Dias de Dados e Engenharia de Software](https://github.com/silvano-moraes-de-souza/30-days-data-eng). Dados de [shopflow-datagen](https://github.com/silvano-moraes-de-souza/shopflow-datagen) (dia 00). As cargas diárias fazem o papel do feed de mudanças construído em [postgres-cdc-pipeline](https://github.com/silvano-moraes-de-souza/postgres-cdc-pipeline) (dia 03); a camada gold é o que a API de analytics do dia 06 vai servir.

## Autor

**Silvano Moraes de Souza** · [LinkedIn](https://www.linkedin.com/in/silvano-moraes-de-souza) · [Portfólio](https://silvanomsouza.vercel.app/)
