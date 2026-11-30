# PrimeGrid

Implementação em Python 3.11+. A Fase A contém o núcleo sequencial puro;
a Fase B acrescenta distribuição gRPC, eleição Bully na partida e SQLite local.
A Fase C acrescenta recuperação automática de falhas; a Fase D inclui benchmark
sequencial/distribuído e métricas CSV.

## Instalação e testes

Windows (PowerShell):

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe scripts/gen_proto.py
.\.venv\Scripts\python.exe -m pytest
```

Linux:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/python scripts/gen_proto.py
.venv/bin/python -m pytest
```

## Núcleo sequencial

```python
from math import isqrt
from primegrid.sieve import base_primes, count_range, sieve_segment, split_segments

assert count_range(1, 1_000_000) == 78_498
base = base_primes(isqrt(30))  # uma base por job, compartilhada entre segmentos
results = [
    sieve_segment(s.start, s.end, base, True, chunk_id=s.chunk_id)
    for s in split_segments(1, 30, chunk_size=7)
]
primes = [p for result in results for p in result.primes]
```

Os extremos são inclusivos. IDs dos segmentos começam em zero. O modo count
retorna a contagem e não constrói listas de primos dos segmentos; em list,
`SegmentResult.primes` contém a lista ordenada. A base fornecida a
`sieve_segment` deve conter todos os primos ordenados até `isqrt(R)`.
`count_range` calcula e reutiliza essa base automaticamente.

Limites: `0 <= start <= end <= 10**12`, até `10**9` inteiros por intervalo,
até `1_000_000` inteiros em list, tamanho de segmento inteiro positivo.

Instale em cada computador, com sua própria cópia dos arquivos e ambiente
virtual. Dependências de execução: grpcio e protobuf. O extra dev inclui
grpcio-tools, pytest e pytest-asyncio. Para somente executar, instale com
`python -m pip install -e .` dentro do ambiente virtual.

Os módulos protobuf gerados estão incluídos. Após alterar
`primegrid/proto/primegrid.proto`, regenere com `scripts/gen_proto.py` usando a
versão de grpcio-tools fixada no projeto. Não edite os módulos gerados.

## Arquitetura e protocolo

- `sieve.py` e `models.py`: algoritmo puro, modelos e validação.
- `leader.py`: fila determinística com atribuição sob demanda, um segmento por
  worker, agregação e rejeição de duplicatas conflitantes.
- `worker.py`: solicita tarefas; usa um ProcessPoolExecutor com um processo
  por nó, reaproveitado junto com os primos-base durante o job.
- `storage.py`: SQLite local, commits por resultado e chave `(job_id,chunk_id)`;
  listas compactadas com JSON + zlib somente em modo list.
- `rpc.py`, `node.py` e `proto/`: transporte tipado, deadlines, grpc.aio,
  sincronização da especificação e ciclo de vida.
- `election.py`: Bully manual. Envia Election a IDs maiores, aguarda ACK e
  Coordinator e repete em timeout. O maior ID ativo assume na partida,
  inclusive se iniciar depois dos demais.

O líder também calcula. Clientes consultam qualquer nó e redirecionam ao líder
via GetStatus. StartJob persiste a especificação e só confirma após ACK de
SyncJob de pelo menos outro nó. Workers persistem antes de SubmitResult;
o líder persiste antes do ACK e soma cada segmento uma vez. Entregas sem ACK
são repetidas com backoff limitado a 2 segundos. Status verifica peers com
deadlines. Heartbeats independentes do crivo monitoram o líder e renovam leases.

RPCs funcionais: GetStatus, StartJob, SyncJob, RequestTask, SubmitResult,
Election, Coordinator, GetResult, Heartbeat e GetSnapshot (stream de metadados
e resultados locais). Há um job ativo por cluster.

## Demonstração local: dois processos

Abra dois terminais na raiz do projeto. Windows:

```powershell
# Terminal 1
.\.venv\Scripts\python.exe -m primegrid node --config config/nodes.local.json --id 1
```

```powershell
# Terminal 2
.\.venv\Scripts\python.exe -m primegrid node --config config/nodes.local.json --id 2
```

No Linux, use `.venv/bin/python` com os mesmos argumentos. A configuração
local usa 127.0.0.1 com portas 50051 e 50052. Aguarde o evento coordinator
com leader_id 2. Em um terceiro terminal:

```powershell
.\.venv\Scripts\python.exe -m primegrid status --node 127.0.0.1:50051
.\.venv\Scripts\python.exe -m primegrid submit --node 127.0.0.1:50051 --start 1 --end 1000000 --chunk-size 5000 --mode count
.\.venv\Scripts\python.exe -m primegrid status --node 127.0.0.1:50051
.\.venv\Scripts\python.exe -m primegrid result --node 127.0.0.1:50051
```

Resultado esperado ao concluir: state completed, prime_count 78498,
200 segmentos concluídos, líder 2. Os comandos imprimem JSON. Consulte
`python -m primegrid --help` e o --help de cada comando para os argumentos.

Após concluir esse job, experimente list:

```powershell
.\.venv\Scripts\python.exe -m primegrid submit --node 127.0.0.1:50051 --start 1 --end 30 --chunk-size 7 --mode list
# Espere status indicar completed antes de exportar.
.\.venv\Scripts\python.exe -m primegrid result --node 127.0.0.1:50051 --csv resultado.csv
```

CSV: uma coluna prime, valores ordenados. A exportação exige job list
concluído. Em count, result mostra quantidade, duração e total de segmentos.

## Dois computadores reais na LAN

1. Instale em cada computador. Copie config/nodes.example.json para
   config/nodes.json e substitua os IPs pelos IPv4 reais da LAN.
2. Mantenha a mesma lista de IDs, hosts e portas em ambas as cópias.
   Exemplo: computador A, ID 1, 192.168.1.10:50051; computador B, ID 2,
   192.168.1.11:50051. Os endereços anunciados devem ser acessíveis pelos peers.
3. Permita TCP de entrada na porta escolhida no firewall da rede privada.
   O servidor faz bind em 0.0.0.0:<port>. Não exponha o serviço à Internet.
4. Execute na raiz do projeto. data_dir é relativo a esse diretório.
   SQLite é local a cada máquina: não use pasta de rede nem sincronize
   bancos entre computadores.

Windows — computador A:

```powershell
New-Item -ItemType Directory -Force logs | Out-Null
.\.venv\Scripts\python.exe -m primegrid node --config config/nodes.json --id 1 | Tee-Object -FilePath logs/node_1.jsonl
```

Windows — computador B:

```powershell
New-Item -ItemType Directory -Force logs | Out-Null
.\.venv\Scripts\python.exe -m primegrid node --config config/nodes.json --id 2 | Tee-Object -FilePath logs/node_2.jsonl
```

Linux — execute no computador A e B respectivamente:

```bash
mkdir -p logs
.venv/bin/python -m primegrid node --config config/nodes.json --id 1 | tee logs/node_1.jsonl
```

```bash
mkdir -p logs
.venv/bin/python -m primegrid node --config config/nodes.json --id 2 | tee logs/node_2.jsonl
```

De um terminal adicional em qualquer computador, Windows:

```powershell
.\.venv\Scripts\python.exe -m primegrid status --node 192.168.1.10:50051
.\.venv\Scripts\python.exe scripts/verify_cluster.py --config config/nodes.json --output logs/lan-validation.json
```

Linux:

```bash
.venv/bin/python -m primegrid status --node 192.168.1.10:50051
.venv/bin/python scripts/verify_cluster.py --config config/nodes.json --output logs/lan-validation.json
```

O verificador exige dois nós acessíveis, verifica o maior ID ativo como líder,
submete [1, 1_000_000] e compara a contagem distribuída com o crivo sequencial
usando o mesmo chunk_size. Execute sem outro job ativo. Guarde o JSON e os logs
de ambos os computadores como evidência da LAN; endereços distintos por si só
não comprovam que eram máquinas físicas diferentes.

Para submissões livres, troque 127.0.0.1:50051 pelos IPs reais nos comandos
submit/status/result. Para um terceiro nó, inclua seu ID e endpoint na
configuração de todos antes de iniciar. Não há membros dinâmicos.

## Logs, testes e estado da validação

Cada linha de log contém JSON com horário UTC, ID do nó e dados do job ou
segmento. Eventos principais: election_started, election_ack, coordinator,
job_synced, job_started, task_assigned, chunk_started, result_persisted,
result_accepted, result_ack e job_completed. Não são registrados primos
individuais. Bancos: data/node_<id>.sqlite3.

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pytest -q tests/test_integration.py --basetemp=.tmp/integration
```

No Linux, use .venv/bin/python. A integração sobe dois servidores em processos
reais e portas livres, usa gRPC e subprocessos CPU. Verifica contagem,
participação de ambos os nós, persistência, duplicação idempotente, segmentos
contíguos, eleição, redirecionamento, CSV, jobs sucessivos e recusa de início
sem ACK de outro nó. Os logs ficam em subpastas do diretório --basetemp.

A Fase B passou originalmente em 82 testes locais. Na revisão
da segunda etapa, também foi inspecionado o registro `logs/lan-validation.json`,
que informa `validation=passed` e os seguintes resultados:

| Campo | Resultado registrado |
| --- | --- |
| Nós | ID 1: `10.42.237.139:50051`; ID 2: `10.42.237.208:50051` |
| Líder | ID 2 |
| Job | `04a15c9c-68f3-4032-b76c-afab064b7b7c` |
| Intervalo e segmento | `[1, 1_000_000]`; `chunk_size=5000` |
| Contagem distribuída e referência sequencial | 78.498 primos em ambos |
| Segmentos concluídos | 200 |
| Duração informada pelo verificador | 1,667976 s |

O JSON sustenta a validação funcional registrada; a identificação de dois
computadores físicos também se apoia no relato do usuário. Essa duração é a
informada pelo verificador e não deve ser comparada diretamente com o tempo
total observado pelo cliente no benchmark. Nesta cópia há `logs/node_1.jsonl`,
mas não `logs/node_2.jsonl`; a revisão não correlacionou os logs completos das
duas máquinas. A pasta `logs/` é ignorada pelo Git: inclua esses registros
separadamente no material de evidências a ser entregue.

### Revalidação conjunta de 29/11/2026

A suíte completa das Fases A–D foi executada novamente nesta revisão:
**93 testes aprovados em 117,68 s**, com Python 3.14.0 e pytest 9.1.1 no Windows.

```powershell
.\.venv\Scripts\python.exe -u -m pytest -q --basetemp=.tmp/review-requisitos/unrestricted-tests
```

## Falhas e limites da entrega atual

Para demonstrar uma falha, submeta um job maior e pressione Ctrl+C no terminal
de um worker ou do líder. Com heartbeat a cada 2 s, suspeita após 6 s e lease
de 30 s (defaults), o líder reatribui um segmento cuja lease expire. Heartbeats
incluem active_chunk_id, inclusive o segmento zero, e renovam a lease enquanto
o subprocesso CPU trabalha. O líder também renova sua própria tarefa.

Se o líder cair, o Bully elege o maior ID ativo. O novo líder bloqueia atribuições
durante a recuperação, consulta GetSnapshot dos peers disponíveis e une os
resultados por job_id/chunk_id. A fila é reconstruída a partir da especificação:
segmentos sem resultado recuperável são recalculados. Resultados tardios de
leases anteriores são aceitos uma vez; duplicatas conflitantes são rejeitadas.

Bancos preservam especificações e resultados. Reinicie o worker com o mesmo
comando, ID e data_dir: ele identifica o líder, recebe SyncJob se necessário,
reaproveita resultados locais e reenvia os resultados sem ACK. A tabela deliveries
registra o líder que confirmou cada resultado; uma troca de líder exige nova
confirmação. GetSnapshot também recupera resultados cujo ACK já havia chegado.
Após recuperação, a duração inclui o período de indisponibilidade, usando a
data de criação persistida; relógios das máquinas devem estar sincronizados.

Testes da Fase C (processos reais com quedas forçadas):

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_recovery.py --basetemp=.tmp/recovery
```

A suíte derruba worker durante tarefa, derruba líder após persistência de
resultados, reinicia worker e simula perda do ACK durável. Também testa renovação,
expiração e resultado tardio. Somente os testes reduzem os tempos; configurações
de demonstração mantêm 2/6/30 s. Em LAN, repita os cenários guardando os logs
leader_suspected, lease_expired, queue_rebuilt e job_completed.

A validação isolada da Fase C terminou com 87 testes aprovados em 28/11/2026,
antes da implementação do benchmark da Fase D.
A revalidação conjunta de 29/11/2026 também aprovou os cinco casos de
`tests/test_recovery.py`: renovação/expiração de lease e resultado tardio;
reconstrução que preserva segmentos concluídos; queda do worker; queda do líder;
e reinício do worker com reenvio de resultados duráveis sem confirmação.
As quedas foram exercitadas em processos locais. Os arquivos LAN inspecionados
não documentam uma campanha de injeção de falhas entre computadores físicos.
O modelo é LAN com crash-stop e perdas temporárias de comunicação, sem garantia
de líder único ou consistência sob partições arbitrárias. Não há autenticação,
múltiplos jobs simultâneos, REST ou interface gráfica.

## Benchmark (Fase D)

O comando usa o mesmo count_range, crivo e chunk_size no baseline sequencial,
sem RPC. Mede com time.perf_counter() e exige no mínimo três repetições por
cenário. A execução local cria clusters isolados, com portas livres e SQLite
próprio, para 1, 2 e 3 executores; não usa nem altera config/nodes.json.

Windows:

```powershell
.\.venv\Scripts\python.exe -m primegrid benchmark --start 1 --end 1000000 --chunk-size 250000 --runs 3 --csv metrics/local.csv
```

Linux:

```bash
.venv/bin/python -m primegrid benchmark --start 1 --end 1000000 --chunk-size 250000 --runs 3 --csv metrics/local.csv
```

O CSV contém cenário, repetição, intervalo, chunk_size, duração, contagem,
segmentos concluídos, executores, processos servidores, hardware, eventos de
falha, job_id, ambiente e speedup = T_sequencial / T_distribuído. O baseline
da repetição correspondente é usado no cálculo. As linhas são gravadas à medida
que os jobs terminam; uma falha posterior não apaga medições anteriores.
Configurações, bancos e logs ficam em uma pasta metrics/local_artifacts_<id>.

Uma configuração com um servidor isolado não pode confirmar StartJob, pois
a especificação exige ACK de outro nó. Por isso o cenário de um executor é
identificado como one_worker_with_metadata_replica: um nó calcula e um segundo
servidor executa apenas coordenação/réplica (--coordinator-only). O CSV informa
compute_nodes=1 e server_processes=2; **não é uma medição de um único servidor**.
Nos cenários de dois e três executores, todos os servidores também calculam.
Essa distinção preserva o protocolo de início sem dispensar a replicação.

O tempo distribuído começa antes de StartJob e termina na consulta do resultado
completed. Inclui sincronização, RPCs, commits SQLite, inicialização do subprocesso
CPU no primeiro job, execução e polling de resultado; exclui a partida e eleição
dos servidores. O processo CPU é reaproveitado entre repetições. O baseline
inclui geração dos primos-base a cada job. A duração registrada pelo líder é
exibida em result; o CSV usa o tempo total observado pelo cliente.

Para comparar computadores reais, inicie o cluster LAN conforme o roteiro e,
sem outro job ativo, execute:

```powershell
.\.venv\Scripts\python.exe -m primegrid benchmark --start 1 --end 100000000 --chunk-size 250000 --runs 3 --node 192.168.1.10:50051 --node 192.168.1.11:50051 --hardware "Baseline: CPU/SO/RAM; ID1: CPU/SO/RAM; ID2: CPU/SO/RAM; rede: tipo/velocidade" --csv metrics/lan_2.csv
```

Substitua as descrições pelo hardware real. Para três nós, configure todos os
peers antes da partida, inicie o terceiro nó e repita incluindo
`--node 192.168.1.12:50051`, seu hardware e `--csv metrics/lan_3.csv`.
No Linux, use .venv/bin/python. Nesse modo não são iniciados nem encerrados
servidores pelo benchmark. O baseline roda no computador do cliente; a descrição
de hardware deve identificá-lo. Falhas remotas são marcadas see_node_logs:
correlacione os job_ids do CSV com os logs dos nós para registrar o ocorrido.

### Interpretação e limites experimentais

Mais executores não garantem menor duração: RPCs, SQLite, sincronização,
subprocessos e polling podem dominar intervalos pequenos. Replicação e snapshots
também custam tempo. Com poucos segmentos, alguns executores podem não receber
tarefas. Compare intervalos e chunk_size idênticos, descreva caches, hardware,
rede e falhas, e mantenha separadas execuções sem falhas e com recuperação.

O experimento local usa um único computador e compartilha CPU, memória e disco;
não comprova aceleração em LAN nem substitui medições entre computadores físicos.
A primeira repetição inclui o custo de inicialização do processo CPU; as seguintes
o reaproveitam. Intervalos curtos servem à verificação funcional, não sustentam
conclusões gerais de escalabilidade. Testes de falha usam tempos reduzidos;
o benchmark usa os defaults 2/6/30 s. Partições persistentes, split-brain e falha
simultânea de todos os nós não têm garantia de disponibilidade/consistência.

### Evidência local de 28/11/2026

A suíte conjunta das Fases A–D terminou com 93 testes aprovados
(`python -m pytest -q`), incluindo seis testes específicos do benchmark.

O arquivo metrics/local.csv registra 12 medições: três baselines e três execuções
por cenário de 1/2/3 executores, em [1, 1_000_000], chunk_size=250000.
Todas encontraram 78.498 primos em quatro segmentos. Os tempos sequenciais
ficaram entre 0,0033 e 0,0044 s; os distribuídos entre 0,189 e 1,666 s.
Nesse intervalo pequeno, o custo de distribuição superou o trabalho do crivo.
Esses números são uma medição deste ambiente, não uma previsão para LAN.
O hardware e os valores completos de speedup estão no CSV; logs e configurações
estão na pasta de artefatos indicada em cada linha.

### Evidência de desempenho em LAN inspecionada em 29/11/2026

O arquivo [metrics/lan_2.csv](metrics/lan_2.csv) contém três repetições
sequenciais e três distribuídas em dois nós, para `[1, 100_000_000]`,
`chunk_size=250000`, modo count e 400 segmentos. Todas as seis medições
registram **5.761.455 primos** e 400 segmentos concluídos. O CSV foi inspecionado
nesta revisão; os experimentos LAN não foram executados novamente e o arquivo
não registra sua data de coleta.

O hardware declarado no CSV é ID 1: Intel Core i5-1235U, 8 GB de RAM,
Windows 11; ID 2: Intel Core i7-1355U, 16 GB de RAM, Windows 11; rede Wi-Fi.
O baseline roda no computador cliente, mas o campo de hardware deste arquivo
não identifica explicitamente qual das máquinas executou o cliente. Também
não informa a velocidade da rede nem a versão do Python utilizada na LAN.

| Repetição | Sequencial (s) | Distribuído, 2 nós (s) | Speedup (`T_seq / T_dist`) |
| --- | ---: | ---: | ---: |
| 1 | 0,522847 | 20,493994 | 0,025512 |
| 2 | 0,446732 | 17,486938 | 0,025547 |
| 3 | 0,520612 | 18,762857 | 0,027747 |
| Média dos tempos | 0,496730 | 18,914596 | — |

A razão entre os tempos médios é `0,496730 / 18,914596 = 0,026262`.
Logo, neste cenário, a execução distribuída demorou aproximadamente
**38,08 vezes o tempo sequencial**. A média dos speedups por repetição é
0,026269; ela é uma estatística diferente da razão entre os tempos médios.
Não houve aceleração neste experimento.

O resultado demonstra igualdade da contagem final com a referência e fornece
uma comparação de desempenho. Os tempos são compatíveis com um custo de
distribuição superior ao trabalho de cálculo, mas não permitem atribuir a
diferença a um componente isolado: faltam medições separadas de RPCs, rede,
SQLite, sincronização e cálculo. São três repetições em uma configuração;
não sustentam uma conclusão geral sobre escalabilidade. Os experimentos local
e LAN usam intervalos diferentes e não formam uma comparação direta entre redes.