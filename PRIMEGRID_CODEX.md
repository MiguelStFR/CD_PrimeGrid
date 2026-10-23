# PrimeGrid — Especificação de implementação para Codex

## 0. Instruções para o agente

Implemente este projeto em **Python 3.11+** seguindo a ordem da seção 8. Priorize código executável, testes e simplicidade; não adicione funcionalidades fora do escopo. Ao concluir cada etapa, execute os testes correspondentes, corrija falhas e registre um resumo curto (arquivos alterados, testes, pendências). Se já existir código no repositório, inspecione-o antes de modificar. Não solicite confirmação para decisões cobertas por esta especificação.

**Objetivo acadêmico:** sistema distribuído de cálculo **exato** dos números primos no intervalo inclusivo `[inicio, fim]`, com processamento em **pelo menos dois computadores**, paralelismo, gRPC, **eleição Bully implementada manualmente**, recuperação de falhas e análise de desempenho.

## 1. Escopo e restrições

- **Dentro do escopo:** crivo de Eratóstenes segmentado; nós coordenador/trabalhadores; fila dinâmica de segmentos; gRPC/Protocol Buffers; Bully; heartbeats; leases e reatribuição; persistência SQLite local; métricas e benchmark; CLI; testes; Docker opcional para executar os nós.
- **Fora do escopo:** interface gráfica, API REST, cloud, Kubernetes, Redis, PostgreSQL, autenticação, consenso em partições de rede, 2PC, cluster dinâmico, múltiplos jobs simultâneos.
- Topologia: lista **estática** de nós com IDs numéricos únicos e `host:port` acessível por LAN. Todos executam o mesmo programa; um é líder e todos, inclusive o líder, podem processar segmentos. O nó de maior ID **ativo** deve ser eleito (Bully).
- Modelo de falha: crash-stop/reinício e perda temporária de comunicação em LAN sem partição persistente; não prometer consistência ou liderança única sob partições arbitrárias. Não expor o serviço à Internet.
- Cada job usa `[inicio, fim]` inclusivo, `inicio >= 0`, `fim >= inicio`; `fim < 2` produz zero primos. Limite inicial configurado: `fim <= 10**12`; dimensão do intervalo `<= 10**9`. Recusar entradas que violem limites.
- Modos: `count` (padrão, só quantidade; suporta intervalos grandes) e `list` (todos os primos ordenados; limitado a intervalos de **até 1.000.000 de inteiros**). Ambos devem retornar `prime_count`; `list` permite exportar CSV. Não transportar listas enormes em modo `count`.
- Um job ativo por cluster. Logs estruturados simples; não logar cada primo nem cada candidato.

## 2. Algoritmo (implementação própria)

### 2.1 Crivo base
- Calcule uma vez por nó os primos até `math.isqrt(fim)` por Crivo de Eratóstenes. Reutilize-os para todos os segmentos do job.

### 2.2 Crivo segmentado
- Divida `[inicio, fim]` em segmentos **sem sobreposição**, `[L, R]` inclusivos, com `chunk_size = 250_000` por padrão; `chunk_id` sequencial e determinístico.
- Em cada segmento, use `bytearray` de tamanho `R-L+1`. Para cada primo-base `p`, marque os múltiplos começando em `max(p*p, ceil(L/p)*p)`, com `ceil(L/p) = (L+p-1)//p`.
- Nunca classifique `0` ou `1` como primos. Devolva `chunk_id`, `prime_count` e, somente em modo `list`, a lista ordenada de primos do segmento.
- Valide segmentos contíguos, última faixa parcial, extremos inclusivos e segmentos sem primos.
- Separe núcleo algorítmico puro de toda a camada de rede/persistência.
- Para não bloquear heartbeats ou RPCs, execute o crivo em `ProcessPoolExecutor(max_workers=1)` por nó; reaproveite o processo e os primos-base durante o job. Não use threads para o trabalho CPU-bound.

## 3. Arquitetura e fluxo

1. Os processos iniciam com a mesma configuração de peers (`id`, IP, porta). Cada nó sobe seu servidor `grpc.aio`, carrega seu SQLite local e descobre o líder/participa da eleição.
2. CLI envia `StartJob` a um nó; caso não seja líder, o cliente consulta `GetStatus` e redireciona ao líder.
3. Líder valida parâmetros, atribui `job_id` (UUID), persiste o `JobSpec`, replica o `JobSpec` aos peers disponíveis via `SyncJob` e **só confirma início após ACK de pelo menos um outro nó**.
4. Workers puxam segmentos com `RequestTask` quando livres (distribuição dinâmica). Líder mantém `pending/in_progress/done` e leases; um worker recebe no máximo um segmento de cada vez.
5. Worker calcula segmento, **persiste localmente seu resultado antes de reportar**, envia `SubmitResult` e aguarda ACK. Se a entrega falhar, reenvia até confirmação ou troca de líder.
6. Líder persiste resultado por chave `(job_id, chunk_id)`, deduplica e soma **uma única vez**; um `SubmitResult` repetido é idempotente. Heartbeats incluem `active_chunk_id` para renovar lease enquanto a execução prossegue.
7. Ao concluir todos os segmentos, líder registra job como `completed`, total de primos, tempos e metadados. Em modo `list`, combina as listas de segmentos pela ordem de `chunk_id` e exporta CSV.
8. Cliente consulta `status` e `result`; status inclui total de segmentos, concluídos, em execução, líder e nós ativos.

### Falhas e troca de líder
- Heartbeat padrão a cada **2 s**; suspeitar de falha após **6 s** sem resposta. Lease de tarefa inicial **30 s**, renovado nos heartbeats; se expirar, reatribuir.
- Implementar **Bully manualmente**: ao detectar ausência do líder, enviar `Election` a IDs maiores, aguardar ACK; se nenhum responder, assumir liderança e anunciar `Coordinator`; caso haja resposta, aguardar anúncio e repetir eleição em timeout. Na partida, eleger ID mais alto disponível. Registrar eventos de eleição.
- Toda instância conhece `job_id`/`JobSpec` graças a `SyncJob`, persistido localmente. Novo líder recupera seu SQLite e consulta os outros por `GetSnapshot` (resultados concluídos armazenados por cada nó), une os resultados por `chunk_id` e **reconstrói a fila a partir da lista determinística de segmentos**. Segmentos sem resultado recuperável voltam para `pending`, ainda que tenham sido calculados antes. Requisições antigas podem chegar: tratar por `job_id/chunk_id` e deduplicação.
- Um worker que retornar após falha carrega seu SQLite, identifica o líder vigente, sincroniza o job e reenvia resultados ainda não confirmados. Em caso de falha de todos os nós, não há garantia de disponibilidade.
- Não prometer resiliência a split-brain: documentar limitação de partições de rede e não aceitar deliberadamente dois líderes como cenário suportado.

## 4. RPCs mínimos (definir em `.proto`)

| RPC | Dados essenciais / comportamento |
|---|---|
| `GetStatus` | líder, estado do job, nós ativos, progresso e endpoint do líder |
| `StartJob` | início, fim, chunk_size, mode -> job_id ou `NOT_LEADER` |
| `SyncJob` | `JobSpec` persistido nos peers |
| `RequestTask` | `job_id`, `worker_id` -> `TASK(chunk_id,L,R)` / `WAIT` / `DONE` |
| `SubmitResult` | `job_id`, `chunk_id`, count, primos opcionais -> ACK idempotente |
| `Heartbeat` | `node_id`, `job_id`, `active_chunk_id` -> confirmação/estado do líder |
| `Election` | ID do candidato -> ACK de nó com ID maior |
| `Coordinator` | ID e endereço do líder eleito |
| `GetSnapshot` | estado local do job + resultados concluídos (usar stream se necessário) |
| `GetResult` | total e, no modo `list`, resultado exportável, sem uso em ranges grandes |

Estabeleça deadlines em todas as chamadas entre nós, retry com backoff limitado e mensagens protobuf tipadas. Expor `NOT_LEADER` com endpoint atual, quando conhecido. Não criar RPCs extras sem necessidade.

## 5. Persistência e integridade

- Usar `sqlite3` da biblioteca padrão, um arquivo por nó (`data/node_<id>.sqlite3`). Tabelas mínimas: `jobs(job_id PRIMARY KEY, spec_json, status, created_at)`, `results(job_id, chunk_id, prime_count, primes_blob NULL, PRIMARY KEY(job_id,chunk_id))`.
- SQLite local, nunca arquivo compartilhado pela rede. Manter operações de banco fora do loop CPU-bound; usar commits transacionais por resultado.
- `primes_blob`: serialização compacta (ex.: JSON + zlib), **apenas** em modo `list`, respeitando limite do modo.
- O conjunto de resultados agregados é indexado por `(job_id,chunk_id)`; nenhuma retransmissão pode aumentar a contagem. Um `chunk_id` deve corresponder sempre ao mesmo `[L,R]` calculado do `JobSpec`.
- Recuperação não implica replicação exata de tarefas em curso: reprocessamento é permitido e esperado.

## 6. Interface CLI e configuração

```bash
python -m primegrid node --config config/nodes.json --id 1
python -m primegrid submit --node 192.168.1.10:50051 --start 1 --end 100000000 --chunk-size 250000 --mode count
python -m primegrid status --node 192.168.1.10:50051
python -m primegrid result --node 192.168.1.10:50051
python -m primegrid benchmark --start 1 --end 100000000 --chunk-size 250000 --runs 3
```

`result` no modo `list` aceita `--csv resultado.csv`; no modo `count` mostra total, duração e estatísticas. Um nó não líder deve indicar/redirecionar ao líder para consultas e submissão. Comandos devem ter `--help` útil e erros legíveis.

`config/nodes.example.json`:

```json
{
  "nodes": [
    {"id": 1, "host": "192.168.1.10", "port": 50051},
    {"id": 2, "host": "192.168.1.11", "port": 50051},
    {"id": 3, "host": "192.168.1.12", "port": 50051}
  ],
  "heartbeat_sec": 2,
  "failure_after_sec": 6,
  "lease_sec": 30,
  "data_dir": "./data"
}
```

Servidor faz bind em `0.0.0.0:<port>` e anuncia o endereço da configuração. Para teste local, usar `127.0.0.1` com **portas diferentes** para cada nó. Criar `README.md` com passos completos para Linux/Windows, dependências, geração protobuf, teste com 2+ computadores LAN e exemplo de falha (`Ctrl+C` num worker ou no líder).

## 7. Estrutura de arquivos sugerida

```text
primegrid/
  __init__.py
  __main__.py            # argparse/CLI
  sieve.py                # funções puras, crivo base e segmentado
  models.py               # dataclasses e validação
  node.py                 # ciclo de vida do nó e servidor gRPC
  leader.py               # fila, leases, agregação
  worker.py               # loop de requisição e execução CPU
  election.py             # Bully
  storage.py              # SQLite, snapshots
  rpc.py                  # cliente e adaptadores gRPC
  proto/primegrid.proto   # contrato protobuf
  proto/*_pb2*.py        # código gerado
  benchmark.py
config/nodes.example.json
scripts/gen_proto.py
tests/
  test_sieve.py
  test_leader.py
  test_election.py
  test_integration.py
pyproject.toml
README.md
```

Dependências mínimas: `grpcio`, `grpcio-tools` (desenvolvimento), `protobuf`, `pytest`, `pytest-asyncio`. Biblioteca padrão para os demais módulos. Sem NumPy obrigatório: primeiro provar correção e desempenho básico.

## 8. Ordem de implementação e critérios de aceite

### Fase A — Núcleo sequencial
- `base_primes(limit)`, `sieve_segment(L,R,base_primes,include_list)`, `count_range(...)`, divisão determinística em segmentos.
- Testes: `[0,1] => 0`; `[1,10] => 4`; `[1,100] => 25`; `[1,1_000_000] => 78_498`; `[2,2] => [2]`; `[14,16] => []`; `[1,30] => [2,3,5,7,11,13,17,19,23,29]`.
- Validar mesma contagem usando diferentes tamanhos de segmento, inclusive `1` e segmentos que cruzam o quadrado de um primo.

### Fase B — Distribuição funcional (1ª entrega)
- Implementar protobuf, configuração estática, CLI, servidores gRPC, fila dinâmica, envio de resultados, SQLite e eleição Bully.
- Teste de ponta a ponta com **2 nós em processos separados**, depois 2 computadores reais na LAN. Soma distribuída idêntica à sequencial; sem sobreposição ou lacunas; resultado duplicado contado uma vez.
- Demonstrar eleição ao iniciar e identificar nó de maior ID ativo. Disponibilizar logs das principais mensagens para relatório.

### Fase C — Tolerância a falhas (2ª entrega)
- Heartbeat, expiração de lease, retry, nova eleição, `SyncJob`, `GetSnapshot` e reconstrução da fila.
- Testes automáticos ou scripts de integração: (1) matar worker durante tarefa, completar sem perdas; (2) matar líder durante job, eleger outro e completar; (3) reiniciar worker e reaproveitar resultados locais; (4) retransmitir resultado e verificar contagem idempotente.
- Simular timeouts com configuração reduzida apenas em testes; restaurar defaults na demonstração.

### Fase D — Benchmark e documentação
- Baseline sequencial com **o mesmo crivo e mesmo chunk_size**, sem RPC. Medir com `time.perf_counter()`.
- Comparar 1, 2, 3 nós, em pelo menos 3 repetições por cenário, registrando `start/end/chunk_size`, duração total, primos encontrados, chunks concluídos, nós, hardware e falhas.
- Exportar CSV de métricas e calcular `speedup = T_sequencial / T_distribuido`; **não presumir** que mais nós são mais rápidos. Documentar overhead e limites experimentais.
- `README.md`: arquitetura, pré-requisitos, execução em rede, protocolos, limitações, comandos de demonstração. Relatórios acadêmicos devem ser escritos pelos integrantes; código/logs/métricas servem de evidência.

## 9. Definição de pronto (DoD)

- [ ] Executa em Python 3.11+ com instalação reproduzível.
- [ ] Crivo sequencial e distribuído passam nos testes conhecidos.
- [ ] Dois ou mais computadores realmente trocam tarefas por gRPC.
- [ ] Bully implementado no código da aplicação e testado.
- [ ] Balanceamento dinâmico por solicitação de novos segmentos; tarefas não ficam presas em máquinas lentas.
- [ ] Ao derrubar um worker, o job termina corretamente.
- [ ] Ao derrubar o líder, novo líder retoma o job e chega ao mesmo resultado.
- [ ] Relatórios repetidos não geram dupla contagem.
- [ ] `list` exporta CSV ordenado para ranges pequenos; `count` não transfere listagens grandes.
- [ ] Benchmark reproduzível e métricas em CSV.
- [ ] CLI, exemplos de configuração e README operacionais.

**Prioridade absoluta:** resultados corretos e recuperação verificável, antes de otimizações ou recursos adicionais.
