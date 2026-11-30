# Projeto 3 — MOM (Programacao Paralela e Distribuida)

Aplicacao Python com interface de cliente e dashboard Tkinter, dois leitores concorrentes,
RabbitMQ como **broker de mensagens**, tres workers em **processos independentes** e
publicacao/assinatura de resultados via **topic exchange**.

## Arquitetura

```text
                  CLIENTE (main.py)
                   arquivo + termos
                    /         \
             leitor par      leitor impar       (2 threads independentes)
                    \         /
                 RabbitMQ: fila de linhas       (Work Queue)
                    /    |    \
                Worker1 Worker2 Worker3         (3 processos)
                    \    |    /
              RabbitMQ: topic exchange          (Publish/Subscribe)
                         |
                    DASHBOARD                    (Subscriber Tkinter)
```

- **Fila de linhas:** uma mensagem por linha; cada mensagem e entregue a um worker.
- **Topico:** cada worker publica a contagem da linha; o dashboard acumula os numeros.
- **Sincronizacao:** o cliente espera o subscriber estar inscrito antes de iniciar os leitores,
  aguarda ambos os leitores finalizarem e so entao envia tres mensagens de parada.
- **Fim:** apos os workers encerrarem, envia evento `finish` com o total de linhas esperado e remove a fila do job.
- **Integridade:** `basic_ack` do worker ocorre apos publicar o resultado, `prefetch_count=1` e as tarefas
  sao persistentes. O dashboard confirma cada resultado somente depois de copia-lo para sua fila interna.
- **Semantica de entrega:** o processamento e **at-least-once**. Uma falha entre a publicacao do resultado
  e o ACK da tarefa pode gerar redelivery. O dashboard deduplica por `(job_id, line_number)`, mas nao existe
  garantia exactly-once. A fila do dashboard e efemera e nao recupera resultados depois de uma desconexao.

## Pre-requisitos

- Python 3.10+ (Tkinter instalado; no Windows vem com a distribuicao convencional).
- Docker Desktop em execucao (ou RabbitMQ instalado diretamente e ativo em `localhost:5672`).

## Windows / PowerShell: iniciar

```powershell
cd caminho\para\projeto_mom_python
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

docker compose up -d
python main.py
```

Escolha `amostras/entrada.txt`, digite `python, java, computacao`, clique em
**Iniciar processamento**. Os dois leitores comecam a enviar linhas, tres workers
processam a fila e o dashboard mostra os totais.

Se PowerShell bloquear a ativacao, use `.\.venv\Scripts\python.exe` nos comandos
sem precisar ativar o ambiente.

**Painel de gerenciamento RabbitMQ:** <http://localhost:15672> (usuario `guest`, senha `guest`).
Porta 5672 e a conexao AMQP utilizada pelo Python; 15672 e a interface web do broker.

Para encerrar o broker:

```powershell
docker compose down
```

## Testes

Testes unitarios, sem RabbitMQ:

```powershell
python -m pip install -r requirements.txt pytest
python -m pytest -q -m "not integration"
```

Testes de integracao (Docker Desktop deve estar aberto e o container ativo):

```powershell
docker compose up -d
python -m pytest -q -m integration
```

Tambem e possivel executar tudo com `python -m pytest -q`. Se `localhost:5672` estiver
indisponivel, os testes de integracao exibem `SKIPPED` explicitamente; eles nao iniciam
Docker automaticamente.

Variaveis opcionais: `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER`,
`RABBITMQ_PASSWORD`, `MOM_JOB_TIMEOUT`, `MOM_DASHBOARD_READY_TIMEOUT`,
`MOM_PROCESS_TERMINATE_TIMEOUT`, `MOM_AMQP_SOCKET_TIMEOUT` e
`MOM_AMQP_BLOCKED_TIMEOUT`. Os tempos sao informados em segundos.

## Estrutura e papel de cada arquivo

| Arquivo | Responsabilidade |
|---|---|
| `main.py` | Cliente, inicializacao e coordenacao dos componentes |
| `config.py` | Conexoes e nomes das filas/topicos |
| `reader.py` | Separa linhas pares e impares, sem depender do broker |
| `producer.py` | Leitores de linhas pares e impares; produtores |
| `worker.py` | Consumidores, contagem e publicacao de resultados |
| `counter.py` | Regras de contagem e palavras-chave |
| `dashboard.py` | Subscriber e painel de contagem ao vivo |
| `docker-compose.yml` | Broker RabbitMQ local |
| `tests/` | Testes unitarios e testes de integracao RabbitMQ |
| `pytest.ini` | Registro do marcador de integracao |

## Explicacao das partes importantes para apresentar

1. **MOM** desacopla os componentes. O leitor nao conhece o worker e vice-versa.
2. **Paralelismo**: duas threads para leitura e tres processos Python para contagem.
3. **Distribuicao do trabalho**: na fila, uma mensagem vai para um consumidor por vez.
4. **Pub/Sub**: os workers publicam resultados no exchange do tipo `topic`, no padrao `job.<id>.contagem`;
   o dashboard possui uma fila temporaria assinada com a chave `job.<id>.#`.
5. **Corretude**: linha 1 e impar; linha 2 e par. Cada numero e enviado uma vez
   por um dos leitores, e cada resultado e somado uma vez no dashboard.
6. **Termino**: tres sinais `stop` sao enviados apos os dois produtores encerrarem;
   os workers os consomem e saem. Um evento `finish` informa o total esperado.
7. **Cancelamento**: fechar o dashboard ou o cliente sinaliza o coordenador, que interrompe
   produtores cooperativamente, encerra os processos com prazo e limpa a fila do job.

## Limites desta versao didatica

- Arquivo de entrada deve estar em UTF-8; a busca nao remove acentos (ex.: `computacao` != `computação`).
- Para simplificar, **cada leitor percorre o arquivo todo** e publica apenas sua metade;
  isso aumenta as leituras de disco, mas garante a separacao par/impar de forma clara.
- Cada linha inteira e uma tarefa. Expressoes quebradas entre duas linhas nao contam.
- O dashboard guarda o identificador de cada linha processada, usando memoria proporcional
  ao numero de linhas, para prevenir duplicacoes de contagem em redeliveries.
- O ACK do subscriber depois do enfileiramento interno protege a transferencia da thread AMQP,
  mas nao garante que o resultado sera exibido se a janela for fechada antes da atualizacao Tkinter.
- Em falhas de workers, ha possibilidade de reenvio de mensagens, mas o subscriber nao e
  persistente; o prototipo nao implementa transacao de ponta a ponta nem recuperacao de jobs interrompidos.
- Mensagens de trabalho invalidas sao descartadas sem requeue e fazem o worker terminar com erro;
  o coordenador considera o job malsucedido. Falhas transitorias de publicacao continuam permitindo redelivery.
- O timeout global padrao e de 300 segundos. Ajuste `MOM_JOB_TIMEOUT` para arquivos maiores.
