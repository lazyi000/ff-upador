# ff-upador

Bot de level-up por UDP para Free Fire, em Python async, com um módulo de **presença ativa** (anti-AFK) para a partida.

Fluxo completo: login (HTTP + AES), `MajorLogin`, `GetLoginData`, gateway TCP com `StartMatch`, handshake UDP (`HELLO` → `THUNDER` → `SHARMA` → `JOIN_MATCH`), e dentro da partida o `presence.py` mantém a sessão viva com heartbeat, ACK, movimento e ação dummy até o mínimo de 120 s, só então marcando a partida como concluída.

Projeto derivado do repositório público [`sabbirtop111/FF-UDP`](https://github.com/sabbirtop111/FF-UDP) (`lv.py`, `message_ids.py`, `thunderFF_pb2.py`) com o módulo de presença e o encaixe no `play_game()` adicionados por cima.

## Requisitos

- Python 3.10+ (testado em 3.13)
- Windows, Linux ou macOS com acesso UDP de saída
- Conta Free Fire com UID e senha

## Instalação

```bash
git clone https://github.com/lazyi000/ff-upador.git
cd ff-upador
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

O `.env` é opcional para rodar (o `lv.py` já tem padrões para tudo), mas é onde ficam região, ritmo de matchmaking e tempos de sessão.

## Uso

```bash
python lv.py
```

O programa pede:

- `UID`: o UID da conta
- `Password`: a senha da conta
- `Region`: região (padrão `ME`; lista em `REGION_PREFIX`)

Depois disso o worker padrão (`account_loop_guest` → `run_account_worker` → `functional_br` → `play_game`) é iniciado e roda sozinho: login, busca de partida, partida UDP com presença ativa, checagem de perfil/EXP e reconexão.

## Estrutura

```
ff-upador/
├── lv.py               # bot principal (login, TCP gateway, play_game UDP)
├── presence.py         # módulo de presença ativa (anti-AFK)
├── message_ids.py      # mapa cmd -> nome das mensagens do protocolo
├── thunderFF_pb2.py    # protobufs gerados (MajorLogin, StartMatch, ...)
├── tests/
│   └── test_presence.py
├── requirements.txt
├── .env.example
└── .gitignore
```

## Como funciona

1. **Login** — `process_account_uid_pass()` autentica via HTTP, faz `MajorLogin` e `GetLoginData`, e devolve token, endereço do gateway funcional e dados de perfil.
2. **Gateway TCP** — `functional_br()` conecta no endereço funcional, manda keepalive e `StartMatch` a cada `START_MATCH_INTERVAL_SECONDS`.
3. **Match recebido** — o pacote do servidor traz `token`, `udp_key`, `match_code` e `server_ip_port`. O bot monta `THUNDER` (cmd 447) e `SHARMA` (cmd 448) em `build_match_startup_packets()` e chama `play_game()`.
4. **Handshake UDP** — `play_game()` manda `HELLO`, aguarda a resposta, envia `THUNDER` + `PREPARE_ACK` + `SHARMA` e espera `JOIN_MATCH` (cmd 100), respondendo `PING`/`ACK`/`HELLO` com `reply_for()`.
5. **Presença ativa** — ao receber `JOIN_MATCH`, `presence.on_match_joined()` libera o `activity_simulator`, que passa a mandar a cada 2,0–3,5 s (jitter):
   - heartbeat (`UDP_PING`, cmd 3, sem criptografia, contador de ms);
   - ACK (`UDP_ACK`, cmd 2, `b"\x01\x00"`);
   - movimento dummy (`UDP_PLAYER_STATE_SYNC`, cmd 2001, posição em random walk);
   - a cada 2 ciclos, ação dummy (`RUDP_PLAYER_DO_ACTION`, cmd 204, com `orderId` próprio).
6. **Fechamento** — timeouts locais (`session_limit`, `idle_timeout`) só encerram a sessão se `should_close_match()` deixar, ou seja, com `JOIN_MATCH` recebido e no mínimo 120 s desde o início do match. No `finally`, `mark_match_completed()` marca a partida como concluída se as condições bateram.

## Módulo `presence.py`

Independente de dependências externas (só stdlib) e do módulo do upador: procura `build_packet()` e `layouts_from_mask()` em `lv.py`, no `__main__` ou no módulo indicado por `FF_PROTO_MODULE`.

### API

| Função | O que faz |
|---|---|
| `activity_simulator(sock, ip, port, key_bytes, match_code, stop_event, require_join=True)` | Loop async que envia o ciclo de presença enquanto `stop_event` não for setado. Com `require_join=True` (padrão) espera `on_match_joined()`. |
| `send_alive_heartbeat(...)` | Envia um `UDP_PING` (cmd 3) com contador de ms; chaves rotativas. |
| `send_presence_ack(...)` | Envia um `UDP_ACK` (cmd 2) com `b"\x01\x00"`. |
| `send_movement_dummy(...)` | Envia `UDP_PLAYER_STATE_SYNC` (cmd 2001) com posição jitterizada. |
| `send_action_dummy(...)` | Envia `RUDP_PLAYER_DO_ACTION` (cmd 204) com `action_id` aleatório e timestamp. |
| `on_match_joined(match_code)` | Marca o join, zera timer/contadores e sorteia a posição inicial. |
| `force_min_match_time(min_seconds=120)` | Define o tempo mínimo de partida (padrão 120 s). |
| `should_close_match(joined, start_time, last_activity)` | `True` só com join e tempo decorrido ≥ mínimo. Aceita `start_time` de `time.time()` ou `time.monotonic()`. |
| `mark_match_completed()` | Marca e retorna `True` só se o mínimo já bateu; antes retorna `False`. |

`stop_event` pode ser `asyncio.Event` ou `threading.Event` (o stop responde em até 0,1 s nos dois casos).

### Encaixe no `play_game()`

O `lv.py` já está integrado:

- `import presence` no topo;
- `asyncio.create_task(presence.activity_simulator(sock, resolved_ip, port, udp_key_bytes, match_code, ping_stop))` junto ao keepalive;
- `presence.on_match_joined(match_code)` no ramo do `JOIN_MATCH`;
- timeouts locais passam por `presence.should_close_match(...)` antes de dar `break`;
- no `finally`: `should_close_match(...)` → `mark_match_completed()`, depois `ping_stop.set()` e cancelamento das tasks.

### Limites conhecidos

- **Corpo de movimento (2001) e ação (204)**: os IDs são os reais do `message_ids.py`, mas o body é um layout padrão (24 B para movimento: `seq u32 | ts u32 | x f32 | y f32 | z f32 | yaw f32`; 8 B para ação: varints `action_id` + `ts_ms`). Se o servidor ignorar ou derrubar por isso, troque apenas o `body` dentro de `send_movement_dummy()`/`send_action_dummy()` por um payload real capturado de uma partida.
- `PACKET_END` (cmd 103/107) vindo do servidor fecha a sessão na hora; o mínimo de 120 s vale para os timeouts locais.
- O contador de `orderId` do RUDP começa em 2 (0 e 1 são usados por `THUNDER`/`SHARMA`).

## Configuração

Todas as variáveis aceitas estão em `.env.example` com o padrão comentado. As principais:

| Variável | Padrão | Função |
|---|---|---|
| `DEFAULT_ACCOUNT_REGION` | `ME` | Região padrão do prompt. |
| `START_MATCH_INTERVAL_SECONDS` | `3` | Intervalo entre `StartMatch` (1–30 s). |
| `MATCHMAKING_MIN_GAP_SECONDS` | `1.2` | Espaço mínimo global entre `StartMatch` (0.2–10 s). |
| `UDP_IDLE_RECONNECT_SECONDS` | `180` | Idle máximo após o join antes de reconectar (s). |
| `UDP_JOIN_TIMEOUT_SECONDS` | `75` | Espera máxima por `JOIN_MATCH` após os pacotes de startup (s). |
| `FF_PROTO_MODULE` | `lv` | Módulo onde o `presence.py` procura `build_packet`/`layouts_from_mask`. |

## Testes

```bash
python -m unittest discover -s tests -v
```

Os testes sobem sockets UDP reais em `127.0.0.1`, usam um módulo `lv` falso e verificam:

- bloqueio de fechamento/conclusão antes de `JOIN_MATCH` + 120 s;
- `gate_start` antigo não vaza para a próxima partida;
- `should_close_match` sozinho já acorda o simulador;
- sequência de pacotes por ciclo (heartbeat → ACK → movimento → ação a cada 2 ciclos) e flags/layout corretos;
- `activity_simulator` só manda depois do join e para rápido com `asyncio.Event` ou `threading.Event`.

## Créditos

- Base do protocolo e do fluxo UDP: [`sabbirtop111/FF-UDP`](https://github.com/sabbirtop111/FF-UDP) (o repositório original não inclui arquivo de licença).
- `presence.py`, integração no `play_game()`, testes e documentação: este repositório.

> Aviso de uso: automação de partida viola os Termos de Serviço do jogo e pode resultar em banimento da conta. Use por sua conta e risco, de preferência em contas próprias.
