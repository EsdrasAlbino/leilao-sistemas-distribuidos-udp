# Sistema de Leilão Distribuído UDP

Sistema distribuído cliente-servidor para gerenciamento de leilão online em tempo real usando Sockets UDP.

## 📋 Descrição

Este projeto implementa um sistema de leilão em tempo real onde:

- **Servidor**: Mantém conexões UDP persistentes com todos os licitantes, gerencia o estado do leilão (lance atual, ID do proponente, tempo restante)
- **Cliente**: Conecta ao servidor para participar do leilão, podendo enviar lances e consultar o status

### Funcionalidades Principais

- ✅ Comunicação via Sockets UDP
- ✅ Registro de múltiplos clientes simultâneos
- ✅ Comando `BID <valor>` para enviar lances
- ✅ Comando `STATUS` para consultar estado do leilão
- ✅ Validação de lances (deve ser maior que o atual)
- ✅ Sincronização thread-safe para lances concorrentes (operação atômica)
- ✅ Notificação broadcast para todos os clientes quando há novo lance
- ✅ Temporizador do leilão com avisos de tempo
- ✅ Anúncio do vencedor ao final

## 🛠️ Requisitos

- Python 3.7+
- Nenhuma dependência externa necessária (usa apenas bibliotecas padrão)

## 🚀 Como Executar

### 1. Iniciar o Servidor

```bash
cd project-udp
python server.py
```

O servidor irá:
- Iniciar na porta 5000 (configurável)
- Exibir informações do item em leilão
- Aguardar conexões de clientes

### 2. Conectar Clientes

Em terminais separados, execute:

```bash
# Cliente conectando ao servidor local
python client.py

# Ou especificando host e porta
python client.py localhost 5000
python client.py 192.168.1.100 5000
```

## 📝 Comandos do Cliente

| Comando | Descrição |
|---------|-----------|
| `BID <valor>` | Envia um lance com o valor especificado |
| `STATUS` | Solicita o estado atual do leilão |
| `HELP` | Exibe ajuda com comandos disponíveis |
| `QUIT` ou `EXIT` | Desconecta e sai do programa |

### Exemplos de Uso

```
[joao] > BID 150
✅ SEU LANCE FOI ACEITO!
💰 Valor: R$ 150.00
⏱️  Tempo restante: 95 segundos

[joao] > STATUS
📊 STATUS DO LEILÃO
📦 Item: Quadro Original - Arte Moderna
🏷️  Estado: ATIVO
💰 Lance atual: R$ 150.00
👤 Licitante atual: joao
⏱️  Tempo restante: 90 segundos
👥 Clientes conectados: 2
```

## 🔧 Configuração

### Servidor (`server.py`)

```python
HOST = '0.0.0.0'      # Endereço de escuta
PORT = 5000           # Porta do servidor
AUCTION_DURATION = 120  # Duração do leilão em segundos

AUCTION_ITEM = {
    "name": "Quadro Original - Arte Moderna",
    "description": "Pintura a óleo sobre tela, 100x80cm",
    "starting_price": 100.00
}
```

### Cliente (`client.py`)

```python
DEFAULT_HOST = 'localhost'
DEFAULT_PORT = 5000
```

## 🏗️ Arquitetura

### Protocolo de Comunicação

O sistema usa mensagens JSON sobre UDP:

**Comandos do Cliente → Servidor:**
- `CONNECT <client_id>` - Registra cliente no leilão
- `BID <valor>` - Envia um lance
- `STATUS` - Solicita estado atual
- `DISCONNECT` - Remove registro do cliente

**Respostas do Servidor → Cliente:**
```json
{
    "type": "BID_ACCEPTED|BID_REJECTED|STATUS|NEW_BID|...",
    "data": { ... },
    "timestamp": 1234567890.123
}
```

### Sincronização

O servidor utiliza `threading.Lock()` para garantir operações atômicas ao registrar lances concorrentes:

```python
with self.lock:
    # Validação e registro atômico do lance
    minimum_bid = self.current_bid.value if self.current_bid else self.starting_price
    
    if value <= minimum_bid:
        # Lance rejeitado
        return
    
    # Registra o novo lance vencedor de forma atômica
    self.current_bid = Bid(value=value, bidder_id=client_id, timestamp=time.time())
```

### Notificação Broadcast

Quando um novo lance válido é registrado, o servidor notifica imediatamente todos os outros clientes conectados:

```python
def _broadcast_new_bid(self, bid_info, exclude_address):
    for addr in self.connected_clients:
        if addr != exclude_address:
            self.socket.sendto(message, addr)
```

## 📊 Diagrama de Sequência

```
Cliente A          Servidor          Cliente B
    |                 |                   |
    |-- CONNECT ----->|                   |
    |<-- CONNECTED ---|                   |
    |                 |<---- CONNECT -----|
    |                 |---- CONNECTED --->|
    |                 |                   |
    |-- BID 150 ----->|                   |
    |<- BID_ACCEPTED -|                   |
    |                 |---- NEW_BID ----->|
    |                 |                   |
    |                 |<---- BID 200 -----|
    |<--- NEW_BID ----|--- BID_ACCEPTED ->|
    |                 |                   |
    |-- STATUS ------>|                   |
    |<--- STATUS -----|                   |
    |                 |                   |
    |       [TEMPO ESGOTADO]              |
    |<- AUCTION_ENDED-|-- AUCTION_ENDED ->|
```

## ⚠️ Observações sobre UDP

- **UDP não garante entrega**: Em produção, considere implementar confirmação de recebimento
- **UDP não garante ordem**: Mensagens podem chegar fora de ordem
- **UDP é mais rápido**: Menor latência comparado ao TCP, ideal para tempo real

## 📁 Estrutura do Projeto

```
project-udp/
├── server.py       # Servidor de leilão UDP
├── client.py       # Cliente de leilão UDP
└── README.md       # Esta documentação
```

## 🧪 Testando o Sistema

1. Abra 3 terminais
2. Terminal 1: Execute o servidor
3. Terminal 2: Execute um cliente (ex: "Alice")
4. Terminal 3: Execute outro cliente (ex: "Bob")
5. Faça lances alternados e observe as notificações em tempo real

## 📄 Licença

Projeto acadêmico para disciplina de Redes e Sistemas Distribuídos.
# leilao-sistemas-distribuidos-udp
