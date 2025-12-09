#!/usr/bin/env python3
"""
Cliente UDP para Sistema de Leilão Online em Tempo Real
Permite conectar ao servidor de leilão, fazer lances e receber notificações.
"""

import socket
import threading
import json
import sys
import time
from datetime import datetime

# Configurações padrão
DEFAULT_HOST = 'localhost'
DEFAULT_PORT = 5000


class AuctionClient:
    """Cliente de leilão UDP com suporte a recebimento assíncrono"""

    def __init__(self, host: str, port: int, client_id: str):
        self.host = host
        self.port = port
        self.client_id = client_id
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.settimeout(0.5)  # Timeout para permitir verificar running

        # Bind local para receber mensagens do servidor
        self.socket.bind(('', 0))
        self.local_port = self.socket.getsockname()[1]

        self.server_address = (host, port)
        self.running = False
        self.connected = False

    def connect(self):
        """Conecta ao servidor de leilão"""
        self.running = True

        # Inicia thread para receber mensagens
        self.receiver_thread = threading.Thread(target=self._receive_messages)
        self.receiver_thread.daemon = True
        self.receiver_thread.start()

        # Envia comando de conexão
        self._send_command(f"CONNECT {self.client_id}")

        # Aguarda confirmação
        time.sleep(0.5)

        if self.connected:
            return True
        return False

    def send_bid(self, value: float):
        """Envia um lance para o servidor"""
        if not self.connected:
            print("Você não está conectado ao servidor!")
            return
        self._send_command(f"BID {value}")

    def get_status(self):
        """Solicita o estado atual do leilão"""
        if not self.connected:
            print("Você não está conectado ao servidor!")
            return
        self._send_command("STATUS")

    def disconnect(self):
        """Desconecta do servidor"""
        self._send_command("DISCONNECT")
        self.running = False
        self.connected = False
        time.sleep(0.3)
        self.socket.close()

    def _send_command(self, command: str):
        """Envia comando para o servidor"""
        try:
            self.socket.sendto(command.encode('utf-8'), self.server_address)
        except socket.error as e:
            print(f"Erro ao enviar comando: {e}")

    def _receive_messages(self):
        """Thread que recebe mensagens do servidor"""
        while self.running:
            try:
                data, _ = self.socket.recvfrom(4096)
                message = json.loads(data.decode('utf-8'))
                self._handle_message(message)
            except socket.timeout:
                continue
            except json.JSONDecodeError as e:
                print(f"Erro ao decodificar mensagem: {e}")
            except socket.error as e:
                if self.running:
                    print(f"Erro no socket: {e}")

    def _handle_message(self, message: dict):
        """Processa mensagem recebida do servidor"""
        msg_type = message.get("type", "")
        data = message.get("data", {})

        if msg_type == "CONNECTED":
            self._handle_connected(data)
        elif msg_type == "BID_ACCEPTED":
            self._handle_bid_accepted(data)
        elif msg_type == "BID_REJECTED":
            self._handle_bid_rejected(data)
        elif msg_type == "NEW_BID":
            self._handle_new_bid(data)
        elif msg_type == "STATUS":
            self._handle_status(data)
        elif msg_type == "TIME_WARNING":
            self._handle_time_warning(data)
        elif msg_type == "AUCTION_ENDED":
            self._handle_auction_ended(data)
        elif msg_type == "ERROR":
            print(f"Erro: {data}")
        elif msg_type == "DISCONNECTED":
            print(f"{data}")
        else:
            print(f"Mensagem: {msg_type} - {data}")

    def _handle_connected(self, data: dict):
        """Processa confirmação de conexão"""
        self.connected = True
        item = data.get("item", {})
        current_bid = data.get("current_bid")
        time_remaining = data.get("time_remaining", 0)

        print("\n" + "=" * 60)
        print("CONECTADO AO LEILÃO")
        print("=" * 60)
        print(f"Item: {item.get('name', 'N/A')}")
        print(f"Descrição: {item.get('description', 'N/A')}")

        if current_bid:
            print(
                f"Lance atual: R$ {current_bid['value']:.2f} (por {current_bid['bidder_id']})")
        else:
            print(f"Preço inicial: R$ {item.get('starting_price', 0):.2f}")

        print(f"Tempo restante: {time_remaining} segundos")

        if not data.get("auction_active", True):
            print("O leilão já foi encerrado!")

        print("=" * 60 + "\n")

    def _handle_bid_accepted(self, data: dict):
        """Processa confirmação de lance aceito"""
        print("\n" + "-" * 40)
        print("SEU LANCE FOI ACEITO!")
        print(f"Valor: R$ {data.get('value', 0):.2f}")
        print(f"Tempo restante: {data.get('time_remaining', 0)} segundos")
        print("-" * 40 + "\n")

    def _handle_bid_rejected(self, data: str):
        """Processa lance rejeitado"""
        print("\n" + "-" * 40)
        print(f"❌ LANCE REJEITADO: {data}")
        print("-" * 40 + "\n")

    def _handle_new_bid(self, data: dict):
        """Processa notificação de novo lance"""
        print("\n" + "🔔" * 20)
        print("NOVO LANCE REGISTRADO!")
        print(f"Valor: R$ {data.get('value', 0):.2f}")
        print(f"Licitante: {data.get('bidder_id', 'Desconhecido')}")
        print(f"Tempo restante: {data.get('time_remaining', 0)} segundos")
        print("🔔" * 20 + "\n")

    def _handle_status(self, data: dict):
        """Processa resposta de status"""
        item = data.get("item", {})
        current_bid = data.get("current_bid")
        time_remaining = data.get("time_remaining", 0)
        active = data.get("auction_active", False)
        clients = data.get("connected_clients", 0)

        print("\n" + "=" * 60)
        print("STATUS DO LEILÃO")
        print("=" * 60)
        print(f"Item: {item.get('name', 'N/A')}")
        print(f"Estado: {'ATIVO' if active else 'ENCERRADO'}")

        if current_bid:
            print(f"Lance atual: R$ {current_bid['value']:.2f}")
            print(f"Licitante atual: {current_bid['bidder_id']}")
        else:
            print(f"Preço inicial: R$ {item.get('starting_price', 0):.2f}")
            print("Nenhum lance ainda")

        print(f"Tempo restante: {time_remaining} segundos")
        print(f"Clientes conectados: {clients}")
        print("=" * 60 + "\n")

    def _handle_time_warning(self, data: dict):
        """Processa aviso de tempo"""
        seconds = data.get("seconds_remaining", 0)
        print(f"\nAVISO: Apenas {seconds} segundos restantes!\n")

    def _handle_auction_ended(self, data: dict):
        """Processa fim do leilão"""
        winner = data.get("winner")

        print("\n" + "🎉" * 20)
        print("LEILÃO ENCERRADO!")
        print("=" * 60)
        print(f"Item: {data.get('item', 'N/A')}")

        if winner:
            print(f"VENCEDOR: {winner}")
            print(f"Lance vencedor: R$ {data.get('winning_bid', 0):.2f}")

            if winner == self.client_id:
                print("\n🎊 PARABÉNS! VOCÊ VENCEU O LEILÃO! 🎊")
        else:
            print(f"{data.get('message', 'Nenhum lance foi feito')}")

        print("=" * 60)
        print("🎉" * 20 + "\n")


def print_help():
    """Exibe ajuda com comandos disponíveis"""
    print("""
╔════════════════════════════════════════════════════════════╗
║                    COMANDOS DISPONÍVEIS                     ║
╠════════════════════════════════════════════════════════════╣
║  BID <valor>  - Faz um lance com o valor especificado      ║
║  STATUS       - Mostra o estado atual do leilão            ║
║  HELP         - Exibe esta mensagem de ajuda               ║
║  QUIT/EXIT    - Desconecta e sai do programa               ║
╚════════════════════════════════════════════════════════════╝
""")


def main():
    """Função principal do cliente"""
    # Obtém parâmetros da linha de comando
    host = DEFAULT_HOST
    port = DEFAULT_PORT

    if len(sys.argv) >= 2:
        host = sys.argv[1]
    if len(sys.argv) >= 3:
        port = int(sys.argv[2])

    # Solicita ID do cliente
    print("\n" + "=" * 60)
    print("CLIENTE DE LEILÃO UDP")
    print("=" * 60)

    client_id = input("Digite seu nome/ID de licitante: ").strip()
    if not client_id:
        client_id = f"cliente_{int(time.time()) % 10000}"
        print(f"ID gerado automaticamente: {client_id}")

    print(f"\nConectando ao servidor {host}:{port}...")

    # Cria e conecta cliente
    client = AuctionClient(host, port, client_id)

    if not client.connect():
        print("Falha ao conectar ao servidor!")
        return

    print_help()

    # Loop principal de comandos
    try:
        while client.running and client.connected:
            try:
                command = input(f"[{client_id}] > ").strip()

                if not command:
                    continue

                parts = command.split()
                cmd = parts[0].upper()

                if cmd == "BID":
                    if len(parts) < 2:
                        print("Uso: BID <valor>")
                        continue
                    try:
                        value = float(parts[1].replace(',', '.'))
                        client.send_bid(value)
                    except ValueError:
                        print("Valor inválido! Use formato numérico (ex: 150.50)")

                elif cmd == "STATUS":
                    client.get_status()

                elif cmd == "HELP":
                    print_help()

                elif cmd in ["QUIT", "EXIT", "SAIR"]:
                    print("Desconectando...")
                    client.disconnect()
                    break

                else:
                    print(f"Comando desconhecido: {cmd}")
                    print("Digite HELP para ver os comandos disponíveis")

            except EOFError:
                break

    except KeyboardInterrupt:
        print("\nInterrupção recebida...")

    finally:
        if client.connected:
            client.disconnect()
        print("Até a próxima!")


if __name__ == "__main__":
    main()
