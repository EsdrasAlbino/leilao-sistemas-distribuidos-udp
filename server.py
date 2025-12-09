#!/usr/bin/env python3
"""
Servidor UDP para Sistema de Leilão Online em Tempo Real
Implementa gerenciamento de lances com sincronização thread-safe
e notificação broadcast para todos os clientes conectados.
"""

import socket
import threading
import time
import json
from dataclasses import dataclass
from typing import Dict, Tuple, Optional

# Configurações do servidor
HOST = '0.0.0.0'
PORT = 5000
AUCTION_DURATION = 120  # Duração do leilão em segundos

# Item do leilão
AUCTION_ITEM = {
    "name": "Quadro Original - Arte Moderna",
    "description": "Pintura a óleo sobre tela, 100x80cm, artista reconhecido",
    "starting_price": 100.00
}


@dataclass
class Bid:
    """Representa um lance no leilão"""
    value: float
    bidder_id: str
    timestamp: float


class AuctionServer:
    """Servidor de leilão UDP com suporte a múltiplos clientes"""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # Estado do leilão protegido por lock para acesso thread-safe
        self.lock = threading.Lock()
        self.current_bid: Optional[Bid] = None
        self.starting_price = AUCTION_ITEM["starting_price"]
        self.auction_start_time = None
        self.auction_duration = AUCTION_DURATION
        self.auction_active = False

        # Registro de clientes conectados (endereço -> client_id)
        self.connected_clients: Dict[Tuple[str, int], str] = {}
        self.client_lock = threading.Lock()

        # Controle de execução
        self.running = False

    def start(self):
        """Inicia o servidor de leilão"""
        self.socket.bind((self.host, self.port))
        self.running = True
        self.auction_active = True
        self.auction_start_time = time.time()

        print(f"=" * 60)
        print(f"SERVIDOR DE LEILÃO UDP INICIADO")
        print(f"=" * 60)
        print(f"Endereço: {self.host}:{self.port}")
        print(f"Item: {AUCTION_ITEM['name']}")
        print(f"Descrição: {AUCTION_ITEM['description']}")
        print(f"Preço inicial: R$ {self.starting_price:.2f}")
        print(f"Duração: {self.auction_duration} segundos")
        print(f"=" * 60)

        # Thread para monitorar tempo do leilão
        timer_thread = threading.Thread(target=self._auction_timer)
        timer_thread.daemon = True
        timer_thread.start()

        # Loop principal de recebimento de mensagens
        self._receive_loop()

    def _receive_loop(self):
        """Loop principal para receber mensagens dos clientes"""
        while self.running:
            try:
                data, client_address = self.socket.recvfrom(4096)
                message = data.decode('utf-8').strip()

                # Processa mensagem em thread separada para não bloquear
                handler_thread = threading.Thread(
                    target=self._handle_message,
                    args=(message, client_address)
                )
                handler_thread.daemon = True
                handler_thread.start()

            except socket.error as e:
                if self.running:
                    print(f"Erro no socket: {e}")

    def _handle_message(self, message: str, client_address: Tuple[str, int]):
        """Processa mensagem recebida de um cliente"""
        parts = message.split(' ', 2)
        command = parts[0].upper()

        if command == "CONNECT":
            client_id = parts[1] if len(
                parts) > 1 else f"client_{client_address[1]}"
            self._handle_connect(client_address, client_id)

        elif command == "BID":
            if len(parts) < 2:
                self._send_response(
                    client_address, "ERROR", "Uso: BID <valor>")
                return
            try:
                value = float(parts[1])
                self._handle_bid(client_address, value)
            except ValueError:
                self._send_response(client_address, "ERROR", "Valor inválido")

        elif command == "STATUS":
            self._handle_status(client_address)

        elif command == "DISCONNECT":
            self._handle_disconnect(client_address)

        else:
            self._send_response(client_address, "ERROR",
                                f"Comando desconhecido: {command}")

    def _handle_connect(self, client_address: Tuple[str, int], client_id: str):
        """Registra um novo cliente no leilão"""
        with self.client_lock:
            self.connected_clients[client_address] = client_id

        print(
            f"✅ Cliente conectado: {client_id} ({client_address[0]}:{client_address[1]})")

        # Envia informações do leilão para o novo cliente
        auction_info = {
            "item": AUCTION_ITEM,
            "current_bid": self._get_current_bid_info(),
            "time_remaining": self._get_time_remaining(),
            "auction_active": self.auction_active
        }
        self._send_response(client_address, "CONNECTED", auction_info)

    def _handle_bid(self, client_address: Tuple[str, int], value: float):
        """Processa um lance de um cliente"""
        # Verifica se cliente está registrado
        with self.client_lock:
            if client_address not in self.connected_clients:
                self._send_response(
                    client_address, "ERROR", "Cliente não conectado. Use CONNECT primeiro.")
                return
            client_id = self.connected_clients[client_address]

        # Verifica se leilão está ativo
        if not self.auction_active:
            self._send_response(client_address, "ERROR", "Leilão encerrado!")
            return

        # Validação e registro atômico do lance usando lock
        with self.lock:
            minimum_bid = self.current_bid.value if self.current_bid else self.starting_price

            if value <= minimum_bid:
                self._send_response(
                    client_address,
                    "BID_REJECTED",
                    f"Lance deve ser maior que R$ {minimum_bid:.2f}"
                )
                return

            # Registra o novo lance vencedor de forma atômica
            self.current_bid = Bid(
                value=value,
                bidder_id=client_id,
                timestamp=time.time()
            )

            bid_info = {
                "value": value,
                "bidder_id": client_id,
                "time_remaining": self._get_time_remaining()
            }

        print(f"Novo lance: R$ {value:.2f} por {client_id}")

        # Confirma lance para o cliente que fez a oferta
        self._send_response(client_address, "BID_ACCEPTED", bid_info)

        # Notifica todos os outros clientes sobre o novo lance
        self._broadcast_new_bid(bid_info, exclude_address=client_address)

    def _handle_status(self, client_address: Tuple[str, int]):
        """Retorna o estado atual do leilão"""
        with self.lock:
            status = {
                "item": AUCTION_ITEM,
                "current_bid": self._get_current_bid_info(),
                "time_remaining": self._get_time_remaining(),
                "auction_active": self.auction_active,
                "connected_clients": len(self.connected_clients)
            }
        self._send_response(client_address, "STATUS", status)

    def _handle_disconnect(self, client_address: Tuple[str, int]):
        """Remove cliente do registro"""
        with self.client_lock:
            if client_address in self.connected_clients:
                client_id = self.connected_clients.pop(client_address)
                print(f"Cliente desconectado: {client_id}")
                self._send_response(
                    client_address, "DISCONNECTED", "Até logo!")

    def _get_current_bid_info(self) -> Optional[dict]:
        """Retorna informações do lance atual"""
        if self.current_bid:
            return {
                "value": self.current_bid.value,
                "bidder_id": self.current_bid.bidder_id
            }
        return None

    def _get_time_remaining(self) -> int:
        """Calcula tempo restante do leilão em segundos"""
        if not self.auction_start_time:
            return self.auction_duration
        elapsed = time.time() - self.auction_start_time
        remaining = max(0, int(self.auction_duration - elapsed))
        return remaining

    def _send_response(self, client_address: Tuple[str, int], msg_type: str, data):
        """Envia resposta para um cliente específico"""
        response = {
            "type": msg_type,
            "data": data,
            "timestamp": time.time()
        }
        message = json.dumps(response)
        try:
            self.socket.sendto(message.encode('utf-8'), client_address)
        except socket.error as e:
            print(f"Erro ao enviar para {client_address}: {e}")

    def _broadcast_new_bid(self, bid_info: dict, exclude_address: Tuple[str, int] = None):
        """Notifica todos os clientes conectados sobre um novo lance"""
        notification = {
            "type": "NEW_BID",
            "data": bid_info,
            "timestamp": time.time()
        }
        message = json.dumps(notification).encode('utf-8')

        with self.client_lock:
            for addr in self.connected_clients:
                if addr != exclude_address:
                    try:
                        self.socket.sendto(message, addr)
                    except socket.error as e:
                        print(f"Erro ao notificar {addr}: {e}")

    def _broadcast_all(self, msg_type: str, data):
        """Envia mensagem para todos os clientes conectados"""
        message = {
            "type": msg_type,
            "data": data,
            "timestamp": time.time()
        }
        encoded = json.dumps(message).encode('utf-8')

        with self.client_lock:
            for addr in self.connected_clients:
                try:
                    self.socket.sendto(encoded, addr)
                except socket.error as e:
                    print(f"Erro ao enviar para {addr}: {e}")

    def _auction_timer(self):
        """Thread que monitora o tempo do leilão"""
        while self.running and self.auction_active:
            time.sleep(1)
            remaining = self._get_time_remaining()

            # Avisos de tempo
            if remaining in [60, 30, 10, 5, 3, 2, 1]:
                self._broadcast_all(
                    "TIME_WARNING", {"seconds_remaining": remaining})
                print(f"Aviso: {remaining} segundos restantes!")

            if remaining <= 0:
                self._end_auction()
                break

    def _end_auction(self):
        """Finaliza o leilão e anuncia o vencedor"""
        with self.lock:
            self.auction_active = False

            if self.current_bid:
                result = {
                    "winner": self.current_bid.bidder_id,
                    "winning_bid": self.current_bid.value,
                    "item": AUCTION_ITEM["name"]
                }
                print(f"\nLEILÃO ENCERRADO!")
                print(f"Vencedor: {self.current_bid.bidder_id}")
                print(f"Lance vencedor: R$ {self.current_bid.value:.2f}")
            else:
                result = {
                    "winner": None,
                    "message": "Nenhum lance foi feito",
                    "item": AUCTION_ITEM["name"]
                }
                print(f"\nLEILÃO ENCERRADO - Nenhum lance recebido")

        self._broadcast_all("AUCTION_ENDED", result)

    def stop(self):
        """Para o servidor"""
        self.running = False
        self.socket.close()
        print("Servidor encerrado")


def main():
    """Função principal"""
    server = AuctionServer(HOST, PORT)

    try:
        server.start()
    except KeyboardInterrupt:
        print("\nInterrupção recebida, encerrando servidor...")
        server.stop()


if __name__ == "__main__":
    main()
