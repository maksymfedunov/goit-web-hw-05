import asyncio
import json
import logging
from main import PrivatBankAPIClient, CurrencyService

import aiohttp
import websockets
import names
from websockets import WebSocketServerProtocol
from websockets.exceptions import ConnectionClosedOK

logging.basicConfig(level=logging.INFO)


async def request(url: str) -> dict | str:
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url, timeout=10) as response:
                if response.status == 200:
                    result = await response.json()
                    return result
                else:
                    return "Не вийшло в мене взнати курс. Приват не відповідає :)"
        except aiohttp.ClientError as err:
            return f"Сетева помилка: {err}"
        except asyncio.TimeoutError:
            return "Таймаут при запиті до ПриватБанку"


class Server:
    clients = set()

    def __init__(self):
        self.api_client = PrivatBankAPIClient()
        self.currency_service = CurrencyService(self.api_client)

    async def register(self, ws: WebSocketServerProtocol):
        ws.name = names.get_full_name()
        self.clients.add(ws)
        logging.info(f"{ws.remote_address} connects")

    async def unregister(self, ws: WebSocketServerProtocol):
        self.clients.remove(ws)
        logging.info(f"{ws.remote_address} disconnects")

    async def send_to_clients(self, message: str):
        if self.clients:
            [await client.send(message) for client in self.clients]

    async def ws_handler(self, ws: WebSocketServerProtocol):
        await self.register(ws)
        try:
            await self.distribute(ws)
        except ConnectionClosedOK:
            pass
        finally:
            await self.unregister(ws)

    async def distribute(self, ws: WebSocketServerProtocol):
        async for message in ws:
            if message == "exchange":
                data = await self.currency_service.get_currency_rates(1, ["EUR", "USD"])
                await self.send_to_clients(
                    json.dumps(data, ensure_ascii=False, indent=2)
                )

            elif message.startswith("exchange "):
                try:
                    parts = message.split()
                    days = int(parts[1])
                    if not (1 <= days <= 10):
                        raise ValueError("Кількість днів має бути від 1 до 10")
                    data = await self.currency_service.get_currency_rates(
                        days, ["EUR", "USD"]
                    )
                    await self.send_to_clients(
                        json.dumps(data, ensure_ascii=False, indent=2)
                    )
                except (ValueError, IndexError) as err:
                    await self.send_to_clients(f"Помилка: {err}")

            elif message == "Hello server":
                await self.send_to_clients("Привіт мої карапузи!")
            else:
                await self.send_to_clients(f"{ws.name}: {message}")


async def main():
    server = Server()
    async with websockets.serve(server.ws_handler, "localhost", 8080):
        logging.info("WebSocket server запущено на ws://localhost:8080")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
