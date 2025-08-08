import asyncio
import json
from datetime import datetime, timedelta
import aiohttp
import logging

logging.basicConfig(level=logging.INFO)


class PrivatBankAPIClient:
    url = "https://api.privatbank.ua/p24api/exchange_rates?json&date="

    async def fetch_rates(self, date):
        async with aiohttp.ClientSession() as client:
            try:
                async with client.get(f"{self.url}{date}", timeout=10) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    logging.warning(f"Отримано статус {resp.status} при запиті {date}")
                    return {}
            except aiohttp.ClientError as err:
                logging.error(f"Сетева помилка для {date}: {err}")
                return {}
            except asyncio.TimeoutError:
                logging.error(f"Таймаут при запиті {date}")
                return {}


class CurrencyService:
    def __init__(self, api_client):
        self.api_client = api_client

    async def get_currency_rates(self, days, currencies):
        if not (1 <= days <= 10):
            raise ValueError("Днів має бути від 1 до 10")

        today = datetime.now()
        result = []

        tasks = [
            self.api_client.fetch_rates(
                (today - timedelta(days=i)).strftime("%d.%m.%Y")
            )
            for i in range(days)
        ]
        responses = await asyncio.gather(*tasks)

        for data in responses:
            if not data:
                continue
            date = data.get("date")
            rates = data.get("exchangeRate", [])
            daily = {}
            for rate in rates:
                currency = rate.get("currency")
                if currency in currencies:
                    daily[currency] = {
                        "sale": rate.get("saleRate"),
                        "purchase": rate.get("purchaseRate"),
                    }
            if daily:
                result.append({date: daily})
        return result


async def main():
    try:
        days_str = input("Введіть кількість днів (1-10): ")
        days = int(days_str)
        if days < 1 or days > 10:
            raise ValueError("Кількість днів має бути від 1 до 10")
    except ValueError as e:
        print(f"Помилка: {e}")
        return

    currencies_str = input(
        "Введіть валюти через пробіл (наприклад EUR USD), або натисніть Enter для EUR USD: "
    )
    currencies = currencies_str.split() if currencies_str else ["EUR", "USD"]

    api_client = PrivatBankAPIClient()
    service = CurrencyService(api_client)

    try:
        data = await service.get_currency_rates(days, currencies)
        print(json.dumps(data, ensure_ascii=False, indent=2))
    except Exception as err:
        print(f"Сталася помилка: {err}")


if __name__ == "__main__":
    asyncio.run(main())
