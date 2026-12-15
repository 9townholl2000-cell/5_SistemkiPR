import asyncio
import json
import os
from datetime import datetime

import aiohttp

# API 1: марка автомобиля и список её моделей за год
MAKE_API_URL = "https://vpic.nhtsa.dot.gov/api/vehicles/GetModelsForMakeYear/make/{make}/modelyear/{year}"
# API 2: технические характеристики модели
SPECS_API_URL = "https://public.opendatasoft.com/api/explore/v2.1/catalog/datasets/all-vehicles-model/records"

CARS = [
    ("Toyota", "Camry", 2020),
    ("Toyota", "Corolla", 2020),
    ("Ford", "Mustang", 2020),
]

MAX_REQUESTS = 3  # одновременных запросов
TIMEOUT = 5       # секунд на один запрос
ATTEMPTS = 3      # попыток на один запрос
INTERVAL = 600    # секунд между сборами данных (10 минут)
FILE_NAME = "data.json"


async def get_json(session, url, params):
    async with session.get(url, params=params) as response:
        response.raise_for_status()
        return await response.json()


async def fetch_data(session, semaphore, url, params):
    for attempt in range(1, ATTEMPTS + 1):
        try:
            async with semaphore:
                return await asyncio.wait_for(get_json(session, url, params), TIMEOUT)
        except asyncio.TimeoutError:
            error = f"нет ответа за {TIMEOUT} с"
        except aiohttp.ClientResponseError as e:
            error = f"ответ сервера {e.status}: {e.message}"
            if e.status < 500 and e.status != 429:
                print(f"Ошибка запроса {url}: {error}")
                return None
        except aiohttp.ClientError as e:
            error = f"нет подключения ({e})"
        except ValueError:
            print(f"Ошибка запроса {url}: получен неправильный JSON")
            return None

        print(f"Попытка {attempt} из {ATTEMPTS}, {url}: {error}")
        if attempt < ATTEMPTS:
            await asyncio.sleep(attempt)
    return None


async def get_make(session, semaphore, make, model, year):
    url = MAKE_API_URL.format(make=make, year=year)
    data = await fetch_data(session, semaphore, url, {"format": "json"})
    if data is None:
        return None
    try:
        for item in data["Results"]:
            if item["Model_Name"].lower() == model.lower():
                return {
                    "make": item["Make_Name"],
                    "make_id": item["Make_ID"],
                    "model": item["Model_Name"],
                    "model_id": item["Model_ID"],
                }
    except (KeyError, TypeError, AttributeError):
        print(f"Неправильные данные о марке {make}")
        return None
    print(f"Модель {make} {model} {year} не найдена в первом API")
    return None


async def get_specs(session, semaphore, make, model, year):
    params = {
        "select": "cylinders,displ,drive,trany,fueltype,vclass,comb08",
        "where": f'make="{make}" and model="{model}" and year=date\'{year}\'',
        "limit": 1,
    }
    data = await fetch_data(session, semaphore, SPECS_API_URL, params)
    if data is None:
        return None
    try:
        if not data["results"]:
            print(f"Характеристики {make} {model} {year} не найдены во втором API")
            return None
        item = data["results"][0]
        return {
            "class": item["vclass"],
            "engine_l": item["displ"],
            "cylinders": item["cylinders"],
            "drive": item["drive"],
            "transmission": item["trany"],
            "fuel": item["fueltype"],
            "mpg": item["comb08"],
        }
    except (KeyError, TypeError):
        print(f"Неправильные данные о характеристиках {make} {model}")
        return None


async def get_car(session, semaphore, make, model, year):
    make_info, specs = await asyncio.gather(
        get_make(session, semaphore, make, model, year),
        get_specs(session, semaphore, make, model, year),
    )
    return {"car": f"{make} {model} {year}", "make_info": make_info, "specs": specs}


async def collect_data():
    semaphore = asyncio.Semaphore(MAX_REQUESTS)
    async with aiohttp.ClientSession() as session:
        cars = await asyncio.gather(*(get_car(session, semaphore, *car) for car in CARS))
    return {"timestamp": datetime.now().isoformat(timespec="seconds"), "cars": cars}


def print_data(data):
    print(f"\nДанные на {data['timestamp']}")
    for car in data["cars"]:
        print(f"\n{car['car']}")
        for part in (car["make_info"], car["specs"]):
            if part is None:
                print("  нет данных")
                continue
            for name, value in part.items():
                print(f"  {name}: {value}")


def save_data(data, filename=FILE_NAME):
    history = []
    if os.path.exists(filename):
        try:
            with open(filename, encoding="utf-8") as file:
                history = json.load(file)
        except ValueError:
            os.replace(filename, filename + ".bak")
            print(f"Файл {filename} повреждён, он сохранён как {filename}.bak")
    history.append(data)
    with open(filename, "w", encoding="utf-8") as file:
        json.dump(history, file, ensure_ascii=False, indent=4)


async def main():
    while True:
        data = await collect_data()
        print_data(data)
        save_data(data)
        print(f"\nДанные сохранены в {FILE_NAME}, следующий сбор через {INTERVAL} с")
        await asyncio.sleep(INTERVAL)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Программа остановлена")
