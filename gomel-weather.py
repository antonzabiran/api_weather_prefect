import httpx
from prefect import task, flow
from prefect.variables import Variable
from prefect.blocks.system import Secret
from datetime import datetime

WMO_CODES = {
    0: "Ясно",
    1: "Преимущественно ясно",
    2: "Переменная облачность",
    3: "Пасмурно",
    45: "Туман",
    48: "Иней",
    51: "Лёгкая морось",
    53: "Морось",
    55: "Сильная морось",
    61: "Небольшой дождь",
    63: "Дождь",
    65: "Сильный дождь",
    71: "Небольшой снег",
    73: "Снег",
    75: "Сильный снег",
    77: "Снежная крупа",
    80: "Ливень",
    81: "Сильный ливень",
    82: "Очень сильный ливень",
    85: "Снегопад",
    86: "Сильный снегопад",
    95: "Гроза",
    96: "Гроза с градом",
    99: "Гроза с крупным градом",
}


def get_clothing_advice(temp_feel: float, wind: float, rain_prob: int, wmo: int) -> str:
    lines = []

    if temp_feel >= 22:
        lines.append("Футболка, лёгкие брюки/шорты")
    elif temp_feel >= 15:
        lines.append("Лёгкая куртка или толстовка")
    elif temp_feel >= 8:
        lines.append("Куртка, джинсы")
    elif temp_feel >= 0:
        lines.append("Тёплая куртка, шапка, перчатки")
    else:
        lines.append("Зимняя куртка, шапка, перчатки, термобельё")

    if rain_prob >= 50 or wmo in range(51, 86):
        lines.append("Зонт или дождевик обязательно")
    elif rain_prob >= 30:
        lines.append("Зонт не помешает")

    if wind >= 10:
        lines.append(f"Ветер {wind:.0f} км/ч — застегнись плотнее")

    return " | ".join(lines)


def get_dog_walk_advice(
    morning_temps: list, morning_rain: list, morning_wind: list, morning_wmo: list
) -> str:
    avg_temp = sum(morning_temps) / len(morning_temps)
    max_rain = max(morning_rain)
    avg_wind = sum(morning_wind) / len(morning_wind)
    wmo = morning_wmo[0]

    condition = WMO_CODES.get(wmo, "Неизвестно")
    lines = [
        f"🐕 Прогулка с собакой (6-9 утра): {condition}, {avg_temp:.1f}°C, ветер {avg_wind:.0f} км/ч"
    ]

    if max_rain >= 70:
        lines.append(
            "   ⚠️  Высокая вероятность дождя — возьми зонт и дождевик для собаки"
        )
    elif max_rain >= 40:
        lines.append("   🌂 Возможен дождь — лучше взять зонт")
    else:
        lines.append("   ✅ Погода для прогулки нормальная")

    if avg_temp < 0:
        lines.append("   🧤 Мороз — лапы собаки могут мёрзнуть, сократи время")
    elif avg_temp < -10:
        lines.append("   ❄️  Сильный мороз — короткая прогулка, защити лапы")

    return "\n".join(lines)


def format_daily_forecast(daily: dict) -> str:
    lines = ["\n📅 Прогноз на неделю:"]
    for i, date in enumerate(daily["time"]):
        tmax = daily["temperature_2m_max"][i]
        tmin = daily["temperature_2m_min"][i]
        rain = daily["precipitation_sum"][i]
        wind = daily["windspeed_10m_max"][i]
        wmo = daily["weathercode"][i]
        uv = daily["uv_index_max"][i]
        rain_prob = daily["precipitation_probability_max"][i]
        condition = WMO_CODES.get(wmo, "?")

        day = datetime.strptime(date, "%Y-%m-%d").strftime("%a %d.%m")
        rain_str = f", дождь {rain:.1f}мм ({rain_prob}%)" if rain > 0 else ""
        uv_str = f", УФ {uv:.0f}" if uv >= 3 else ""
        lines.append(
            f"  {day}: {condition}, {tmin:.0f}…{tmax:.0f}°C, ветер {wind:.0f} км/ч{rain_str}{uv_str}"
        )

    return "\n".join(lines)


@task(name="Загрузка погоды из API", retries=3, retry_delay_seconds=10)
def fetch_weather_data(lat, lon, api_url):
    print(f"Запрос к API: широта={lat}, долгота={lon}")
    params = {
        "latitude": lat,
        "longitude": lon,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,windspeed_10m_max,weathercode,uv_index_max,precipitation_probability_max",
        "hourly": "temperature_2m,apparent_temperature,precipitation_probability,windspeed_10m,weathercode",
        "timezone": "Europe/Minsk",
        "forecast_days": 7,
    }
    response = httpx.get(api_url, params=params)
    response.raise_for_status()
    return response.json()


@flow(name="Weather Gomel — полная сводка")
def weather_pipeline():
    lat = Variable.get("gomel_lat")
    lon = Variable.get("gomel_lon")
    api_block = Secret.load("api-url-weather")
    base_url = api_block.get()

    data = fetch_weather_data(lat, lon, base_url)

    daily = data["daily"]
    hourly = data["hourly"]

    # Сегодня
    today_idx = 0
    tmax = daily["temperature_2m_max"][today_idx]
    tmin = daily["temperature_2m_min"][today_idx]
    wmo = daily["weathercode"][today_idx]
    wind = daily["windspeed_10m_max"][today_idx]
    rain_prob = daily["precipitation_probability_max"][today_idx]
    rain_sum = daily["precipitation_sum"][today_idx]
    uv = daily["uv_index_max"][today_idx]

    # Утренние часы сегодня (6-9 утра = индексы 6,7,8,9)
    today_date = daily["time"][today_idx]
    morning_indices = [
        i
        for i, t in enumerate(hourly["time"])
        if t.startswith(today_date) and any(f"T0{h}:" in t for h in [6, 7, 8, 9])
    ]

    morning_temps = (
        [hourly["apparent_temperature"][i] for i in morning_indices]
        if morning_indices
        else [tmin]
    )
    morning_rain = (
        [hourly["precipitation_probability"][i] for i in morning_indices]
        if morning_indices
        else [rain_prob]
    )
    morning_wind = (
        [hourly["windspeed_10m"][i] for i in morning_indices]
        if morning_indices
        else [wind]
    )
    morning_wmo = (
        [hourly["weathercode"][i] for i in morning_indices]
        if morning_indices
        else [wmo]
    )

    # Средняя ощущаемая температура дня
    day_indices = [i for i, t in enumerate(hourly["time"]) if t.startswith(today_date)]
    feel_temps = (
        [hourly["apparent_temperature"][i] for i in day_indices]
        if day_indices
        else [(tmax + tmin) / 2]
    )
    avg_feel = sum(feel_temps) / len(feel_temps)

    condition = WMO_CODES.get(wmo, "Неизвестно")
    clothing = get_clothing_advice(avg_feel, wind, rain_prob, wmo)
    dog_advice = get_dog_walk_advice(
        morning_temps, morning_rain, morning_wind, morning_wmo
    )
    weekly = format_daily_forecast(daily)

    print("\n" + "=" * 50)
    print(f"🌤  Погода в Гомеле на сегодня ({today_date})")
    print("=" * 50)
    print(f"Условия:       {condition}")
    print(f"Температура:   {tmin:.0f}…{tmax:.0f}°C  (ощущается ~{avg_feel:.0f}°C)")
    print(f"Ветер:         {wind:.0f} км/ч")
    print(f"Осадки:        {rain_sum:.1f} мм  (вероятность {rain_prob}%)")
    print(f"УФ-индекс:     {uv:.0f}")
    print(f"\n👕 Что надеть: {clothing}")
    print(f"\n{dog_advice}")
    print(weekly)
    print("=" * 50)


if __name__ == "__main__":
    weather_pipeline.serve(
        name="gomel-weather-deployment",
        cron="0 7 * * *",
        tags=["weather", "gomel", "street"],
        description="советы по погоде на неделю и прогулкам с собакой",
    )
