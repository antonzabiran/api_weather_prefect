from prefect.blocks.system import Secret

api_block = Secret(value="https://api.open-meteo.com/v1/forecast")

api_block.save(name="api-url-weather", overwrite=True)

print(f"Блок в UI prefect {api_block} - создан! ")
