# Пример реального вывода (доказательство запуска)

Ниже — фактический вывод `iot_consumer.py` при работающем `iot_flink_job.py`
(локальный запуск в WSL2, PyFlink 2.0, 19 июня 2026).

Видно 6 полных минутных окон (20:40–20:45), по 5 типов устройств в каждом,
со средней температурой и медианой влажности — именно то, что требует задание.

```
Слушаем топик: iot-aggregates
{'window_time': '20:40', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 26.6, 'median_humidity': 60.08}
{'window_time': '20:40', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 20.99, 'median_humidity': 35.14}
{'window_time': '20:40', 'device_type': 'Датчик склада', 'avg_temperature': 34.27, 'median_humidity': 47.42}
{'window_time': '20:40', 'device_type': 'Датчик серверной', 'avg_temperature': 27.89, 'median_humidity': 55.48}
{'window_time': '20:40', 'device_type': 'Датчик теплицы', 'avg_temperature': 21.13, 'median_humidity': 66.75}
{'window_time': '20:41', 'device_type': 'Датчик теплицы', 'avg_temperature': 24.43, 'median_humidity': 50.27}
{'window_time': '20:41', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 24.53, 'median_humidity': 45.73}
{'window_time': '20:41', 'device_type': 'Датчик серверной', 'avg_temperature': 25.22, 'median_humidity': 56.33}
{'window_time': '20:41', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 25.21, 'median_humidity': 60.01}
{'window_time': '20:41', 'device_type': 'Датчик склада', 'avg_temperature': 30.51, 'median_humidity': 67.28}
{'window_time': '20:42', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 23.78, 'median_humidity': 58.57}
{'window_time': '20:42', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 23.09, 'median_humidity': 55.72}
{'window_time': '20:42', 'device_type': 'Датчик теплицы', 'avg_temperature': 25.18, 'median_humidity': 42.36}
{'window_time': '20:42', 'device_type': 'Датчик склада', 'avg_temperature': 24.68, 'median_humidity': 54.31}
{'window_time': '20:42', 'device_type': 'Датчик серверной', 'avg_temperature': 26.49, 'median_humidity': 48.52}
{'window_time': '20:43', 'device_type': 'Датчик теплицы', 'avg_temperature': 23.61, 'median_humidity': 64.71}
{'window_time': '20:43', 'device_type': 'Датчик склада', 'avg_temperature': 26.06, 'median_humidity': 51.39}
{'window_time': '20:43', 'device_type': 'Датчик серверной', 'avg_temperature': 25.3, 'median_humidity': 43.12}
{'window_time': '20:43', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 23.54, 'median_humidity': 54.87}
{'window_time': '20:43', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 24.81, 'median_humidity': 54.86}
{'window_time': '20:44', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 22.34, 'median_humidity': 59.61}
{'window_time': '20:44', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 24.11, 'median_humidity': 45.0}
{'window_time': '20:44', 'device_type': 'Датчик склада', 'avg_temperature': 26.06, 'median_humidity': 57.35}
{'window_time': '20:44', 'device_type': 'Датчик серверной', 'avg_temperature': 24.36, 'median_humidity': 52.94}
{'window_time': '20:44', 'device_type': 'Датчик теплицы', 'avg_temperature': 25.53, 'median_humidity': 64.27}
{'window_time': '20:45', 'device_type': 'Датчик склада', 'avg_temperature': 23.54, 'median_humidity': 54.05}
{'window_time': '20:45', 'device_type': 'Датчик температуры цеха', 'avg_temperature': 22.86, 'median_humidity': 46.08}
{'window_time': '20:45', 'device_type': 'Уличный метеодатчик', 'avg_temperature': 23.75, 'median_humidity': 60.09}
{'window_time': '20:45', 'device_type': 'Датчик серверной', 'avg_temperature': 23.77, 'median_humidity': 42.22}
{'window_time': '20:45', 'device_type': 'Датчик теплицы', 'avg_temperature': 24.5, 'median_humidity': 55.65}
```
