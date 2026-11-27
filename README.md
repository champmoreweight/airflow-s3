Запустить стенд и собрать образ:
```bash
docker compose up --build -d
```

Остановить стенд, сохранив данные:
```bash
docker compose down
```

Остановить стенд и удалить данные Airflow и MinIO:
```bash
docker compose down --volumes
```
ДОДЕЛАТЬ