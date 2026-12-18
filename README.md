# Random User Data Platform

Proyecto integrador de Data Engineering para construir y comprender una plataforma de datos de extremo a extremo a partir de perfiles ficticios de [Random User](https://randomuser.me/).

## Estado actual

Implementados el extractor Python, la configuracion Docker de Kafka/Kafka UI y el productor que conecta la API con Kafka. Los documentos se conservan sin aplanar. MongoDB y las etapas posteriores estan pendientes.

## Ejecutar el extractor

Desde la raiz del repositorio, con [uv](https://docs.astral.sh/uv/) instalado:

```powershell
uv sync --locked
uv run randomuser-extract
```

El comando solicita diez usuarios y muestra la cantidad recibida, los campos del primero y los metadatos `info`. Guarda la respuesta en `data/raw/randomusers_<fecha-UTC>.json`, con microsegundos en el nombre para distinguir las extracciones. Esta carpeta está excluida de Git.

Para solicitar otra cantidad:

```powershell
uv run randomuser-extract --quantity 3
```

Configuracion opcional:

```powershell
Copy-Item .env.example .env
uv run --env-file .env randomuser-extract
```

`.env` permite cambiar la URL, la cantidad y el tiempo de espera. `--quantity` tiene prioridad sobre la cantidad de entorno. Tambien se puede indicar `--output data/raw/ejemplo.json`; usar la misma ruta explicita reemplaza el archivo anterior.

La funcion `extract_users()` de `src/randomuser_data_platform/api.py` devuelve un diccionario con `results`, `info` y cualquier otro campo del origen. La funcion `main()` se ocupa del comando y de guardar el archivo. La respuesta se conserva como JSON, no como una copia exacta de los bytes HTTP.

## Kafka y Kafka UI con Docker

Requisito: Docker Desktop iniciado y configurado para contenedores Linux. Ejecutar los comandos desde la raiz de este repositorio; funcionan en CMD y PowerShell.

El archivo `docker-compose.ingestion.yml` define un broker Kafka en modo KRaft (broker y controlador en el mismo nodo, sin ZooKeeper) y Kafbat Kafka UI. Las imagenes tienen versiones fijas. Solo se publican puertos en `127.0.0.1`; el laboratorio utiliza conexiones PLAINTEXT locales, sin autenticacion.

Crear la configuracion local **solo si todavia no existe `.env`**:

```cmd
copy .env.example .env
```

En PowerShell se puede usar `Copy-Item .env.example .env`. Si ya existe `.env`, agregar las variables nuevas tomando `.env.example` como referencia, sin reemplazar los valores propios. El Compose tiene valores predeterminados y lee `.env` automaticamente; las variables del extractor necesitan `uv run --env-file .env`.

### Variables de entorno

| Variable | Valor de ejemplo | Para que sirve |
| --- | --- | --- |
| `RANDOMUSER_API_URL` | `https://randomuser.me/api/1.4/` | Endpoint que consulta el extractor Python. |
| `RANDOMUSER_QUANTITY` | `10` | Usuarios por consulta; `--quantity` tiene prioridad. |
| `RANDOMUSER_TIMEOUT_SECONDS` | `30` | Tiempo de espera HTTP del extractor, en segundos. |
| `COMPOSE_PROJECT_NAME` | `randomuser-data-platform` | Prefijo de los recursos Docker. Mantenerlo para reutilizar el volumen. |
| `KAFKA_IMAGE` | `apache/kafka:4.1.2` | Imagen y version de Kafka. |
| `KAFKA_UI_IMAGE` | `ghcr.io/kafbat/kafka-ui:v1.5.1` | Imagen y version de la interfaz web. |
| `KAFKA_HOST_PORT` | `19092` | Puerto Kafka accesible desde Windows; actualiza tambien la direccion anunciada. |
| `KAFKA_UI_PORT` | `8090` | Puerto de acceso a Kafka UI desde el navegador. |
| `KAFKA_CLUSTER_ID` | `MkU3OEVBNTcwNTJENDM2Qk` | Identidad KRaft estable. No es un secreto; no cambiarla con datos existentes. |
| `KAFKA_RETENTION_HOURS` | `168` | Retencion temporal predeterminada de los mensajes, en horas; eliminacion por segmentos, no instantanea. |

### Levantar y comprobar

```cmd
docker compose -f docker-compose.ingestion.yml config --quiet
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.ingestion.yml ps
```

La primera ejecucion descarga las imagenes. Kafka pasa de `starting` a `healthy`; Kafka UI arranca despues. La interfaz Java puede tardar un poco mas en responder aunque el contenedor ya figure `Up`.

Abrir [Kafka UI](http://localhost:8090) y comprobar que el cluster `randomuser-local` aparece conectado. Si se cambia `KAFKA_UI_PORT`, usar ese puerto. Inicialmente no habra usuarios publicados: el comando extractor guarda archivos y el productor documentado a continuacion envia mensajes a Kafka.

Para verificar la API Kafka y listar topics:

```cmd
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Una lista vacia es valida en un cluster nuevo. No hay creacion automatica de topics; crear `randomusers` explicitamente con una particion y una replica antes de usar el productor.

## Publicar usuarios en Kafka

`src/randomuser_data_platform/producer.py` llama al extractor existente y publica un mensaje por usuario. Se ejecuta manualmente en Windows, sin Airflow ni programacion periodica. Su comando no guarda otra copia local del JSON.

Crear el topic una sola vez, si todavia no existe:

```cmd
docker compose -f docker-compose.ingestion.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic randomusers --partitions 1 --replication-factor 1
```

Instalar las dependencias y publicar tres usuarios nuevos:

```cmd
uv sync --locked
uv run --env-file .env python -m randomuser_data_platform.producer --quantity 3
```

Variables adicionales (agregar a `.env` segun `.env.example`, preservando los valores existentes):

| Variable | Predeterminado | Uso |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | Direccion de Kafka para Python en Windows. Si se omite, deriva de `KAFKA_HOST_PORT`. Actualizarla si cambia el puerto externo. |
| `KAFKA_TOPIC` | `randomusers` | Topic previamente creado. |
| `KAFKA_DELIVERY_TIMEOUT_SECONDS` | `30` | Plazo de entrega y espera de confirmaciones, entre 1 y 300 segundos. |

Cada mensaje contiene el UUID `login.uuid` como **key** y el usuario completo como JSON UTF-8 en **value**. Los **headers** conservan `batch_id`, `event_id` (lote e indice), `extracted_at` (UTC al preparar la publicacion) y `source_info` (metadatos `info` de la API). El callback informa topic, particion y offset de cada entrega confirmada.

El productor exige todas las confirmaciones y revisa tambien los errores del callback, porque una cola vacia no implica que todos los envios fueron exitosos. Un fallo devuelve codigo de salida 1 y puede haber entregas parciales. `acks=all` y `enable.idempotence=true` protegen los reintentos internos del productor; una nueva ejecucion vuelve a consultar la API y genera un lote diferente. Todavia no se ofrece reanudacion de un lote tras reiniciar el proceso.

El cliente utiliza IPv4 (`broker.address.family=v4`) para coincidir con los puertos publicados en `127.0.0.1` por el Compose.

En Kafka UI abrir **Topics → randomusers → Messages**, leer desde el principio y comprobar los mensajes publicados. El resumen del comando devuelve el identificador del lote y las posiciones confirmadas; no imprime perfiles ni credenciales ficticias.

Para ejecutar las verificaciones locales sin conectarse a Kafka ni a la API:

```cmd
uv run python -m unittest discover -s tests -v
```

### Direcciones de conexion

| Cliente | Direccion | Motivo |
| --- | --- | --- |
| Python en Windows | `localhost:19092` | Usa el puerto publicado del listener EXTERNAL. |
| Kafka UI y futuros contenedores de la misma red | `kafka:9092` | Usan el nombre DNS del servicio y el listener INTERNAL. |
| Controlador KRaft | `kafka:9093` | Comunicacion interna de control; no se publica en Windows. |

`KAFKA_LISTENERS` define donde escucha Kafka dentro del contenedor. `KAFKA_ADVERTISED_LISTENERS` define las direcciones que informa a los clientes cuando se conectan. Por eso el puerto externo debe coincidir con el valor anunciado.

### Logs y detencion

```cmd
docker compose -f docker-compose.ingestion.yml logs --tail 100 kafka kafka-ui
docker compose -f docker-compose.ingestion.yml logs -f kafka
docker compose -f docker-compose.ingestion.yml stop
docker compose -f docker-compose.ingestion.yml down
```

`Ctrl+C` sale del seguimiento de logs. `stop` detiene los contenedores; `down` los elimina junto con la red del proyecto, conservando el volumen de datos. El volumen `kafka-data` se monta en `/var/lib/kafka/data` dentro del broker y guarda mensajes y metadatos KRaft. Puede inspeccionarse con `docker volume inspect randomuser-data-platform_kafka-data`. `down -v` elimina tambien esos datos.

Un unico broker con replicacion 1 permite aprender persistencia y consumo, pero no tiene redundancia ante la perdida de ese almacenamiento. Los heaps Java estan limitados a 512 MiB para Kafka y 256 MiB para la UI; el consumo total de los contenedores sera mayor.

Referencias de configuracion: [ejemplo oficial de Kafka](https://github.com/apache/kafka/blob/4.1.2/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml) y [documentacion de Kafbat UI](https://ui.docs.kafbat.io/configuration/configuration-file).

## Arquitectura prevista

API Random User → productor Python → Kafka → consumidor Python → MongoDB → Airflow → RustFS (raw → staging → master) → PostgreSQL → Power BI.

- **Kafka:** transporte de eventos y desacoplamiento entre productor y consumidor.
- **MongoDB:** conservación de documentos y metadatos de auditoría.
- **Airflow:** orquestación de las transformaciones por lotes.
- **RustFS:** almacenamiento de objetos compatible con S3 y capas del data lake.
- **PostgreSQL:** datos curados para consultas y análisis.
- **Power BI:** visualización de perfiles sintéticos y métricas de ingesta.
- **Docker Compose:** entorno local reproducible.

## Desarrollo por etapas

1. Comprender y consultar la API, conservando la respuesta original.
2. Publicar eventos en Kafka y observar su consumo.
3. Guardar documentos en MongoDB y evitar duplicados ante reentregas.
4. Incorporar auditoría de estructura y métricas de ingesta.
5. Procesar lotes hacia las capas del data lake con Airflow.
6. Cargar PostgreSQL y construir el tablero.
7. Documentar la ejecución, las decisiones y las verificaciones de recuperación e idempotencia.

## Configuración y seguridad

Las credenciales se configurarán fuera del código. Los archivos `.env`, los datos generados y los logs locales no se versionan. Cada componente incorporará su configuración de ejemplo y sus instrucciones al implementarse.

## Referencias

- [Consigna del trabajo final](https://docs.google.com/document/d/1dGZL7uKGSicEPPmuzxz9JHbxaUakzXAKLavzR9gaZ2M/edit).
- [Documentación de Random User](https://randomuser.me/documentation).
- [Código del curso del profesor Gabriel Álvarez](https://github.com/gaboalvarez/ingenieria-datos-avanzada/tree/feature/mongo), consultado como referencia educativa. Este repositorio se desarrollará por etapas con implementación y documentación propias.
