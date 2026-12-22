# Random User Data Platform

Proyecto integrador de Data Engineering para construir y comprender una plataforma de datos de extremo a extremo a partir de perfiles ficticios de [Random User](https://randomuser.me/).

## Estado actual

La implementación disponible recorre el circuito **API → Kafka → MongoDB → RustFS raw → RustFS staging → PostgreSQL → Power BI Desktop**.

| Componente | Alcance actual |
| --- | --- |
| Extracción | HTTP con timeout, validación y comando de exportación JSON local |
| Productor | Un evento por usuario; ejecución única o periódica con confirmaciones Kafka |
| Consumidor | Persistencia del documento completo en MongoDB antes de confirmar el offset |
| Auditoría | Campos, tipos, variantes de estructura y ventanas fijas UTC |
| Data lake | Raw en JSON Lines y staging tipado en Parquet con compresión Snappy |
| Airflow | LocalExecutor; DAGs manuales de conexiones y carga hasta PostgreSQL |
| PostgreSQL | Tabla por evento, carga transaccional y cuatro vistas de análisis/calidad |
| Power BI | `RandomUser_Analytics.pbix` local con la tabla y las cuatro vistas incorporadas |

Power BI tiene una página sin visuales guardados: no se exige construir un tablero para esta etapa. El PBIX está excluido de Git. La sección de Power BI explica cómo reproducir la conexión y la opción de versionar como PBIP.

El productor y el consumidor son servicios continuos independientes. El DAG no los inicia ni detiene, no espera la completitud de un lote Kafka y no actualiza Power BI automáticamente. El estado anterior describe el código y el archivo local; no acredita que todos los contenedores estén activos en este momento.

Los perfiles son ficticios. Una consulta nueva a Random User genera otra muestra; no representa una extracción incremental de modificaciones de personas anteriores.

## Guía de lectura

- [Primera ejecución completa](#primera-ejecución-completa).
- [Extracción local](#ejecutar-el-extractor), [publicación Kafka](#publicar-usuarios-en-kafka) y [servicios de ingesta](#productor-y-consumidor-como-servicios-docker).
- [Arquitectura implementada](#arquitectura-implementada).
- [Carga PostgreSQL](#carga-de-staging-a-postgresql) y [vistas SQL](#vistas-sql-de-analisis-y-calidad).
- [Conexión Power BI](#power-bi-desktop).
- [Agregar datos](#agregar-datos-y-actualizar-el-modelo).
- [Controles y recuperación](#controles-idempotencia-y-recuperación).
- [Verificación y commit](#verificación-y-preparación-del-commit).

## Primera ejecución completa

Requisitos: Docker Desktop iniciado con contenedores Linux, Docker Compose v2, PowerShell, Python 3.12 o posterior compatible y [uv](https://docs.astral.sh/uv/). Power BI Desktop es necesario solo para el consumo final. Instalar imágenes y paquetes requiere conectividad con sus registros; la ingesta requiere acceso a Random User. Los servicios deben contar con recursos suficientes y los puertos indicados más abajo deben estar disponibles.

Ejecutar desde la raíz de este repositorio:

```powershell
uv sync --locked
if (-not (Test-Path -LiteralPath .env)) {
    Copy-Item -LiteralPath .env.example -Destination .env
}
```

Completar los secretos vacíos de `.env` antes del arranque. `AIRFLOW_FERNET_KEY` debe tener formato Fernet válido: 32 bytes aleatorios codificados en base64 URL-safe. Usar contraseñas URL-safe para valores interpolados en URI. Conservar las claves y credenciales al reutilizar volúmenes; editar `.env` no cambia automáticamente usuarios ya inicializados.

Definir una abreviatura de los tres Compose en esta terminal:

```powershell
$composeArgs = @('compose', '-f', 'docker-compose.ingestion.yml', '-f', 'docker-compose.storage.yml', '-f', 'docker-compose.orchestration.yml')
docker @composeArgs config --quiet
```

`$composeArgs` es una variable de la sesión, no un comando instalado. Volver a definirla al abrir otra terminal. Los apartados detallados también muestran comandos completos.

1. Preparar almacenamiento y Airflow:

   ```powershell
   .\scripts\Start-Orchestration.ps1
   ```

   Construye la imagen Airflow, levanta MongoDB, RustFS, PostgreSQL de datos, pgAdmin y Airflow con sus dependencias; prueba conexiones. No inicia Kafka ni la ingesta continua. `airflow-init` y `rustfs-init` deben terminar con código 0: son inicializaciones.

2. Iniciar Kafka y crear el topic explícitamente:

   ```powershell
   docker @composeArgs up -d --wait kafka kafka-ui mongo-express
   docker @composeArgs exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic randomusers --partitions 1 --replication-factor 1
   ```

   Si se personalizó `KAFKA_TOPIC`, usar ese nombre al crearlo. La creación automática de topics está deshabilitada.

3. Construir e iniciar productor y consumidor:

   ```powershell
   docker @composeArgs build api-producer
   docker @composeArgs up -d --no-build api-producer mongo-consumer
   docker @composeArgs ps -a
   docker @composeArgs logs --tail 50 api-producer mongo-consumer
   ```

4. En Airflow, ejecutar `check_platform_connections` y `check_postgres_connection`. Después ejecutar manualmente `mongo_to_raw` y comprobar sus tres tareas: `export_mongo_to_raw`, `raw_to_stg` y `stg_to_postgres`.
5. Consultar PostgreSQL desde pgAdmin y conectar Power BI Desktop según las secciones correspondientes.

### Accesos predeterminados

| Servicio | Desde Windows | Desde la red Docker |
| --- | --- | --- |
| Kafka | `localhost:19092` | `kafka:9092` |
| Kafka UI | <http://localhost:8090> | `kafka-ui:8080` |
| MongoDB | `localhost:27018` | `mongodb:27017` |
| Mongo Express | <http://localhost:8082> | `mongo-express:8081` |
| RustFS API | <http://localhost:9010> | `http://rustfs:9000` |
| RustFS consola | <http://localhost:9011> | `http://rustfs:9001` |
| PostgreSQL analítico | `localhost:5433` | `postgres-data:5432` |
| pgAdmin | <http://localhost:5051> | `pgadmin:80` |
| Airflow | <http://localhost:8085> | `airflow-apiserver:8080` |
| PostgreSQL Airflow | Sin puerto publicado | `postgres-airflow:5432` |

Si `.env` personaliza un puerto, actualizar también el cliente. Los puertos publicados se limitan a `127.0.0.1`. Dentro de un contenedor, `localhost` identifica ese contenedor, no Windows ni otro servicio.

### Organización del código

| Ruta | Responsabilidad |
| --- | --- |
| `src/randomuser_data_platform/api.py` | Extracción HTTP y exportación JSON local |
| `producer.py`, `consumer.py` dentro del paquete | Ingesta API/Kafka/MongoDB |
| `schema_audit.py`, `platform_connections.py` | Auditoría y controles de conectividad |
| `mongo_to_raw.py`, `raw_to_stg.py`, `stg_to_postgres.py` | Procesamiento analítico |
| `src/randomuser_data_platform/sql/` | Tabla y vistas SQL versionadas |
| `airflow/dags/` | DAGs manuales de pruebas y carga |
| `docker-compose.*.yml` | Ingesta, almacenamiento y orquestación |
| `Dockerfile`, `Dockerfile.airflow` | Imágenes de aplicación y Airflow |
| `scripts/Start-Orchestration.ps1` | Arranque y pruebas de conexiones |
| `pgadmin/servers.json` | Registro inicial del servidor, sin contraseña |
| `tests/` | Pruebas unitarias |
| `pyproject.toml`, `uv.lock` | Dependencias locales y resolución reproducible |
| `requirements-airflow.txt` | Dependencias instaladas en Airflow |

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
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml config --quiet
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml up -d kafka kafka-ui mongodb mongo-express
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml ps
```

La primera ejecucion descarga las imagenes. Kafka pasa de `starting` a `healthy`; Kafka UI arranca despues. La interfaz Java puede tardar un poco mas en responder aunque el contenedor ya figure `Up`.

Abrir [Kafka UI](http://localhost:8090) y comprobar que el cluster `randomuser-local` aparece conectado. Si se cambia `KAFKA_UI_PORT`, usar ese puerto. Inicialmente no habra usuarios publicados: el comando extractor guarda archivos y el productor documentado a continuacion envia mensajes a Kafka.

Para verificar la API Kafka y listar topics:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Una lista vacia es valida en un cluster nuevo. No hay creacion automatica de topics; crear `randomusers` explicitamente con una particion y una replica antes de usar el productor.

## Publicar usuarios en Kafka

`src/randomuser_data_platform/producer.py` llama al extractor existente y publica un mensaje por usuario. La ejecucion manual consulta una sola vez por defecto. Docker utiliza `--interval 30` para repetir periodicamente, sin Airflow. El productor no guarda otra copia local del JSON.

Crear el topic una sola vez, si todavia no existe:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic randomusers --partitions 1 --replication-factor 1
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

En Kafka UI abrir **Topics → randomusers → Messages**, leer desde el principio y comprobar los mensajes publicados. Los logs de cada lote incluyen su identificador y las posiciones confirmadas; el resumen final cuenta lotes y mensajes entregados. No se imprimen perfiles ni credenciales ficticias.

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
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml logs --tail 100 kafka kafka-ui
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml logs -f kafka
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml stop
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml down
```

`Ctrl+C` sale del seguimiento de logs. `stop` detiene los contenedores; `down` los elimina junto con la red del proyecto, conservando el volumen de datos. El volumen `kafka-data` se monta en `/var/lib/kafka/data` dentro del broker y guarda mensajes y metadatos KRaft. Puede inspeccionarse con `docker volume inspect randomuser-data-platform_kafka-data`. `down -v` elimina tambien esos datos.

Un unico broker con replicacion 1 permite aprender persistencia y consumo, pero no tiene redundancia ante la perdida de ese almacenamiento. Los heaps Java estan limitados a 512 MiB para Kafka y 256 MiB para la UI; el consumo total de los contenedores sera mayor.

Referencias de configuracion: [ejemplo oficial de Kafka](https://github.com/apache/kafka/blob/4.1.2/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml) y [documentacion de Kafbat UI](https://ui.docs.kafbat.io/configuration/configuration-file).

## MongoDB y Mongo Express

`docker-compose.storage.yml` agrega MongoDB y su interfaz web. Ambos manifiestos usan el mismo nombre de proyecto y la misma red `data_network`, por lo que los servicios se encuentran por sus nombres DNS. No hace falta crear otra red ni reiniciar Kafka.

### Configuracion

Las credenciales locales estan en `.env`, excluido de Git. `.env.example` documenta los nombres y deja las contrasenas vacias para que cada persona use sus propios valores. Para una instalacion nueva, completar esos campos antes de levantar almacenamiento. Se pueden generar claves desde PowerShell con `[guid]::NewGuid().ToString('N')` (ejecutar una vez por clave).

| Variable | Ejemplo | Uso |
| --- | --- | --- |
| `MONGO_IMAGE` | `mongo:8.0.30-noble` | Version de la imagen de MongoDB. |
| `MONGO_EXPRESS_IMAGE` | `mongo-express:1.0.2-20` | Version de la interfaz web. |
| `MONGO_HOST_PORT` | `27018` | Puerto local de MongoDB; el interno sigue siendo `27017`. |
| `MONGO_EXPRESS_PORT` | `8082` | Puerto local de la interfaz; el interno es `8081`. |
| `MONGO_ROOT_USERNAME` | `mongo_admin` | Usuario administrador de MongoDB, autenticado contra `admin`. |
| `MONGO_ROOT_PASSWORD` | Completar en `.env` | Clave del administrador. La URI interpolada requiere caracteres URL-safe; una clave hexadecimal cumple ese requisito. |
| `MONGO_EXPRESS_USERNAME` | `admin` | Usuario del login web de Mongo Express. |
| `MONGO_EXPRESS_PASSWORD` | Completar en `.env` | Clave del login web, independiente de la de MongoDB. |
| `MONGO_EXPRESS_COOKIE_SECRET` | Completar en `.env` | Secreto de firma de cookies de la interfaz. |
| `MONGO_EXPRESS_SESSION_SECRET` | Completar en `.env` | Secreto de firma de sesiones de la interfaz. |
| `MONGO_DB` | `randomuser` | Base de destino prevista para el consumidor. |
| `MONGO_COLLECTION` | `raw_users` | Coleccion de destino prevista para el consumidor. |

Esta configuracion usa el administrador para explorar el laboratorio y para el consumidor inicial. Un usuario de aplicacion con permisos limitados queda como mejora posterior. Estas variables no crean por si solas una base ni una coleccion; MongoDB las crea al escribir el primer documento.

### Validar y levantar

Usar ambos archivos en los comandos para que Compose conozca los servicios del mismo proyecto:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml config --quiet
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml up -d mongodb mongo-express
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml ps
```

El segundo comando levanta los dos servicios nuevos. Mongo Express espera hasta que MongoDB pase la comprobacion de autenticacion y salud. Abrir [Mongo Express](http://localhost:8082) e iniciar sesion con **MONGO_EXPRESS_USERNAME** y **MONGO_EXPRESS_PASSWORD** de `.env`; no usar la clave de MongoDB en ese login.

Al principio se veran las bases internas disponibles; `randomuser.raw_users` aparece al ejecutar el consumidor e insertar los primeros documentos. Los usuarios publicados en Kafka solo se copian mientras el consumidor esta ejecutandose.

| Origen de la conexion | Direccion de MongoDB |
| --- | --- |
| Python en Windows | `localhost:27018` |
| Mongo Express y contenedores de la misma red | `mongodb:27017` |

En ambos casos la autenticacion del administrador usa `authSource=admin`. Los puertos publicados solo aceptan conexiones locales en `127.0.0.1`.

### Consumir Kafka hacia MongoDB

`src/randomuser_data_platform/consumer.py` lee mensajes del topic `KAFKA_TOPIC`, guarda cada evento y confirma su offset individual de forma sincrona. Se ejecuta en Windows, con `MONGO_HOST=localhost` y el puerto `MONGO_HOST_PORT` de `.env`. Para este laboratorio utiliza las credenciales administrativas existentes, sin imprimirlas. `KAFKA_CONSUMER_GROUP` identifica al grupo persistente (por defecto `randomuser-mongo-v1`).

```cmd
uv sync --locked
uv run --env-file .env python -m randomuser_data_platform.consumer --max-messages 3
```

El grupo nuevo comienza en el mensaje mas antiguo disponible (`earliest`). Un grupo que ya confirmo offsets continua desde su posicion; `earliest` no reinicia un grupo existente. El comando sale al alcanzar `--max-messages` o tras 10 segundos sin mensajes. El resumen distingue `processed`, `inserted` y `already_present`.

Para esperar mensajes continuamente, hasta `Ctrl+C`:

```cmd
uv run --env-file .env python -m randomuser_data_platform.consumer --idle-timeout 0
```

El consumidor crea `randomuser.raw_users` e indices sobre `metadata.ingested_at` y `metadata.batch_id`. Cada documento incluye `_id` (header `event_id`), `payload` intacto y `metadata`: lote, origen, metadatos `info`, fechas UTC, conteo de campos de primer nivel, topic, particion, offset y key. `field_count` cuenta campos principales del usuario; no cuenta recursivamente objetos anidados. La auditoria de campos y tipos se describe en la seccion Auditoria de estructura.

La escritura usa `$setOnInsert` y `upsert=True`, con confirmacion y journal (`w=1, j=true`). El indice unico `_id` impide duplicar una reentrega y conserva la fecha original de ingesta. Solo despues de una escritura reconocida se confirma `offset+1` de ese mensaje en Kafka. Si falla MongoDB, un header obligatorio o el commit, se detiene el proceso: no se salta el evento para confirmar mensajes posteriores. Kafka tiene desactivadas tanto la confirmacion como el almacenamiento automaticos de offsets.

No hay una transaccion distribuida entre MongoDB y Kafka: una caida despues de escribir y antes de confirmar provoca una relectura, que la escritura idempotente absorbe. Esto no evita nuevas muestras distintas publicadas en nuevas ejecuciones del productor.

Para probar la relectura de los primeros tres eventos, usar un **grupo nuevo**:

```cmd
uv run --env-file .env python -m randomuser_data_platform.consumer --group-id prueba-relectura-1 --max-messages 3
```

Si esos eventos ya estaban guardados, el resumen mostrara `inserted: 0` y `already_present: 3`. Cada prueba desde el principio requiere un nombre de grupo nuevo; repetir el mismo grupo continua desde su offset. No cambiar el grupo habitual ni borrar documentos para probarlo.

En [Mongo Express](http://localhost:8082), abrir **randomuser → raw_users** para explorar los documentos. El consumidor no necesita consultar otra vez la API ni ejecutar el productor si ya hay mensajes retenidos en Kafka.

### Logs, persistencia y detencion

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml logs --tail 100 mongodb mongo-express
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml stop mongodb mongo-express
docker volume inspect randomuser-data-platform_mongodb-data
```

`mongodb-data` guarda los documentos en `/data/db`; `mongodb-config` conserva `/data/configdb`. Estos volumenes sobreviven a la detencion y a `down` sin `-v`. Cambiar el nombre de proyecto cambia los nombres de los volumenes utilizados.

Las variables `MONGO_INITDB_ROOT_*` se aplican solo al inicializar datos vacios: cambiar la clave en `.env` no modifica la clave de un administrador ya creado. No borrar volumenes para resolver un problema de autenticacion sin revisar primero si contienen datos.

Referencias: [imagen oficial de MongoDB](https://hub.docker.com/_/mongo) y [configuracion de Mongo Express](https://github.com/mongo-express/mongo-express-docker#configuration).

## Productor y consumidor como servicios Docker

La imagen `APP_IMAGE` se construye con el `Dockerfile` y se reutiliza para dos servicios de `docker-compose.ingestion.yml`:

| Servicio | Comando y comportamiento |
| --- | --- |
| `api-producer` | Ejecuta `producer.py` con `--interval RANDOMUSER_INTERVAL_SECONDS`; consulta inmediatamente y repite cada 30 segundos por defecto. |
| `mongo-consumer` | Ejecuta `consumer.py` con `--idle-timeout 0`; queda esperando mensajes hasta que se detenga. |

El Dockerfile usa Python Linux, instala dependencias desde `uv.lock` y luego el paquete sin modo editable. La aplicacion corre como usuario sin privilegios. `.dockerignore` permite solo el codigo, README, pyproject y lock: la `.venv` de Windows, `.env`, Git y los datos locales no entran en el contexto de construccion. Las credenciales de MongoDB se pasan solo al consumidor cuando se crea el contenedor.

Variables nuevas documentadas en `.env.example`:

| Variable | Valor inicial | Uso |
| --- | --- | --- |
| `APP_IMAGE` | `randomuser-data-platform/app:0.1.0` | Nombre de la imagen local compartida por ambos procesos. |
| `PYTHON_IMAGE` | `python:3.12-slim-bookworm` | Base Python Linux; el tag fija la serie, pero recibe nuevas revisiones. |
| `UV_IMAGE` | `ghcr.io/astral-sh/uv:0.13.8` | Version de uv utilizada durante el build. |
| `RANDOMUSER_INTERVAL_SECONDS` | `30` | Cadencia positiva entre inicios de consultas del productor en Docker. |

Las direcciones internas se fijan en el Compose: `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, `MONGO_HOST=mongodb` y `MONGO_PORT=27017`. Esto sobrescribe las direcciones de Windows para esos contenedores, sin cambiar el `.env` utilizado por la terminal. El consumidor admite `MONGO_PORT` como prioridad y, si no existe, usa `MONGO_HOST_PORT` para mantener compatible la ejecucion local.

### Construir y arrancar

Requisitos: `.env` completo y topic `randomusers` creado. Si hay un consumidor manual ejecutandose y se quiere observar solo el servicio Docker, detenerlo con `Ctrl+C`: ambos compartirian el mismo grupo y se repartirian las particiones.

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml config --quiet
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml build api-producer
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml up -d --no-build api-producer mongo-consumer
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml ps
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml logs -f api-producer mongo-consumer
```

La imagen es la misma para ambos, por eso alcanza con construir `api-producer`. El arranque espera a que Kafka y MongoDB esten saludables. `Ctrl+C` en el seguimiento de logs solo sale de la vista: los servicios siguen ejecutandose en segundo plano. En cambio, `Ctrl+C` en el consumidor Python manual detiene ese proceso.

La primera consulta ocurre al iniciar el productor. Con `RANDOMUSER_QUANTITY=10`, cada lote completo publica diez mensajes. El intervalo se mide entre inicios; si una consulta y su publicacion tardan mas de 30 segundos, la siguiente comienza al terminar, sin solapar lotes. Un fallo termina el proceso con error y Docker lo reinicia por `restart: unless-stopped`; esto no garantiza conservar un lote en memoria si el proceso se cae antes de publicarlo.

Verificar en Kafka UI las nuevas posiciones y en Mongo Express el crecimiento de `randomuser.raw_users`. `Up` indica que el proceso sigue vivo; comprobar logs y documentos para confirmar que el pipeline esta avanzando.

### Detener solo la ingesta Python

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml stop api-producer mongo-consumer
```

Kafka, MongoDB y sus interfaces siguen encendidos. Los procesos reciben SIGTERM y dejan de iniciar trabajo nuevo; intentan terminar el lote o mensaje en curso y cerrar conexiones. El plazo de cierre es 75 segundos. Si no alcanza y Docker los fuerza a terminar, se conserva la relectura idempotente de eventos ya escritos en MongoDB.

Para reanudar, usar `up -d --no-build api-producer mongo-consumer`. Al modificar codigo o dependencias hay que reconstruir la imagen y volver a ejecutar `up`: el codigo queda empaquetado, no montado desde Windows. No hace falta un rebuild por cambios de variables de entorno, pero si recrear los contenedores con `up`.

### Prueba acotada opcional

Con el servicio productor detenido, se puede ejecutar un productor temporal que termine tras dos lotes:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml run --rm --no-deps api-producer python -m randomuser_data_platform.producer --quantity 1 --interval 30 --max-batches 2
```

Publica dos eventos en total. Kafka debe estar funcionando; dejar `mongo-consumer` activo si se quiere comprobar tambien la persistencia. Esta prueba no vuelve periodico el comando manual sin `--interval`: ese comportamiento sigue siendo de una sola consulta.

## Auditoria de estructura

`schema_audit.py` describe los campos y tipos observados sin cambiar el perfil. El consumidor agrega a los nuevos documentos `metadata.schema`, que contiene:

| Campo | Significado |
| --- | --- |
| `version` | Version del algoritmo de descripcion. |
| `hash` | Firma SHA-256 de la lista ordenada de rutas y tipos, sin valores personales. |
| `field_count` | Cantidad de campos principales; conserva el criterio de `metadata.field_count`. |
| `nested_field_count` | Cantidad de rutas de campos, incluyendo campos de objetos anidados y contenedores. |
| `fields` | Lista de rutas y tipos observados en cada una. |

Por ejemplo, `$["name"]["first"]` identifica el nombre dentro de `name`. Se usa notacion con corchetes para distinguir una clave literal con puntos de un campo anidado. Los elementos de listas usan `[*]`: cambiar el largo u orden de una lista no cambia la firma si las rutas y tipos observados siguen siendo los mismos. Los tipos de elementos heterogeneos se agrupan y ordenan; se registra la estructura observada en el conjunto, no la obligatoriedad de cada campo por elemento. Las listas vacias no permiten inferir sus tipos internos.

Cambiar `"Ema"` por `"Ana"` mantiene la firma. Cambiar `age: 30` por `age: "treinta"`, agregar `phone` o quitar `email` cambia la firma. `null` es un tipo observado propio; su aparicion puede reflejar un dato opcional y no necesariamente un error de contrato. El auditor describe diferencias; no decide por si solo si son validas.

### Informe de variantes y ventanas

Con MongoDB encendido, ejecutar en Windows:

```cmd
uv run --env-file .env python -m randomuser_data_platform.schema_audit --last-minutes 0
```

El informe es de solo lectura y no necesita Kafka ni el productor encendidos. `--last-minutes 0` incluye todo el historial; el valor predeterminado consulta los ultimos 60 minutos. Las ventanas se controlan mediante `SCHEMA_AUDIT_WINDOW_MINUTES` en `.env` (predeterminado 10), o con prioridad mediante `--window-minutes`:

```cmd
uv run --env-file .env python -m randomuser_data_platform.schema_audit --last-minutes 60 --window-minutes 10
```

El JSON incluye `documents`, `schema_count`, `schemas` y `windows`. Cada variante indica sus campos y las rutas agregadas, ausentes o con tipos distintos respecto del primer documento del periodo consultado, ordenado por fecha de ingesta e identificador. Esa referencia no es una validacion de negocio ni supone que el primer esquema sea correcto.

Cada ventana fija UTC, con inicio incluido y fin excluido, muestra cantidad de documentos, cantidad de firmas distintas y minimo, maximo y promedio de campos principales y anidados. Son promedios por intervalos fijos, no una media movil continua. Una ventana sin documentos no aparece en el informe.

Los documentos antiguos sin `metadata.schema` tambien se analizan calculando la descripcion desde `payload`, sin reescribirlos ni cambiar sus fechas. La relectura de un evento ya guardado sigue conservando el documento original; no se aprovecha para actualizarlo silenciosamente.

### Actualizar el consumidor Docker

Como el codigo esta empaquetado en la imagen, reconstruirla y recrear el consumidor para que los proximos eventos incluyan la auditoria:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml build mongo-consumer
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml up -d --no-build mongo-consumer
```

Este comando no inicia el productor. En Mongo Express, abrir un documento nuevo y explorar **metadata → schema → fields**. El informe de Windows puede analizar el historial antes de reconstruir la imagen. Tambien se puede ejecutar el informe desde una imagen actualizada con el consumidor habitual detenido:

```cmd
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml run --rm --no-deps mongo-consumer python -m randomuser_data_platform.schema_audit --last-minutes 0
```

El contenedor temporal usa la configuracion interna de MongoDB y termina al imprimir el informe. `--no-deps` requiere que MongoDB ya este funcionando.

## Arquitectura implementada

```mermaid
flowchart TD
    API["API Random User"] --> P["Productor Python"]
    P --> K["Kafka: randomusers"]
    K --> C["Consumidor Python"]
    C --> M["MongoDB: raw_users"]
    subgraph DAG["DAG manual mongo_to_raw"]
        R["RustFS raw: JSON Lines"] --> S["RustFS stg: Parquet"]
        S --> PG["PostgreSQL: tabla y vistas"]
    end
    M --> R
    PG --> BI["Power BI Desktop: Importar"]
```

- **Kafka:** transporte de eventos y desacoplamiento entre productor y consumidor.
- **MongoDB:** documentos completos y metadatos de auditoría.
- **Airflow:** transformaciones por lotes con dependencias y reintentos.
- **RustFS:** almacenamiento de objetos compatible con S3; capas raw y staging implementadas.
- **PostgreSQL:** tabla por evento y vistas SQL para análisis.
- **Power BI:** modelo local con copia importada; actualización independiente del DAG.
- **Docker Compose:** servicios, red y volúmenes del laboratorio.

La capa master del lake no está implementada. Este proyecto usa LocalExecutor y PostgreSQL de metadatos separado; no requiere Redis ni workers Celery.

## Desarrollo y próximos pasos

La ingesta, auditoría, lake raw/staging, carga SQL y conexión Power BI están implementadas. Las mejoras pendientes son:

1. Registrar lotes esperados, publicados y persistidos para conciliación extremo a extremo.
2. Conservar una entrada durable y los mismos IDs para reanudar publicaciones parciales del productor.
3. Exportar por lotes o ventanas fijas con checkpoints, en lugar de toda la colección mutable.
4. Incorporar controles de frescura, reglas bloqueantes de negocio, alertas y cuarentena.
5. Supervisar la ingesta desde un DAG separado, manteniendo servicios continuos fuera de tareas infinitas.
6. Programar el DAG cuando se defina la frecuencia requerida.
7. Guardar Power BI como PBIP si se decide versionar el modelo; los visuales son opcionales para esta etapa.
8. Publicar en Power BI Service, configurar gateway y solicitar/verificar refresh desde Airflow.

## Configuración y seguridad

Los secretos se configuran en `.env`, fuera del código y de Git. Se versionan ejemplos con secretos vacíos. Los datos, logs, cachés y PBIX permanecen locales. Kafka usa PLAINTEXT en la red del laboratorio y algunas conexiones utilizan administradores; permisos mínimos y endurecimiento productivo quedan pendientes. No publicar la configuración local ni volúmenes como parte del commit.

## Referencias

- [Consigna del trabajo final](https://docs.google.com/document/d/1dGZL7uKGSicEPPmuzxz9JHbxaUakzXAKLavzR9gaZ2M/edit).
- [Documentación de Random User](https://randomuser.me/documentation).
- [Código del curso del profesor Gabriel Álvarez](https://github.com/gaboalvarez/ingenieria-datos-avanzada/tree/feature/mongo), consultado como referencia educativa. Este repositorio se desarrollará por etapas con implementación y documentación propias.

## Airflow y RustFS: infraestructura y pruebas de conexiones

Se incorpora `docker-compose.orchestration.yml` a los Compose de ingesta y almacenamiento. Airflow usa **LocalExecutor**, con hasta dos tareas en paralelo; las tareas se ejecutan como procesos del scheduler. Este laboratorio no necesita Redis ni un worker Celery. `postgres-airflow` guarda exclusivamente los metadatos de Airflow, con su propio volumen; los documentos de usuarios siguen en MongoDB.

| Servicio | Desde Windows | Desde la red de contenedores |
| --- | --- | --- |
| Airflow | http://localhost:8085 | `http://airflow-apiserver:8080` |
| RustFS API S3 | http://localhost:9010 | `http://rustfs:9000` |
| RustFS consola | http://localhost:9011 | `http://rustfs:9001` |
| MongoDB | `localhost:27018` | `mongodb:27017` |
| PostgreSQL de Airflow | Sin puerto publicado | `postgres-airflow:5432` |

Estos puertos evitan los 8080, 9000 y 9001 del laboratorio anterior. Dentro de un contenedor, `localhost` identifica ese mismo contenedor; para llegar a otro servicio se usa su nombre en Docker.

### Configuracion

Los valores locales ya estan preparados en `.env`, que Git ignora. `.env.example` documenta las variables necesarias para otra instalacion; sus secretos vacios deben completarse antes de iniciar los servicios. No cambiar claves de una base o un volumen existente sin planificar tambien el cambio del servicio.

| Variables | Funcion |
| --- | --- |
| `AIRFLOW_BASE_IMAGE`, `AIRFLOW_IMAGE` | Imagen oficial base e imagen propia con las librerias de conexion. |
| `AIRFLOW_PORT`, `AIRFLOW_UID` | Puerto publicado y usuario Linux del contenedor. |
| `AIRFLOW_UI_USERNAME`, `AIRFLOW_UI_PASSWORD` | Acceso a la interfaz; el usuario se crea al inicializar. |
| `AIRFLOW_FERNET_KEY` | Clave Fernet en base64 URL-safe para cifrar secretos de la base de metadatos. |
| `AIRFLOW_JWT_SECRET`, `AIRFLOW_WEB_SECRET` | Firmas internas de autenticacion de Airflow. |
| `POSTGRES_AIRFLOW_USER`, `POSTGRES_AIRFLOW_PASSWORD`, `POSTGRES_AIRFLOW_DB` | Base privada de metadatos. |
| `RUSTFS_IMAGE`, `RUSTFS_API_PORT`, `RUSTFS_CONSOLE_PORT` | Imagen y puertos publicados de RustFS. |
| `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY` | Credenciales S3 y de la consola del laboratorio. |
| `RUSTFS_ENDPOINT_URL` | Endpoint para Python ejecutado en Windows; Compose usa `http://rustfs:9000` dentro de Airflow. |
| `RUSTFS_REGION`, `RUSTFS_BUCKET` | Region S3 y bucket de destino, `datalake` por defecto. |

El Compose configura las Connections `mongo_raw` y `rustfs_s3` mediante variables `AIRFLOW_CONN_*`. El DAG las obtiene con `Connection.get()` durante la tarea. Las Connections definidas por entorno pueden no aparecer en el listado de la interfaz; no hace falta duplicarlas alli.

### Iniciar y probar

Desde PowerShell, ubicado en la raiz del proyecto:

```powershell
.\scripts\Start-Orchestration.ps1
```

El script valida los tres Compose, construye `Dockerfile.airflow`, inicia MongoDB, RustFS y Airflow con sus dependencias y espera los controles de salud. Despues prueba ambas conexiones desde el contenedor del scheduler. No inicia el productor ni el consumidor de Kafka. `airflow-init` y `rustfs-init` deben terminar con codigo 0: son inicializaciones, no servicios permanentes.

Abrir Airflow en http://localhost:8085 usando las variables `AIRFLOW_UI_*` de `.env`. Ejecutar manualmente el DAG **check_platform_connections**, cuyo archivo esta en `airflow/dags/check_platform_connections.py`. Tiene dos tareas independientes:

- `check_mongo_connection`: autentica, ejecuta ping y lee solamente un identificador de `randomuser.raw_users`, sin modificar documentos.
- `check_rustfs_connection`: crea el bucket configurado si no existe, escribe un JSON temporal en `_checks/connections/<uuid>.json`, verifica su contenido y elimina exclusivamente ese objeto de prueba.

La prueba del script verifica la red y las credenciales. Las tareas exitosas verifican además la resolución de Connections mediante Airflow. Son pruebas de infraestructura; la extracción al lake se realiza con el DAG mongo_to_raw descrito a continuación.

Para probar desde Windows:

```powershell
uv run --locked --env-file .env python -m randomuser_data_platform.platform_connections --ensure-bucket
```

### Archivos y persistencia

`Dockerfile.airflow` instala las dependencias de `requirements-airflow.txt` bajo las restricciones de la version oficial de Airflow. Una dependencia nueva exige reconstruir la imagen. Las carpetas `airflow/dags` y `src` se montan en modo lectura dentro de Airflow: al editar un DAG local, el procesador lo detecta sin reconstruir la imagen.

Los objetos de RustFS, sus logs, los metadatos y logs de Airflow tienen volumenes Docker propios. `down` conserva esos volumenes; `down -v` los elimina. Para consultar o detener todo este proyecto, incluir siempre sus tres Compose:

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml ps -a
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml logs --tail 100 airflow-apiserver airflow-scheduler
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml down
```

### Evidencia histórica de preparación de infraestructura

La configuracion combinada se valido con `config --quiet`. La prueba real desde Windows autentico correctamente en MongoDB y encontro documentos en `raw_users`. RustFS no estaba accesible en el puerto 9010. La construccion de la imagen de Airflow quedo bloqueada en el entorno del asistente por acceso denegado a `.docker/buildx/.lock`; ese registro describe un bloqueo de aquella preparación, no el estado actual de los servicios; verificar el arranque y las tareas desde la terminal y la interfaz. Este resultado no equivale a una prueba de integracion completa.

## Exportacion MongoDB a raw

El DAG manual **mongo_to_raw** exporta toda la coleccion configurada en `mongo_raw` al bucket de `rustfs_s3`. Su tarea de exportacion, `export_mongo_to_raw`, usa `src/randomuser_data_platform/mongo_to_raw.py` y devuelve por XCom solo un resumen: bucket, clave, cantidad de documentos, bytes y URI. Los documentos completos no pasan por XCom.

1. Abrir http://localhost:8085 y buscar `mongo_to_raw`.
2. Ejecutar manualmente el DAG y abrir los logs de `export_mongo_to_raw`.
3. Verificar el resumen de la exportacion en el log o en XCom.
4. En http://localhost:9011, abrir `datalake` y navegar por `raw/randomuser/` hasta el archivo `users.jsonl` de esa ejecucion.

La clave tiene esta estructura:

```text
raw/randomuser/extraction_date=YYYY-MM-DD/run_id=<nombre_seguro>--<hash_del_run_id>/users.jsonl
```

La fecha corresponde al inicio de la ejecucion en UTC. El identificador usa un nombre legible limitado a 80 caracteres (letras ASCII, numeros, guiones y guiones bajos), seguido del SHA-256 completo del run_id original. Asi se evitan porcentajes y problemas de navegacion de la consola, sin confundir identificadores distintos que normalicen al mismo nombre. El resultado es determinista para los reintentos. Ejecuciones diferentes usan claves distintas. Un reintento o la limpieza de la tarea dentro de la misma ejecucion vuelve a usar la misma clave y reemplaza el objeto actual; no crea otra clave. Si la fuente cambio, el contenido del reintento puede cambiar. Si se habilita versionado del bucket, podrian conservarse versiones anteriores de esa misma clave.

El formato es **JSON Lines**: cada linea representa un documento completo, con `_id`, `payload` y `metadata`. Se usa la serializacion MongoDB Extended JSON en modo relaxed para representar tipos que JSON comun no admite. Por ejemplo, una fecha aparece como `{"$date":"2026-12-19T12:00:00Z"}`. No se elimina ni renombra ningun campo; los tipos BSON pueden reconstruirse con `bson.json_util.loads`. No usar `default=str`, que perderia informacion de tipos.

Esta primera version hace una carga completa, sin marca incremental y sin borrar documentos de MongoDB. Lee mediante un cursor por lotes de 500, ordenado por `_id`, y escribe en un archivo temporal local. Solo publica en S3 cuando termina de serializar todos los documentos. Una coleccion vacia produce un archivo vacio con contador cero. El bucket debe existir: se prepara con `check_platform_connections`.

La lectura no es un snapshot transaccional: si hay inserciones o modificaciones mientras recorre la coleccion, el resultado no garantiza una foto consistente en un unico instante. Para verificar cantidades de forma sencilla en este laboratorio, mantener detenida la ingesta durante la prueba. La exportación raw no realiza limpieza ni transformación; Parquet se genera en la tarea posterior raw_to_stg. Todavía no hay checkpoints incrementales. Cada carga completa repite los documentos historicos en una ubicacion nueva.

Los DAGs y `src` ya estan montados en los contenedores de Airflow: para estos archivos no se necesita reconstruir la imagen. Esperar el siguiente procesamiento del directorio de DAGs. La tarea reintenta una vez, espera 30 segundos y tiene un limite de 10 minutos. El JSON Lines completo debe caber en el almacenamiento temporal del contenedor; esta implementacion usa un unico `put_object`, adecuada para el laboratorio y archivos menores a 5 GB. Para volumenes mayores se necesitara particionar y usar carga multipart.

Pruebas locales:

```powershell
uv run --locked python -m unittest discover -s tests
```

Las pruebas cubren la conservacion de campos y fechas, documentos anidados, caracteres Unicode, claves por ejecucion, fecha UTC, coleccion vacia y fallos de lectura o escritura. Una lectura interrumpida no publica el archivo parcial.

El formato seguro de claves se aplica a las proximas exportaciones; los objetos previos con porcentajes no se renombran ni eliminan. Reejecutar una tarea historica despues de este cambio puede crear una clave con el nuevo formato, adicional a la antigua.

## Raw a staging: tabla Parquet

El tramo hasta staging del DAG `mongo_to_raw` encadena estas tareas:

```text
export_mongo_to_raw -> raw_to_stg
```

La segunda tarea recibe por XCom el resumen de la primera, incluyendo `bucket`, `key` y `documents`. Lee exactamente esa clave de raw; no lista objetos ni elige el ultimo archivo. Un fallo de la primera tarea impide ejecutar la segunda. Reintentar solo `raw_to_stg` reutiliza el archivo raw y el mismo destino stg.

`src/randomuser_data_platform/raw_to_stg.py` transforma el JSON Lines usando PyArrow y un esquema explicito. Se procesan lotes de hasta 1000 filas en un archivo temporal y se publica el Parquet completo al terminar. No se usa Pandas ni Spark para este volumen de laboratorio.

| Columnas stg | Origen raw | Tipo |
| --- | --- | --- |
| `event_id` | `_id` | Texto obligatorio |
| `user_uuid` | `payload.login.uuid` | Texto |
| `first_name`, `last_name` | `payload.name.first`, `.last` | Texto |
| `gender`, `email`, `nationality` | `payload.gender`, `.email`, `.nat` | Texto |
| `city`, `state`, `country` | `payload.location` | Texto |
| `postcode` | `payload.location.postcode` | Texto, admite entero de origen |
| `birth_date` | `payload.dob.date` | Timestamp UTC, microsegundos |
| `age` | `payload.dob.age` | Entero de 32 bits no negativo |
| `extracted_at`, `ingested_at` | `metadata` | Timestamp UTC, microsegundos |
| `schema_hash` | `metadata.schema.hash` | Texto |
| `source_raw_key` | Clave del archivo raw | Texto obligatorio |

Los campos opcionales faltantes o nulos quedan como nulos. El resumen de la tarea incluye `null_counts` por columna; es un control de completitud, no una imputacion. Tipos inesperados, fechas sin zona horaria, un payload ausente o una cantidad distinta al resumen de raw provocan error antes de subir el objeto. No se deduplican eventos ni se aplican reglas de negocio en este paso. La unicidad del evento y de la persona son conceptos distintos.

`postcode` se guarda como texto porque un codigo postal puede contener letras y ceros iniciales. Los enteros de origen se convierten a texto; no es posible recuperar ceros que ya no estaban en el dato original. Las fechas Extended JSON se reconstruyen con `bson.json_util.loads` antes de convertirse a timestamps UTC.

Raw conserva el documento completo. Stg es una proyeccion de 17 columnas; otros campos, incluyendo contrasenas sinteticas de login, no forman parte de esta tabla y siguen disponibles en raw.

Destino:

```text
stg/randomuser/extraction_date=YYYY-MM-DD/run_id=<misma_ejecucion>/users.parquet
```

Se mantienen la particion y el identificador de raw. `source_raw_key` permite rastrear cada fila hasta su archivo de origen. Se verifica que el Parquet tenga tantas filas como documentos raw y se comprime con Snappy. Para colecciones vacias se genera un Parquet valido con esquema y cero filas.

**Parquet** es un formato binario orientado a columnas: guarda informacion de tipos y permite a los motores compatibles leer solamente las columnas necesarias. Suele ocupar menos espacio que JSON, aunque la mejora depende del contenido y del volumen. Se consulta con PyArrow, Pandas, Spark y otras herramientas; no se inspecciona como texto en VS Code.

### Actualizar Airflow y ejecutar

Se agrego `pyarrow==25.0.1` a `pyproject.toml` y `requirements-airflow.txt`, y se actualizo `uv.lock`. El entorno local se sincronizo con `uv sync`. La imagen de Airflow tambien debe reconstruirse porque contiene una libreria nueva; montar el codigo actualizado no instala paquetes.

Desde PowerShell en la raiz del repositorio:

```powershell
.\scripts\Start-Orchestration.ps1
```

El script reconstruye la imagen de Airflow y recrea los servicios necesarios. Esperar que Airflow procese el DAG actualizado y ejecutar una nueva corrida de `mongo_to_raw`. Deben quedar verdes las tareas de raw y staging; el flujo completo incorpora tambien la carga PostgreSQL descrita mas abajo. En RustFS, abrir `datalake/stg/randomuser/` y navegar a esa ejecucion para encontrar `users.parquet`.

Verificar en XCom que ambas tareas informen la misma cantidad de documentos, que `source_key` de staging coincida con `key` de raw y que la clave de destino termine en `users.parquet`. Los contadores de nulos permiten reconocer los campos ausentes. Stg no vuelve a consultar MongoDB y no modifica ni elimina el JSON Lines original.

Evidencia histórica de esta etapa: 50 pruebas unitarias correctas y sintaxis del DAG validada. Una prueba real con el objeto `run_id=validation__ecfa78f6924b4021951f2fa19e902488` produjo y volvio a leer un Parquet de 113 filas, 17 columnas y 22255 bytes, guardado en `stg/randomuser/` bajo la misma particion y ejecucion. El contador registro 63 valores nulos de `schema_hash`, correspondientes a documentos historicos sin ese campo de auditoria. La prueba no modifico raw ni MongoDB. La reconstruccion Docker quedo bloqueada para el asistente por acceso denegado a `.docker/buildx/.lock`; ese registro de preparación no acredita una ejecución posterior del scheduler; comprobar el DAG actual desde la interfaz.

## PostgreSQL para datos analiticos

Se agrega `postgres-data` en `docker-compose.storage.yml`, con PostgreSQL 16, base `randomuser_analytics` y volumen persistente `postgres-data`. Es independiente de `postgres-airflow`, que conserva exclusivamente la configuracion y ejecuciones de Airflow.

| Acceso | Host | Puerto |
| --- | --- | --- |
| Windows, Power BI o cliente SQL | `localhost` | `5433` |
| Airflow y otros servicios de este Compose | `postgres-data` | `5432` |

El puerto publicado se limita a `127.0.0.1`. `.env` contiene `POSTGRES_DATA_USER`, `POSTGRES_DATA_PASSWORD` y `POSTGRES_DATA_DB`; `.env.example` documenta esas variables, `POSTGRES_DATA_IMAGE` y `POSTGRES_DATA_HOST_PORT`. La clave local se genero aleatoriamente, no se muestra en logs y no se versiona. Las variables de usuario, clave y base inicializan PostgreSQL solamente con un volumen vacio; editar `.env` posteriormente no cambia automaticamente los usuarios del servidor.

Para iniciar PostgreSQL y actualizar la configuracion de los servicios de Airflow:

```powershell
.\scripts\Start-Orchestration.ps1
```

El script tambien prueba autenticacion TCP con `psql` dentro del contenedor, consultando `current_database()` y `1`. El control `pg_isready` comprueba disponibilidad; por si solo no prueba las credenciales de la aplicacion.

Para levantar solamente PostgreSQL:

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml up -d --wait postgres-data
```

El Compose de orquestacion define la Connection de entorno `postgres_analytics`, usada directamente con psycopg (ya instalado en la imagen de Airflow). Recrear los servicios de Airflow mediante el script permite incorporar esa variable. No hace falta instalar un provider adicional para esta prueba. Como las otras Connections de entorno, puede no aparecer en el listado de conexiones de la interfaz.

Ejecutar manualmente **check_postgres_connection** en http://localhost:8085. Su tarea `check_connection` resuelve la Connection a traves del SDK de Airflow, autentica y ejecuta una consulta de solo lectura. Devuelve `status`, `database` y `user`, sin mostrar la clave. Este DAG de conexión no crea tablas ni carga Parquet: la carga implementada se ejecuta mediante mongo_to_raw.

Para inspeccionar el estado y los logs:

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml ps -a postgres-data
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml logs --tail 100 postgres-data
```

`down` conserva el volumen de datos; `down -v` lo elimina. pgAdmin se incorpora en el apartado siguiente. Se puede conectar un cliente existente con host `localhost`, puerto `5433`, base y credenciales de `.env`.


## pgAdmin para explorar PostgreSQL

Se agrega `pgadmin` en el Compose de almacenamiento, con la imagen oficial `dpage/pgadmin4:9.20`, acceso limitado a http://localhost:5051 y volumen persistente `pgadmin-data`. Este volumen conserva el login, preferencias y servidores registrados. No es el volumen de los datos de PostgreSQL.

Variables de `.env`: `PGADMIN_IMAGE`, `PGADMIN_PORT`, `PGADMIN_DEFAULT_EMAIL` y `PGADMIN_DEFAULT_PASSWORD`. El login web es independiente de `POSTGRES_DATA_USER` y `POSTGRES_DATA_PASSWORD`. Las contrasenas se guardan solo en `.env`, ignorado por Git. El email predeterminado del laboratorio es `admin@example.com`.

Para levantar solamente pgAdmin y su dependencia PostgreSQL desde la raiz del proyecto:

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml up -d --wait pgadmin
```

El script `Start-Orchestration.ps1` tambien incluye pgAdmin en el arranque del entorno. No hace falta reconstruir la imagen de Airflow para este servicio.

1. Abrir http://localhost:5051.
2. Ingresar con `PGADMIN_DEFAULT_EMAIL` y `PGADMIN_DEFAULT_PASSWORD` de `.env`.
3. Expandir el grupo **Random User** y abrir **Random User - PostgreSQL de datos**.
4. Cuando solicite la contrasena del servidor, usar `POSTGRES_DATA_PASSWORD` de `.env`.
5. Expandir **Databases > randomuser_analytics** y abrir Query Tool para ejecutar:

```sql
SELECT current_database(), current_user, version();
```

`pgadmin/servers.json` registra el servidor al inicializar el volumen de pgAdmin por primera vez. Incluye host `postgres-data`, puerto `5432`, base y usuario, sin contrasena. Estos valores corresponden a la red interna Docker; `localhost:5433` se usa desde Windows, no desde pgAdmin dentro de su contenedor. Si se personalizan usuario o base en otra instalacion, actualizar tambien `servers.json`. Cambiar el archivo no reemplaza automaticamente los registros de un volumen ya inicializado; pueden editarse desde la interfaz. Del mismo modo, cambiar las variables del login web no restablece un usuario que ya existe.

Para ver el estado y los logs:

```powershell
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml ps pgadmin
docker compose -f docker-compose.ingestion.yml -f docker-compose.storage.yml -f docker-compose.orchestration.yml logs --tail 100 pgadmin
```

El control de salud consulta `/misc/ping`; comprueba la interfaz web, no sustituye la prueba de acceso a PostgreSQL. El montaje de la configuracion es de solo lectura y las preferencias se conservan en el volumen.

La configuracion combinada, el puerto local, la red, la dependencia y el registro del servidor se validaron sin revelar claves. El arranque desde el entorno del asistente quedo bloqueado por acceso denegado a la API Docker, por lo que comprobar el arranque y acceso web desde la terminal local antes de dar la integración por verificada.

Referencia: https://www.pgadmin.org/docs/pgadmin4/latest/container_deployment.html


## Carga de staging a PostgreSQL

El DAG manual `mongo_to_raw` conserva su identificador y agrega una tercera tarea:

```text
export_mongo_to_raw -> raw_to_stg -> stg_to_postgres
```

`stg_to_postgres` recibe por XCom el resumen de staging y descarga exactamente su `key` desde RustFS. No busca el archivo mas reciente. La Connection `postgres_analytics` define el servidor y las credenciales de PostgreSQL; `rustfs_s3` define el almacenamiento. Las conexiones se resuelven dentro de las tareas.

La implementacion esta en `src/randomuser_data_platform/stg_to_postgres.py`. El DDL se conserva en `src/randomuser_data_platform/sql/001_create_randomuser_users.sql` y crea `public.randomuser_users` si no existe. Esta creacion inicial no es una migracion automatica de tablas preexistentes.

La tabla conserva las 17 columnas de staging y agrega:

- `source_stg_key`: archivo Parquet desde el cual se inserto por primera vez el evento.
- `loaded_at`: momento de la transaccion que lo cargo en PostgreSQL.

La granularidad es una fila por evento (`event_id`, clave primaria). `user_uuid` identifica la persona sintetica y puede repetirse entre eventos. `ON CONFLICT (event_id) DO NOTHING` omite eventos existentes, sin modificar sus valores, fecha de carga ni primera trazabilidad. Un reintento o una extraccion completa posterior no duplica eventos; esto no actualiza perfiles modificados ni aplica bajas del origen.

Antes de escribir se comprueban el esquema Parquet y la cantidad de filas frente al resumen de staging. La descarga usa un archivo temporal y la insercion procesa lotes de hasta 1000 filas. Cada fila debe tener identificador y una `source_raw_key` que corresponda a la extraccion recibida. Las fechas se guardan como `TIMESTAMPTZ`, el codigo postal como texto y los nulos opcionales se mantienen.

La creacion de tabla, las inserciones de todos los lotes y la comprobacion final forman una unica transaccion. Si falla una restriccion o una lectura durante la carga, no se confirman filas parciales. La primaria tambien protege contra duplicados concurrentes. Una coleccion vacia crea una tabla vacia si todavia no existe.

El resultado de la tarea incluye:

| Campo | Significado |
| --- | --- |
| `documents_read` | Filas del archivo procesado |
| `inserted` | Eventos nuevos insertados |
| `already_present` | Filas omitidas por una clave de evento ya existente |
| `table_total` | Total de filas visible en la transaccion al terminar |
| `source_key` | Parquet utilizado |

`inserted + already_present` debe coincidir con `documents_read`. `table_total` incluye eventos de otras cargas, por lo que puede ser mayor que el total del archivo actual. Los documentos completos permanecen en raw; ni RustFS ni MongoDB se eliminan o modifican durante la carga SQL.

### Ejecutar y validar

La imagen de Airflow ya contiene `psycopg[binary]` en `requirements-airflow.txt`; esta etapa no agrega una dependencia nueva para ese contenedor. El codigo y el DDL se montan dentro de Airflow desde `src`. Se agrego psycopg tambien al proyecto local (`pyproject.toml` y `uv.lock`) para ejecutar pruebas desde Windows.

Esperar que Airflow procese el DAG actualizado, abrir `mongo_to_raw` en http://localhost:8085 y ejecutar una nueva corrida. Ahora deben verse tres tareas verdes. Si la Connection `postgres_analytics` no esta disponible, ejecutar `scripts/Start-Orchestration.ps1` para recrear los servicios con la configuracion de entorno actual.

Desde Query Tool de pgAdmin, conectado a `randomuser_analytics`:

```sql
SELECT COUNT(*) AS eventos,
       COUNT(DISTINCT user_uuid) AS usuarios_distintos
FROM public.randomuser_users;

SELECT event_id, first_name, last_name, country, age,
       source_stg_key, loaded_at
FROM public.randomuser_users
ORDER BY loaded_at DESC, event_id
LIMIT 20;
```

Actualizar **Schemas > public > Tables** para que aparezca la tabla. Si se vuelve a ejecutar el DAG con la ingesta detenida, los mismos eventos deben informarse como existentes y el total de la tabla no debe aumentar. Si llegaron eventos nuevos a MongoDB, la siguiente extraccion completa agrega solamente esos eventos nuevos a PostgreSQL.

Evidencia histórica de la carga PostgreSQL: 57 pruebas unitarias correctas, sintaxis del DAG validada y dependencias locales compatibles. Una prueba real desde Windows cargo los 113 eventos del Parquet de validacion en `public.randomuser_users`. Repetir el mismo archivo inserto cero filas y omitio los 113 eventos existentes. Se comprobo ademas un fallo de restriccion en el lote siguiente a 1000 inserciones de prueba: la transaccion revirtio todas esas inserciones y no quedaron eventos de prueba persistidos. Esta verificacion ejecuta la funcion de carga real, pero no constituye una ejecucion del DAG a traves del scheduler; esa corrida queda disponible para realizarla desde la interfaz de Airflow.

## Vistas SQL de analisis y calidad

Las definiciones versionadas estan en `src/randomuser_data_platform/sql/002_create_analytics_views.sql`. La tarea `stg_to_postgres` ejecuta `CREATE OR REPLACE VIEW` al terminar la carga dentro de la misma transaccion. No se agrega una cuarta tarea. Las cuatro vistas tambien se aplicaron directamente sobre la base local para que puedan consultarse desde pgAdmin sin esperar otra corrida.

| Vista | Granularidad y medidas |
| --- | --- |
| `public.vw_users_by_country` | Una fila por pais: eventos, UUID distintos, edades informadas, promedio, mediana, minimo, maximo y porcentaje de eventos |
| `public.vw_users_by_gender` | Las mismas medidas por genero |
| `public.vw_data_quality` | Una fila por cada una de las 19 columnas SQL: total, faltantes, informados y porcentaje faltante |
| `public.vw_daily_ingestion` | Una fila por dia UTC de ingreso original en MongoDB: eventos, UUID distintos y primer/ultimo ingreso |

Son vistas normales: guardan consultas, no copias de los resultados. Al consultarlas reflejan el contenido actual de `randomuser_users` sin `REFRESH`. Para este volumen de laboratorio son suficientes.

Las edades se calculan sobre eventos con edad no nula; no se interpretan como estadisticas de personas distintas. `age_count` muestra el denominador de los calculos de edad. `distinct_users` cuenta UUID no nulos distintos dentro de cada grupo, pero esa medida no siempre es sumable entre paises, generos o dias. La proporción `pct_events` usa todos los eventos de la tabla como denominador, incluidas las categorias NULL. Los porcentajes se redondean a dos decimales, por lo que su suma puede diferir ligeramente de 100.

En calidad, un valor falta si es NULL o, para texto, si es vacio o contiene solamente espacios. Esto mide completitud; no verifica que el email exista ni que los datos sean correctos en el mundo real. Con una tabla vacia hay 19 filas de calidad, contadores cero y porcentajes NULL para evitar division por cero. Las vistas agrupadas no devuelven grupos si la tabla esta vacia.

En ingesta, `ingestion_date_utc` se calcula con `ingested_at AT TIME ZONE 'UTC'`, independientemente de la zona horaria de pgAdmin. No corresponde a `loaded_at` ni al dia en que se volvio a exportar el archivo. Un grupo con fecha NULL conserva la visibilidad de eventos sin fecha de ingesta. La vista resume solo los eventos conservados en PostgreSQL, no las consultas fallidas a la API ni los mensajes que aun esperan en Kafka.

En pgAdmin, actualizar **Schemas > public > Views**. Desde Query Tool:

```sql
SELECT * FROM public.vw_users_by_country
ORDER BY event_count DESC, country;

SELECT * FROM public.vw_users_by_gender
ORDER BY event_count DESC;

SELECT * FROM public.vw_data_quality
ORDER BY pct_missing DESC NULLS LAST, field_name;

SELECT * FROM public.vw_daily_ingestion
ORDER BY ingestion_date_utc DESC NULLS LAST;
```

En una validación histórica se verificaron las cuatro vistas sobre 153 eventos: la suma de eventos por pais, genero y dia coincide con el total SQL; calidad incluye las 19 columnas. Una prueba aislada, revertida sin conservar sus datos ni esquema, comprobo usuarios repetidos, medias y mediana conocidas, porcentajes, valores NULL, texto vacio y con espacios, separacion por fecha UTC y comportamiento con tabla vacia. Las 57 pruebas unitarias tambien pasaron despues de integrar las vistas a la carga.

## Power BI Desktop

### Primera conexión

1. Iniciar `postgres-data` y cargar eventos mediante `mongo_to_raw`.
2. En Power BI Desktop: **Obtener datos > Base de datos PostgreSQL**.
3. Servidor: **`localhost:5433`**. Base: **`randomuser_analytics`**. Ajustar si `.env` usa otros valores.
4. Seleccionar **Importar** y autenticación **Base de datos**.
5. Ingresar `POSTGRES_DATA_USER` y `POSTGRES_DATA_PASSWORD`, no las credenciales web de pgAdmin.
6. En el Navegador, seleccionar `randomuser_users` y las cuatro vistas. Revisar tipos en **Transformar datos** y finalizar con **Cerrar y aplicar**.

Power BI no necesita estar en un contenedor. Docker dirige el puerto 5433 de Windows al 5432 de PostgreSQL; la aplicación se conecta mediante el conector de base de datos.

### Archivo local y alcance del modelo

`RandomUser_Analytics.pbix` está guardado localmente en la raíz de este repositorio. En la estructura del archivo se verificaron las siguientes tablas:

| Nombre en el modelo local | Contenido |
| --- | --- |
| `public randomuser_users` | Detalle: una fila por evento |
| `public vw_users_by_country` | Estadísticas agrupadas por país |
| `public vw_users_by_gender` | Estadísticas agrupadas por género |
| `public vw_daily_ingestion` | Ingesta diaria UTC |
| `public vw_data_quality` | Completitud por columna SQL |

El informe conserva una página vacía, sin visuales guardados. No se requiere diseñar una página para completar esta etapa. La inspección del archivo confirma la incorporación de tablas; no constituye una prueba en vivo del refresh ni confirma una cantidad fija de filas.

Las vistas tienen granos diferentes al detalle. Usarlas como consultas independientes o diseñar expresamente sus relaciones; no relacionarlas automáticamente como si fueran dimensiones de la tabla de eventos. Medias, medianas y conteos distintos agregados no deben sumarse sin considerar su significado y denominador.

Como comprobación opcional, crear una medida sobre la tabla de detalle:

```dax
Cantidad de eventos = COUNTROWS('public randomuser_users')
```

Comparar su valor, después del refresh y con la carga estable, con:

```sql
SELECT COUNT(*) AS total_eventos
FROM public.randomuser_users;
```

### Actualización local y publicación futura

En modo Importar, Power BI conserva una copia en su modelo. **Inicio > Actualizar** vuelve a consultar PostgreSQL. Los cambios que todavía estén en Kafka o MongoDB no aparecerán hasta ejecutar el DAG y actualizar el modelo. Las vistas SQL son normales y no requieren un refresh propio, pero su copia importada sí necesita actualización.

Power BI Desktop no requiere gateway para acceder al PostgreSQL local. Publicar en Power BI Service y actualizar contra esta base local requiere configurar un gateway, credenciales y disponibilidad del equipo, Docker y PostgreSQL. El gateway y la solicitud/verificación del refresh desde Airflow no están implementados en este repositorio.

### Versionado: PBIX y PBIP

El `.gitignore` excluye `*.pbix`. Por lo tanto:

- `RandomUser_Analytics.pbix` permanece en la computadora y no se incluirá con `git add .`.
- Un clon nuevo puede reproducir la conexión siguiendo esta sección, pero no recibirá ese archivo binario.
- Si se decide versionar el modelo como texto, guardar desde Desktop como **proyecto PBIP** y revisar los archivos generados antes de agregarlos.
- Esta conversión todavía no se realizó. No se fuerza el agregado del PBIX ni se cambia la política de exclusión en esta actualización de documentación.

Las cachés y configuraciones locales `.pbi` ya están excluidas según las reglas del repositorio. Revisar las consultas y los archivos del proyecto antes de publicarlo.

## Agregar datos y actualizar el modelo

### Opción A: ingesta continua

Con `api-producer` y `mongo-consumer` activos, el productor consulta periódicamente y el consumidor persiste los eventos. Para incorporarlos al consumo analítico:

1. Confirmar en los logs las publicaciones y escrituras.
2. Ejecutar manualmente `mongo_to_raw` en Airflow.
3. Revisar sus tres tareas y el resumen SQL.
4. En Power BI Desktop, seleccionar **Actualizar**.

Ni la llegada de mensajes ni el crecimiento de MongoDB disparan automáticamente el DAG: tiene `schedule=None`.

### Opción B: lote manual de 100 eventos

Para observar un incremento controlado, usar `$composeArgs` definido en la guía inicial y detener el productor continuo:

```powershell
docker @composeArgs stop api-producer
uv run --locked --env-file .env python -m randomuser_data_platform.producer --quantity 100
```

El comando consulta una vez, publica y termina. Dejar `mongo-consumer` activo hasta que haya procesado el lote; comprobar el `batch_id` y los eventos persistidos. Si hay mensajes pendientes de lotes anteriores, también pueden incorporarse, por lo que no alcanza con observar un incremento global de 100.

Para una conciliación con la fuente quieta, detener el consumidor una vez confirmados los eventos esperados:

```powershell
docker @composeArgs stop mongo-consumer
```

Ejecutar `mongo_to_raw`, consultar PostgreSQL y actualizar Power BI. Reanudar la ingesta cuando corresponda:

```powershell
docker @composeArgs up -d --no-build api-producer mongo-consumer
```

Ejemplo sin otros eventos pendientes: si PostgreSQL tenía 1.000 eventos y MongoDB incorpora 100 nuevos, el DAG completo puede procesar 1.100 filas; PostgreSQL inserta 100 y omite 1.000 existentes. Repetirlo sin nuevas entradas inserta cero. Las cifras son ilustrativas, no un total fijo del laboratorio.

## Controles, idempotencia y recuperación

Idempotencia significa que repetir el mismo trabajo con la misma entrada conserva el resultado final, sin acumular efectos indebidos. En este proyecto se aplica a la identidad del evento, no a convertir consultas distintas de Random User en una misma muestra.

| Punto | Control implementado | Límite actual |
| --- | --- | --- |
| API | Timeout, estado HTTP y validación de estructura | Sin checkpoint de cambios ni reanudación durable de la muestra |
| Productor | Validación previa, idempotencia interna Kafka y confirmaciones por mensaje | Un fallo puede dejar entregas parciales; otra consulta genera otro lote |
| Consumidor | `_id` único, `$setOnInsert` y commit Kafka posterior a MongoDB | Sin transacción distribuida ni cola de errores; falla ante un evento inválido |
| Auditoría | Rutas, tipos, firmas y ventanas de ingesta | Describe diferencias; no decide por sí sola la validez de negocio |
| Raw | Publicación tras serializar, conteos y clave por ejecución | Fuente mutable; no es un snapshot transaccional |
| Staging | Esquema explícito, tipos, fechas, cantidades y nulos | Proyección de campos, sin deduplicación |
| PostgreSQL | PK por evento, restricciones y transacción | Conserva eventos existentes; no actualiza perfiles ni aplica bajas |
| DAG | Dependencias, timeout por tarea, un retry y una corrida activa | Ejecución manual; sin conciliación durable de lotes entre sistemas |
| Power BI | Tabla/vistas incorporadas al archivo local | Actualización manual; sin entrega automatizada en Service |

Si el consumidor se interrumpe después de escribir en MongoDB pero antes del commit Kafka, puede releer el evento. La escritura idempotente evita otra copia. Si la tarea SQL se reintenta tras haber confirmado su transacción, `ON CONFLICT (event_id) DO NOTHING` omite eventos existentes.

Raw utiliza una clave estable dentro de la ejecución, pero releer una colección que cambió puede reemplazarla con otro contenido. La idempotencia del destino SQL no convierte esa entrada en reproducible: fijar lotes o ventanas inmutables sigue siendo necesario para un control exacto.

### Qué revisar en una corrida

- Las tres tareas finalizan correctamente y mantienen el orden definido.
- `documents` coincide entre raw y staging, y con `documents_read` de SQL.
- `inserted + already_present = documents_read`.
- La trazabilidad enlaza `source_raw_key` y `source_stg_key` con los objetos de esa ejecución.
- `null_counts` y las vistas de calidad muestran los faltantes sin imputarlos silenciosamente.
- El total SQL y el modelo Power BI coinciden después del refresh y sin cambios concurrentes.

Un DAG verde solo confirma las tareas y reglas implementadas. Todavía no demuestra que todos los mensajes Kafka llegaron a PostgreSQL: faltan registro durable de lotes, cantidades esperadas, conciliación por IDs y controles de frescura. `Up` indica proceso vivo, no avance funcional.

### Operación habitual

```powershell
# Definir $composeArgs según la guía inicial si esta es otra terminal.
docker @composeArgs ps -a
docker @composeArgs logs --tail 100 api-producer mongo-consumer airflow-scheduler

# Pausar solamente la ingesta.
docker @composeArgs stop api-producer mongo-consumer

# Detener todo conservando contenedores y volúmenes.
docker @composeArgs stop
```

El código de productor y consumidor está empaquetado: cambios de código/dependencias requieren build y recreación de sus servicios. Airflow monta DAGs y `src`; cambios de código se detectan sin reconstruir, pero nuevas dependencias requieren build. Cambios de entorno requieren recrear los servicios afectados.

| Síntoma | Revisar |
| --- | --- |
| Kafka no conecta desde Windows | Puerto externo y listener anunciado; dentro de Docker usar `kafka:9092` |
| No existe el topic | Crearlo con el mismo nombre de `KAFKA_TOPIC` |
| Hay mensajes pero MongoDB no crece | Logs del consumidor, credenciales y avance del grupo |
| MongoDB crece pero PostgreSQL no | Disparar `mongo_to_raw`; no tiene schedule automático |
| Airflow no importa una dependencia | Reconstruir la imagen con el script de orquestación |
| Connection no figura en la UI | Puede estar definida por entorno; ejecutar los DAGs de conexiones |
| Power BI no conecta | PostgreSQL activo, `localhost:5433`, base y credenciales de datos |
| Power BI conserva el total anterior | Confirmar la carga SQL y ejecutar Actualizar |
| Faltan firmas históricas de esquema | Los documentos antiguos pueden no tener `metadata.schema` |
| Puerto ocupado | Modificar la variable correspondiente y actualizar sus clientes |

## Verificación y preparación del commit

### Comprobaciones reproducibles

```powershell
uv sync --locked
uv run --locked python -m unittest discover -s tests -v
docker @composeArgs config --quiet
```

Las pruebas unitarias no sustituyen una integración con servicios reales. `config --quiet` valida Compose sin imprimir su configuración expandida ni secretos; no confirma que los servicios funcionen. Las evidencias numéricas de apartados anteriores corresponden a validaciones históricas: el tamaño de las tablas cambia con la ingesta.

Para verificar el circuito completo, publicar un lote conocido, esperar su persistencia, detener la ingesta y ejecutar los DAGs de conexiones y carga. Repetir la carga sin datos nuevos debe mantener el total SQL e informar cero inserciones; actualizar Power BI permite verificar el último tramo. Una prueba directa de una función no acredita ejecución del scheduler ni refresh del modelo.

### Revisar y preparar los archivos

```powershell
git status --short
git diff --check
git diff --stat
git diff -- README.md
git check-ignore .env RandomUser_Analytics.pbix
```

Revisar también los archivos nuevos que todavía no aparecen en `git diff`. El PBIX y `.env` deben seguir excluidos. Los volúmenes, datos y credenciales locales no forman parte del código a publicar.

Para agregar el conjunto de implementación actual después de revisarlo:

```powershell
git add README.md .env.example .dockerignore Dockerfile Dockerfile.airflow
git add docker-compose.ingestion.yml docker-compose.storage.yml docker-compose.orchestration.yml
git add pyproject.toml uv.lock requirements-airflow.txt airflow/dags scripts pgadmin/servers.json src tests
git diff --cached --stat
git diff --cached --check
```

Inspeccionar el contenido staged antes de confirmar. Estos comandos son una guía; la actualización del README no los ejecuta. Después, desde la rama que se quiera publicar:

```powershell
git commit -m "Integrar lake, Airflow, PostgreSQL y documentar consumo Power BI"
git push origin main
```

El último comando presupone trabajar en `main`; adaptar si se utiliza otra rama. No incluye el PBIX local. Si se elige PBIP, guardar y revisar ese proyecto antes de agregarlo expresamente.

### Documentación técnica adicional

- [Airflow: buenas prácticas](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html).
- [Docker Compose: redes](https://docs.docker.com/compose/how-tos/networking/).
- [Conector PostgreSQL de Power Query](https://learn.microsoft.com/power-query/connectors/postgresql).
